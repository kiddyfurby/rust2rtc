//! Baichuan wire protocol: framing, login handshake and message crypto.
//!
//! References: `neolink` (Rust) and `reolink_aio` (Python). The protocol is a
//! little-endian header followed by an optional XML extension and an optional
//! binary payload. All integers are little-endian.

use anyhow::{bail, Context, Result};
use bytes::{Buf, BytesMut};
use md5::{Digest, Md5};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tracing::{debug, trace};

/// Header magic (`0x0abcdef0` little-endian on the wire).
pub const MAGIC: u32 = 0x0abcdef0;
const MAGIC_BYTES: [u8; 4] = MAGIC.to_le_bytes();

/// Legacy header length (no payload offset word).
pub const HEADER_LEN_LEGACY: usize = 20;
/// Modern header length (extra 4-byte payload offset word).
pub const HEADER_LEN_MODERN: usize = 24;

pub const CLASS_LEGACY: u16 = 0x6514;
pub const CLASS_MODERN: u16 = 0x6414;
pub const CLASS_MODERN_ALT: u16 = 0x0000;

pub const MSG_ID_LOGIN: u32 = 1;
pub const MSG_ID_VIDEO: u32 = 3;
pub const MSG_ID_SUBSCRIBE: u32 = 31;
pub const MSG_ID_ALARM: u32 = 33;
pub const MSG_ID_PING: u32 = 93;

/// Maximum accepted body length, protects against desync allocating huge buffers.
const MAX_BODY_LEN: u32 = 16 * 1024 * 1024;

const XML_KEY: [u8; 8] = [0x1F, 0x2D, 0x3C, 0x4B, 0x5A, 0x69, 0x78, 0xFF];
const AES_IV: &[u8; 16] = b"0123456789abcdef";

/// Encryption negotiated during login.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Encryption {
    Unencrypted,
    Bc,
    Aes,
}

/// A fully read Baichuan message with the extension decrypted.
///
/// Only `msg_id`, `response_code` and `payload` are consumed by the video
/// producer today; the remaining header fields are kept for future talkback /
/// event support.
#[allow(dead_code)]
#[derive(Debug)]
pub struct Message {
    pub msg_id: u32,
    pub channel_id: u8,
    pub stream_type: u8,
    pub msg_num: u16,
    pub response_code: u16,
    pub class: u16,
    /// Decrypted XML extension (empty when the message has none).
    pub extension: Vec<u8>,
    /// Payload. Binary payloads (video) are left untouched, XML payloads are decrypted.
    pub payload: Vec<u8>,
}

impl Message {
    pub fn is_ok(&self) -> bool {
        self.response_code == 200
    }
}

fn has_payload_offset(class: u16) -> bool {
    class == CLASS_MODERN || class == CLASS_MODERN_ALT
}

/// Map the login reply's `0xddNN` response code to the negotiated cipher.
fn encryption_from_code(response_code: u16) -> Option<Encryption> {
    match (response_code & 0xff) as u8 {
        0 => Some(Encryption::Unencrypted),
        0x01 | 0x12 => Some(Encryption::Bc),
        0x02 | 0x03 => Some(Encryption::Aes),
        _ => None,
    }
}

fn le_u16(b: &[u8]) -> u16 {
    u16::from_le_bytes([b[0], b[1]])
}

fn le_u32(b: &[u8]) -> u32 {
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

/// Uppercase hex MD5, 32 chars (matches the camera's `md5_str` helper).
pub fn md5_hex_upper(input: &str) -> String {
    let digest = Md5::digest(input.as_bytes());
    let mut out = String::with_capacity(32);
    for b in digest {
        out.push_str(&format!("{:02X}", b));
    }
    out
}

/// 31-char MD5 used for the modern login user/password hashes.
pub fn md5_truncate(input: &str) -> String {
    md5_hex_upper(input)[..31].to_string()
}

/// AES-128 key: first 16 ASCII chars of `MD5("nonce-password")`.
pub fn make_aes_key(nonce: &str, password: &str) -> [u8; 16] {
    let hex = md5_hex_upper(&format!("{}-{}", nonce, password));
    let mut key = [0u8; 16];
    key.copy_from_slice(&hex.as_bytes()[..16]);
    key
}

/// Baichuan XOR stream cipher (used before AES is negotiated and for older cameras).
pub fn xor_crypt(offset: u32, buf: &mut [u8]) {
    let off = offset as usize;
    for (i, b) in buf.iter_mut().enumerate() {
        *b ^= XML_KEY[(off + i) % XML_KEY.len()] ^ (offset as u8);
    }
}

fn aes_decrypt(key: &[u8; 16], buf: &mut [u8]) {
    use cfb_mode::cipher::KeyIvInit;
    use cfb_mode::Decryptor;
    let cipher = Decryptor::<aes::Aes128>::new_from_slices(key, AES_IV)
        .expect("16-byte AES key and IV");
    cipher.decrypt(buf);
}

fn aes_encrypt(key: &[u8; 16], buf: &mut [u8]) {
    use cfb_mode::cipher::KeyIvInit;
    use cfb_mode::Encryptor;
    let cipher = Encryptor::<aes::Aes128>::new_from_slices(key, AES_IV)
        .expect("16-byte AES key and IV");
    cipher.encrypt(buf);
}

fn find_magic(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == MAGIC_BYTES)
}

fn extract_xml_tag(xml: &[u8], tag: &str) -> Option<String> {
    let s = std::str::from_utf8(xml).ok()?;
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = s.find(&open)? + open.len();
    let end = start + s[start..].find(&close)?;
    Some(s[start..end].to_string())
}

/// A connected and (optionally) logged-in Baichuan session.
pub struct Connection {
    tcp: TcpStream,
    buf: BytesMut,
    encryption: Encryption,
    aes_key: Option<[u8; 16]>,
    msg_num: u16,
}

impl Connection {
    pub async fn connect(host: &str, port: u16) -> Result<Self> {
        let addr = format!("{}:{}", host, port);
        let tcp = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(&addr))
            .await
            .context("Baichuan connection timed out")?
            .with_context(|| format!("Failed to connect to Baichuan camera at {}", addr))?;
        let _ = tcp.set_nodelay(true);
        Ok(Self {
            tcp,
            buf: BytesMut::with_capacity(64 * 1024),
            encryption: Encryption::Unencrypted,
            aes_key: None,
            msg_num: 0,
        })
    }

    #[allow(dead_code)] // used by the standalone probe
    pub fn encryption(&self) -> Encryption {
        self.encryption
    }

    async fn fill_at_least(&mut self, n: usize) -> Result<()> {
        while self.buf.len() < n {
            let read = self.tcp.read_buf(&mut self.buf).await?;
            if read == 0 {
                bail!("Baichuan connection closed by camera");
            }
        }
        Ok(())
    }

    /// Read one complete message, decrypting the extension (and XML payload).
    pub async fn read_message(&mut self) -> Result<Message> {
        loop {
            self.fill_at_least(HEADER_LEN_LEGACY).await?;

            let magic = le_u32(&self.buf[0..4]);
            if magic != MAGIC {
                // Resynchronise on the next magic word. Keeps the trailing bytes
                // that may contain a partially received magic.
                if let Some(pos) = find_magic(&self.buf) {
                    trace!(discarded = pos, "Baichuan: resynchronising to next message magic");
                    self.buf.advance(pos);
                } else {
                    let keep = self.buf.len().min(3);
                    let drop = self.buf.len() - keep;
                    self.buf.advance(drop);
                }
                continue;
            }

            let msg_id = le_u32(&self.buf[4..8]);
            let body_len = le_u32(&self.buf[8..12]);
            let channel_id = self.buf[12];
            let stream_type = self.buf[13];
            let msg_num = le_u16(&self.buf[14..16]);
            let response_code = le_u16(&self.buf[16..18]);
            let class = le_u16(&self.buf[18..20]);

            if body_len > MAX_BODY_LEN {
                bail!(
                    "Baichuan message body too large ({} bytes, msg_id {})",
                    body_len,
                    msg_id
                );
            }

            let header_len = if has_payload_offset(class) {
                HEADER_LEN_MODERN
            } else {
                HEADER_LEN_LEGACY
            };
            self.fill_at_least(header_len).await?;
            let payload_offset = if header_len == HEADER_LEN_MODERN {
                Some(le_u32(&self.buf[20..24]))
            } else {
                None
            };

            let total = header_len + body_len as usize;
            self.fill_at_least(total).await?;
            let raw = self.buf.split_to(total);

            // The encryption level is announced in the login reply header and
            // applies to the body of that same reply. 0xdd12 and 0xdd01 both
            // mean the legacy XOR stream cipher. Decrypt the body with the
            // negotiated cipher, then update `self.encryption` for subsequent
            // messages.
            let mut message_encryption = self.encryption;
            if msg_id == MSG_ID_LOGIN && (response_code >> 8) == 0xdd {
                message_encryption = encryption_from_code(response_code).with_context(|| {
                    format!(
                        "Baichuan camera requested unsupported encryption 0x{:04x}",
                        response_code
                    )
                })?;
                self.encryption = message_encryption;
                debug!(encryption = ?self.encryption, "Baichuan encryption negotiated");
            }

            let ext_len = payload_offset.unwrap_or(0) as usize;
            if header_len + ext_len > raw.len() {
                bail!("Baichuan payload offset exceeds body length");
            }

            let mut extension = raw[header_len..header_len + ext_len].to_vec();
            let mut payload = raw[header_len + ext_len..].to_vec();

            self.decrypt_with(message_encryption, channel_id as u32, &mut extension);
            if msg_id == MSG_ID_VIDEO {
                // Binary stream payloads are only partially encrypted: the
                // extension announces `<encryptLen>N</encryptLen>` and just the
                // first N bytes of the payload are AES-encrypted; the rest is
                // raw BcMedia stream data. Messages without `encryptLen`
                // (e.g. `checkPos` continuation chunks) are plaintext.
                if let Some(enc_len) = extract_xml_tag(&extension, "encryptLen")
                    && let Ok(n) = enc_len.trim().parse::<usize>()
                    && n <= payload.len()
                {
                    self.decrypt_with(message_encryption, channel_id as u32, &mut payload[..n]);
                }
            } else {
                // Everything else is XML and shares the extension's encryption.
                self.decrypt_with(message_encryption, channel_id as u32, &mut payload);
            }
            return Ok(Message {
                msg_id,
                channel_id,
                stream_type,
                msg_num,
                response_code,
                class,
                extension,
                payload,
            });
        }
    }

    fn decrypt_with(&self, encryption: Encryption, offset: u32, buf: &mut [u8]) {
        match encryption {
            Encryption::Unencrypted => {}
            Encryption::Bc => xor_crypt(offset, buf),
            Encryption::Aes => match &self.aes_key {
                Some(key) => aes_decrypt(key, buf),
                // Key not derived yet (still inside the login handshake): the
                // camera falls back to the XOR stream cipher.
                None => xor_crypt(offset, buf),
            },
        }
    }

    fn encrypt(&self, offset: u32, buf: &[u8]) -> Vec<u8> {
        let mut out = buf.to_vec();
        match self.encryption {
            Encryption::Unencrypted => {}
            Encryption::Bc => xor_crypt(offset, &mut out),
            Encryption::Aes => match &self.aes_key {
                Some(key) => aes_encrypt(key, &mut out),
                None => xor_crypt(offset, &mut out),
            },
        }
        out
    }

    /// Send a message. `encrypt` controls whether the body is encrypted with the
    /// negotiated cipher (the legacy login body is always plaintext).
    #[allow(clippy::too_many_arguments)]
    pub async fn send(
        &mut self,
        msg_id: u32,
        class: u16,
        channel_id: u8,
        stream_type: u8,
        response_code: u16,
        extension: &[u8],
        payload: &[u8],
        encrypt: bool,
    ) -> Result<()> {
        let ext = if encrypt {
            self.encrypt(channel_id as u32, extension)
        } else {
            extension.to_vec()
        };
        let body_payload = if encrypt {
            self.encrypt(channel_id as u32, payload)
        } else {
            payload.to_vec()
        };

        self.msg_num = self.msg_num.wrapping_add(1);
        let body_len = (ext.len() + body_payload.len()) as u32;

        let mut out = Vec::with_capacity(HEADER_LEN_MODERN + body_len as usize);
        out.extend_from_slice(&MAGIC.to_le_bytes());
        out.extend_from_slice(&msg_id.to_le_bytes());
        out.extend_from_slice(&body_len.to_le_bytes());
        out.push(channel_id);
        out.push(stream_type);
        out.extend_from_slice(&self.msg_num.to_le_bytes());
        out.extend_from_slice(&response_code.to_le_bytes());
        out.extend_from_slice(&class.to_le_bytes());
        if has_payload_offset(class) {
            out.extend_from_slice(&(ext.len() as u32).to_le_bytes());
        }
        out.extend_from_slice(&ext);
        out.extend_from_slice(&body_payload);

        self.tcp.write_all(&out).await?;
        Ok(())
    }

    /// Perform the login handshake and derive the AES key.
    ///
    /// Modern firmware rejects the old 1836-byte legacy login body. Sending a
    /// header-only `0xdc12` request returns the nonce, which is then used for
    /// the modern (0x6414) login.
    pub async fn login(&mut self, username: &str, password: &str) -> Result<()> {
        // 1. Request the nonce with a header-only legacy message.
        self.send(
            MSG_ID_LOGIN,
            CLASS_LEGACY,
            0,
            0,
            0xdc12,
            &[],
            &[],
            false,
        )
        .await?;

        // 2. Camera replies with the encryption level (code 0xddNN, not 200)
        //    and the XOR-encrypted `<Encryption>` XML containing the nonce.
        let reply = self.read_message().await?;
        if reply.msg_id != MSG_ID_LOGIN {
            bail!("Unexpected reply to nonce request (msg_id {})", reply.msg_id);
        }
        let nonce = extract_xml_tag(&reply.payload, "nonce")
            .context("Camera login reply did not contain a nonce")?;
        debug!(nonce = %nonce, encryption = ?self.encryption, "Baichuan nonce received");

        // 3. Modern login: md5(user+nonce) / md5(pass+nonce), truncated to 31 chars.
        let user_hash = md5_truncate(&format!("{}{}", username, nonce));
        let pass_hash = md5_truncate(&format!("{}{}", password, nonce));
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n\
             <body>\n\
             <LoginUser version=\"1.1\">\n\
             <userName>{}</userName>\n\
             <password>{}</password>\n\
             <userVer>1</userVer>\n\
             </LoginUser>\n\
             <LoginNet version=\"1.1\">\n\
             <type>LAN</type>\n\
             <udpPort>0</udpPort>\n\
             </LoginNet>\n\
             </body>\n",
            user_hash, pass_hash
        );
        self.send(
            MSG_ID_LOGIN,
            CLASS_MODERN,
            0,
            0,
            0,
            &[],
            xml.as_bytes(),
            true,
        )
        .await?;

        // 4. DeviceInfo reply. The camera negotiates the cipher in this reply's
        //    header; the body itself is still sent with the previous cipher
        //    (XOR) until `self.encryption` is updated by `read_message`.
        let reply = self.read_message().await?;
        if reply.msg_id != MSG_ID_LOGIN {
            bail!("Unexpected reply to modern login (msg_id {})", reply.msg_id);
        }
        if !reply.is_ok() {
            bail!(
                "Login failed (code {}), check the camera username/password",
                reply.response_code
            );
        }

        // 5. Once logged in the camera expects AES-CFB for all further XML
        //    bodies (empirically verified: a XOR-encrypted Preview is rejected
        //    with code 400, an AES-encrypted one is accepted). The login exchange
        //    itself stays on the XOR cipher. 0xdd12 behaves like 0xdd02 here:
        //    modern "BC legacy + AES" firmware.
        if matches!(self.encryption, Encryption::Bc | Encryption::Aes) {
            self.aes_key = Some(make_aes_key(&nonce, password));
            self.encryption = Encryption::Aes;
            debug!("Baichuan AES key derived; switching to AES-CFB");
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn md5_helpers_match_reference() {
        // md5("admin")
        assert_eq!(md5_hex_upper("admin"), "21232F297A57A5A743894A0E4A801FC3");
        assert_eq!(md5_truncate("admin"), "21232F297A57A5A743894A0E4A801FC");
    }

    #[test]
    fn xor_roundtrip() {
        let plain = b"<body><Preview version=\"1.1\"></Preview></body>";
        let mut enc = plain.to_vec();
        xor_crypt(0, &mut enc);
        assert_ne!(&enc[..], &plain[..]);
        xor_crypt(0, &mut enc);
        assert_eq!(&enc[..], &plain[..]);

        // Non-zero offset must round-trip too.
        let mut enc = plain.to_vec();
        xor_crypt(7, &mut enc);
        xor_crypt(7, &mut enc);
        assert_eq!(&enc[..], &plain[..]);
    }

    #[test]
    fn aes_cfb_matches_python_vector() {
        // Generated with Python cryptography:
        //   key = b"0123456789ABCDEF", iv = b"0123456789abcdef"
        //   pt  = b'<?xml version="1.0" encoding="UTF-8" ?><body><Preview version="1.1"><channelId>0</channelId></Preview></body>'
        let key = *b"0123456789ABCDEF";
        let pt = b"<?xml version=\"1.0\" encoding=\"UTF-8\" ?><body><Preview version=\"1.1\"><channelId>0</channelId></Preview></body>";
        let expected = concat!(
            "16de7eeb2d213141caa3a2c413a3277f004b86dd313336ced2355a9501ebcafb",
            "aa736b09baa0c67569d952f03fd249c0ded16124ebafaaf350715ee6888a580b",
            "ec3293933ab59ab9744523616d028f1e25baf7cd6e1737641a755211ab1fd6ae",
            "b33cb08fd26d9e9bc7f1d6a01f"
        );

        let mut enc = pt.to_vec();
        aes_encrypt(&key, &mut enc);
        assert_eq!(hex::encode(&enc), expected);

        aes_decrypt(&key, &mut enc);
        assert_eq!(&enc[..], &pt[..]);
    }

    #[test]
    fn aes_key_derivation() {
        // Deterministic and 16 ASCII bytes.
        let key = make_aes_key("9E6D1FCB9E69846D", "secret");
        assert_eq!(key.len(), 16);
        assert!(key.iter().all(|b| b.is_ascii_hexdigit()));
        assert_eq!(key, make_aes_key("9E6D1FCB9E69846D", "secret"));
    }

    #[test]
    fn encryption_codes() {
        assert_eq!(encryption_from_code(0xdd00), Some(Encryption::Unencrypted));
        assert_eq!(encryption_from_code(0xdd01), Some(Encryption::Bc));
        assert_eq!(encryption_from_code(0xdd12), Some(Encryption::Bc));
        assert_eq!(encryption_from_code(0xdd02), Some(Encryption::Aes));
        assert_eq!(encryption_from_code(0xdd03), Some(Encryption::Aes));
        assert_eq!(encryption_from_code(0xdd09), None);
    }

    #[test]
    fn extract_nonce() {
        let xml = br#"<?xml version="1.0" encoding="UTF-8" ?><body><Encryption version="1.1"><type>md5</type><nonce>9E6D1FCB9E69846D</nonce></Encryption></body>"#;
        assert_eq!(
            extract_xml_tag(xml, "nonce").as_deref(),
            Some("9E6D1FCB9E69846D")
        );
        assert_eq!(extract_xml_tag(xml, "missing"), None);
    }
}
