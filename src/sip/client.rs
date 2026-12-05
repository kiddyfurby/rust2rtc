#![allow(dead_code)]

use super::ha::HaVoipClient;
use super::message::{
    build_sdp, compute_digest_response, compute_digest_response_qop, extract_param,
    parse_sdp_media, SdpDirection, SipMessage, SipMethod, VideoCodecKind,
};
use super::session::{SipCallSession, SipDialog, TalkArbiter};
use crate::core::MediaKind;
use crate::ffmpeg::FfmpegManager;
use crate::streams::Stream;
use anyhow::{bail, Context, Result};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::{mpsc, Mutex};
use tracing::{debug, error, info, warn};

/// Default maximum duration for a SIP call (12 hours) before the watchdog
/// terminates the dialog with BYE. Configurable via `sip.max_call_duration_secs`
/// (global) or `sip.accounts.<name>.max_call_duration_secs` (per-account).
pub const DEFAULT_MAX_CALL_DURATION_SECS: u64 = 12 * 60 * 60;

/// Maximum concurrent inbound SIP preview/intercom calls per camera account.
pub const MAX_CONCURRENT_SIP_CALLS: usize = 8;

/// Helper to extract SIP URI and optional tag from headers like `<sip:user@host>;tag=xxx`
pub fn extract_uri_and_tag(header: &str) -> (String, Option<String>) {
    let uri = if let Some(start) = header.find('<')
        && let Some(end) = header[start + 1..].find('>')
    {
        header[start + 1..start + 1 + end].trim().to_string()
    } else {
        header.split(';').next().unwrap_or(header).trim().to_string()
    };

    let tag = if let Some(pos) = header.find("tag=") {
        let after = &header[pos + 4..];
        let val = after.split(';').next().unwrap_or("").trim();
        if !val.is_empty() {
            Some(val.to_string())
        } else {
            None
        }
    } else {
        None
    };

    (uri, tag)
}

#[derive(Debug, Clone, Serialize)]
pub struct SipCallInfo {
    pub call_id: String,
    pub from: String,
    pub is_talk_owner: bool,
    pub video_codec: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct SipAccountStatus {
    pub stream: String,
    pub extension: String,
    pub auth_user: String,
    pub display_name: String,
    pub registered: bool,
    pub in_call: bool,
    pub active_calls: usize,
    pub talk_owner: Option<String>,
    pub calls: Vec<SipCallInfo>,
}

#[derive(Debug, Clone)]
pub struct SipAccountConfig {
    pub stream_name: String,
    pub server: String,
    pub domain: String,
    pub extension: String,
    pub auth_user: String,
    pub password: String,
    pub display_name: String,
    pub ring_group: Option<String>,
    pub auto_answer: bool,
    pub local_ip: String,
    pub ha_client: Option<HaVoipClient>,
    pub max_call_duration_secs: Option<u64>,
}

/// An outbound INVITE that has been sent but not yet answered. Tracked so that
/// a hangup can CANCEL it, and so a late final response can still be ACKed after
/// the originate wait loop has exited. Without this the UAS retransmits its final
/// response forever waiting for an ACK that never comes, wedging the device in
/// "terminating".
#[derive(Clone)]
struct PendingCall {
    call_id: String,
    target_addr: SocketAddr,
    to_uri: String,
    from_uri: String,
    branch: String,
    seq: u32,
    local_ip: String,
    local_sip_port: u16,
    local_tag: String,
}

pub struct SipCameraAccount {
    pub config: SipAccountConfig,
    pub socket: Arc<UdpSocket>,
    stream: Arc<Stream>,
    rtsp_port: u16,
    ffmpeg: Arc<FfmpegManager>,
    active_calls: Arc<Mutex<HashMap<String, SipCallSession>>>,
    talk_arbiter: Arc<TalkArbiter>,
    pending_responses: Arc<Mutex<HashMap<String, mpsc::Sender<SipMessage>>>>,
    pending_calls: Arc<Mutex<HashMap<String, PendingCall>>>,
    used_extensions: Arc<Mutex<HashSet<String>>>,
    current_extension: Mutex<String>,
    registered: AtomicBool,
    is_stopping: AtomicBool,
    stop_notify: tokio::sync::Notify,
    cseq: AtomicU32,
    local_tag: String,
}

impl SipCameraAccount {
    pub async fn new(
        config: SipAccountConfig,
        stream: Arc<Stream>,
        rtsp_port: u16,
        ffmpeg: Arc<FfmpegManager>,
        used_extensions: Arc<Mutex<HashSet<String>>>,
    ) -> Result<Self> {
        let socket = UdpSocket::bind("0.0.0.0:0")
            .await
            .context("Failed to bind SIP UDP socket")?;
        let local_addr = socket.local_addr()?;
        info!(
            stream = %config.stream_name,
            ext = %config.extension,
            auth_user = %config.auth_user,
            port = local_addr.port(),
            "SIP Camera UA initialized"
        );

        let local_tag = uuid::Uuid::new_v4().to_string()[..8].to_string();
        let initial_ext = config.extension.clone();

        let talk_arbiter = Arc::new(TalkArbiter::new(Arc::clone(&stream)));

        Ok(Self {
            config,
            socket: Arc::new(socket),
            stream,
            rtsp_port,
            ffmpeg,
            active_calls: Arc::new(Mutex::new(HashMap::new())),
            talk_arbiter,
            pending_responses: Arc::new(Mutex::new(HashMap::new())),
            pending_calls: Arc::new(Mutex::new(HashMap::new())),
            used_extensions,
            current_extension: Mutex::new(initial_ext),
            registered: AtomicBool::new(false),
            is_stopping: AtomicBool::new(false),
            stop_notify: tokio::sync::Notify::new(),
            cseq: AtomicU32::new(1),
            local_tag,
        })
    }

    pub async fn status(&self) -> SipAccountStatus {
        let ext = self.current_extension.lock().await.clone();
        let talk_owner = self.talk_arbiter.current_owner();
        let calls_guard = self.active_calls.lock().await;
        let mut calls: Vec<SipCallInfo> = calls_guard
            .values()
            .map(|s| SipCallInfo {
                call_id: s.call_id.clone(),
                from: s.from.clone(),
                is_talk_owner: talk_owner.as_deref() == Some(s.call_id.as_str()),
                video_codec: s.video_codec.map(|(k, _)| format!("{:?}", k)),
            })
            .collect();
        calls.sort_by(|a, b| a.call_id.cmp(&b.call_id));
        let active_calls = calls.len();
        SipAccountStatus {
            stream: self.config.stream_name.clone(),
            extension: ext,
            auth_user: self.config.auth_user.clone(),
            display_name: self.config.display_name.clone(),
            registered: self.registered.load(Ordering::Relaxed),
            in_call: active_calls > 0,
            active_calls,
            talk_owner,
            calls,
        }
    }

    /// Run the background listener loop and periodic registration
    pub async fn run(self: Arc<Self>) -> Result<()> {
        let account = Arc::clone(&self);

        // 1. Spawn Registration Loop
        tokio::spawn(async move {
            loop {
                if account.is_stopping.load(Ordering::Relaxed) {
                    break;
                }
                if let Err(e) = account.register().await {
                    warn!(stream = %account.config.stream_name, "SIP registration error: {}", e);
                }
                if account.is_stopping.load(Ordering::Relaxed) {
                    return;
                }
                tokio::select! {
                    _ = tokio::time::sleep(Duration::from_secs(120)) => {}
                    _ = account.stop_notify.notified() => return,
                }
            }
        });

        // 2. Incoming UDP packet listener
        let mut buf = [0u8; 4096];
        loop {
            match self.socket.recv_from(&mut buf).await {
                Ok((len, peer_addr)) => {
                    let raw = String::from_utf8_lossy(&buf[..len]);
                    match SipMessage::parse(&raw) {
                        Ok(msg) => {
                            let account = Arc::clone(&self);
                            tokio::spawn(async move {
                                if let Err(e) = account.handle_message(msg, peer_addr).await {
                                    debug!("SIP handle message error: {}", e);
                                }
                            });
                        }
                        Err(e) => {
                            debug!("Ignored invalid SIP packet from {}: {}", peer_addr, e);
                        }
                    }
                }
                Err(e) => {
                    error!("SIP UDP socket error: {}", e);
                    break;
                }
            }
        }

        Ok(())
    }

    /// Perform SIP registration with digest authentication challenge
    /// and automatic Home Assistant `voip_stack.create_account` provisioning on 401/403
    pub async fn register(&self) -> Result<()> {
        if self.is_stopping.load(Ordering::Relaxed) {
            return Ok(());
        }

        // If Home Assistant auto-provisioning is enabled and this is initial registration,
        // sync credentials and friendly display_name into Home Assistant voip_stack
        if !self.registered.load(Ordering::Relaxed)
            && let Some(ha) = &self.config.ha_client {
                let current_ext = self.current_extension.lock().await.clone();
                let reg_user = if !self.config.auth_user.is_empty() {
                    self.config.auth_user.clone()
                } else {
                    current_ext.clone()
                };
                let mut used = self.used_extensions.lock().await;
                if let Ok(provisioned_ext) = ha
                    .provision_account(
                        &reg_user,
                        &self.config.password,
                        &current_ext,
                        Some(&self.config.display_name),
                        &mut used,
                    )
                    .await
                {
                    *self.current_extension.lock().await = provisioned_ext;
                }
            }

        match self.register_request(300).await {
            Ok(()) => {
                self.registered.store(true, Ordering::Relaxed);
                Ok(())
            }
            Err(e) => {
                if let Some(ha) = &self.config.ha_client {
                    let err_str = e.to_string();
                    if err_str.contains("401") || err_str.contains("403") {
                        let current_ext = self.current_extension.lock().await.clone();
                        let reg_user = if !self.config.auth_user.is_empty() {
                            self.config.auth_user.clone()
                        } else {
                            current_ext.clone()
                        };
                        info!(
                            stream = %self.config.stream_name,
                            auth_user = %reg_user,
                            ext = %current_ext,
                            "Auto-provisioning SIP account via Home Assistant voip_stack.create_account"
                        );
                        let provisioned_ext = {
                            let mut used = self.used_extensions.lock().await;
                            ha.provision_account(
                                &reg_user,
                                &self.config.password,
                                &current_ext,
                                Some(&self.config.display_name),
                                &mut used,
                            )
                            .await?
                        };
                        *self.current_extension.lock().await = provisioned_ext;

                        match self.register_request(300).await {
                            Ok(()) => {
                                self.registered.store(true, Ordering::Relaxed);
                                return Ok(());
                            }
                            Err(e2) => {
                                self.registered.store(false, Ordering::Relaxed);
                                return Err(e2);
                            }
                        }
                    }
                }
                self.registered.store(false, Ordering::Relaxed);
                Err(e)
            }
        }
    }

    /// Unregister from the SIP registrar by sending a REGISTER with expires=0
    pub async fn unregister(&self) -> Result<()> {
        self.is_stopping.store(true, Ordering::SeqCst);
        self.stop_notify.notify_waiters();
        if !self.registered.load(Ordering::Relaxed) {
            return Ok(());
        }

        // Terminate all active media sessions first with BYE
        let _ = self.hangup(None).await;

        info!(stream = %self.config.stream_name, "Unregistering SIP account (expires=0)");
        let res = self.register_request(0).await;
        self.registered.store(false, Ordering::SeqCst);
        res
    }

    /// Send SIP BYE request to terminate an active dialog
    pub async fn send_bye(&self, dialog: &SipDialog) -> Result<()> {
        let mut bye = SipMessage::new_request(SipMethod::Bye, &dialog.request_uri);
        let branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
        let local_port = self.socket.local_addr()?.port();
        let local_ip = Self::local_ip_for_target(dialog.peer_addr, &self.config.local_ip);
        bye.set_header(
            "Via",
            &format!("SIP/2.0/UDP {}:{};branch={};rport", local_ip, local_port, branch),
        );
        let from_header = format!(r#""{}" <{}>;tag={}"#, self.config.display_name, dialog.local_uri, dialog.local_tag);
        bye.set_header("From", &from_header);
        let to_header = if let Some(ref r_tag) = dialog.remote_tag {
            format!("<{}>;tag={}", dialog.remote_uri, r_tag)
        } else {
            format!("<{}>", dialog.remote_uri)
        };
        bye.set_header("To", &to_header);
        bye.set_header("Call-ID", &dialog.call_id);
        let cseq = self.cseq.fetch_add(1, Ordering::SeqCst);
        bye.set_header("CSeq", &format!("{} BYE", cseq));
        bye.set_header("Max-Forwards", "70");
        bye.set_header("User-Agent", "rust2rtc");

        info!(
            call_id = %dialog.call_id,
            peer = %dialog.peer_addr,
            to = %to_header,
            "Sending SIP BYE to peer"
        );
        let _ = self.socket.send_to(bye.serialize().as_bytes(), dialog.peer_addr).await;
        Ok(())
    }

    /// Send a SIP CANCEL for a ringing (unanswered) outbound call leg.
    async fn send_cancel(&self, pc: &PendingCall) -> Result<()> {
        let mut cancel = SipMessage::new_request(SipMethod::Cancel, &pc.to_uri);
        cancel.set_header(
            "Via",
            &format!("SIP/2.0/UDP {}:{};branch={}", pc.local_ip, pc.local_sip_port, pc.branch),
        );
        cancel.set_header(
            "From",
            &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, pc.from_uri, pc.local_tag),
        );
        // RFC 3261 §9: the CANCEL To header mirrors the INVITE To. Transaction
        // matching uses Call-ID + From tag + top Via branch, so no To tag is
        // required here.
        cancel.set_header("To", &pc.to_uri);
        cancel.set_header("Call-ID", &pc.call_id);
        cancel.set_header("CSeq", &format!("{} CANCEL", pc.seq));
        cancel.set_header("Max-Forwards", "70");
        cancel.set_header("User-Agent", "rust2rtc");
        self.socket.send_to(cancel.serialize().as_bytes(), pc.target_addr).await?;
        Ok(())
    }

    /// Hang up active SIP call(s) on this account and send SIP BYE to peer(s).
    /// When `call_id` is `Some`, only that call is terminated; when `None`, all calls are terminated.
    pub async fn hangup(&self, call_id: Option<&str>) -> Result<()> {
        if let Some(cid) = call_id {
            let cid = cid.to_string();

            // 1. Answered call -> send BYE.
            let removed = {
                let mut active = self.active_calls.lock().await;
                active.remove(&cid)
            };
            if let Some(mut session) = removed {
                if let Some(ref dialog) = session.dialog {
                    let _ = self.send_bye(dialog).await;
                }
                session.stop().await;
                info!(stream = %self.config.stream_name, call_id = %cid, "Active SIP call hung up");
                return Ok(());
            }

            // 2. Ringing (unanswered) call -> send CANCEL.
            let pending = {
                let mut pending = self.pending_calls.lock().await;
                pending.remove(&cid)
            };
            if let Some(pc) = pending {
                let _ = self.send_cancel(&pc).await;
                info!(stream = %self.config.stream_name, call_id = %cid, "Ringing SIP call cancelled");
            }
            return Ok(());
        }

        // Hang up everything: answered calls (BYE) and ringing calls (CANCEL).
        let drained: Vec<SipCallSession> = {
            let mut active = self.active_calls.lock().await;
            active.drain().map(|(_, s)| s).collect()
        };
        let drained_pending: Vec<PendingCall> = {
            let mut pending = self.pending_calls.lock().await;
            pending.drain().map(|(_, p)| p).collect()
        };
        let count = drained.len() + drained_pending.len();
        for mut session in drained {
            if let Some(ref dialog) = session.dialog {
                let _ = self.send_bye(dialog).await;
            }
            session.stop().await;
        }
        for pc in &drained_pending {
            let _ = self.send_cancel(pc).await;
        }
        if count > 0 {
            self.talk_arbiter.release_all().await;
            info!(stream = %self.config.stream_name, count = count, "All SIP calls hung up");
        }
        Ok(())
    }

    /// Explicitly transfer exclusive two-way audio ownership to the connected call matching `selector`
    /// (exact `call_id`, or case-insensitive substring of `From` header or peer IP:port).
    pub async fn takeover(&self, selector: &str) -> Result<String> {
        let sel = selector.trim();
        if sel.is_empty() {
            bail!("Takeover selector (call_id or peer) cannot be empty");
        }
        let sel_lower = sel.to_ascii_lowercase();
        let matched_call_id = {
            let active = self.active_calls.lock().await;
            let found = active.get(sel).or_else(|| {
                active.values().find(|s| {
                    s.from.to_ascii_lowercase().contains(&sel_lower)
                        || s.dialog
                            .as_ref()
                            .is_some_and(|d| d.peer_addr.to_string().contains(sel))
                })
            });
            let session = found.ok_or_else(|| {
                anyhow::anyhow!(
                    "No active SIP call matching '{}' on stream '{}'",
                    sel,
                    self.config.stream_name
                )
            })?;
            session.set_explicit_muted(false);
            session.call_id.clone()
        };
        self.talk_arbiter.force_claim(&matched_call_id).await;
        Ok(matched_call_id)
    }

    async fn register_request(&self, expires: u32) -> Result<()> {
        let server_addr: SocketAddr = tokio::net::lookup_host(&self.config.server)
            .await?
            .next()
            .context("Failed to resolve SIP server address")?;

        let local_port = self.socket.local_addr()?.port();
        let current_ext = self.current_extension.lock().await.clone();
        let reg_user = if !self.config.auth_user.is_empty() {
            self.config.auth_user.clone()
        } else {
            current_ext.clone()
        };
        let from_uri = format!("sip:{}@{}", reg_user, self.config.domain);
        let to_uri = from_uri.clone();
        let contact = format!("sip:{}@{}:{}", reg_user, self.config.local_ip, local_port);
        let call_id = format!("reg-{}@{}", uuid::Uuid::new_v4(), self.config.local_ip);

        // Register a channel to receive SIP responses routed from the main UDP listener
        let (tx, mut rx) = mpsc::channel::<SipMessage>(8);
        self.pending_responses.lock().await.insert(call_id.clone(), tx);

        let seq = self.cseq.fetch_add(1, Ordering::SeqCst);
        let branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());

        // Step 1: Initial REGISTER
        let mut reg_msg = SipMessage::new_request(SipMethod::Register, &format!("sip:{}", self.config.domain));
        reg_msg.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={};rport", self.config.local_ip, local_port, branch));
        reg_msg.set_header("From", &format!("<{}>;tag={}", from_uri, self.local_tag));
        reg_msg.set_header("To", &format!("<{}>", to_uri));
        reg_msg.set_header("Call-ID", &call_id);
        reg_msg.set_header("CSeq", &format!("{} REGISTER", seq));
        reg_msg.set_header("Contact", &format!("<{}>;expires={}", contact, expires));
        reg_msg.set_header("Expires", &expires.to_string());
        reg_msg.set_header("Max-Forwards", "70");
        reg_msg.set_header("User-Agent", "rust2rtc");

        self.socket.send_to(reg_msg.serialize().as_bytes(), server_addr).await?;

        // Wait for response routed by listener (skip provisional 1xx)
        let resp = loop {
            let msg = match tokio::time::timeout(Duration::from_secs(4), rx.recv()).await {
                Ok(Some(m)) => m,
                Ok(None) => {
                    self.pending_responses.lock().await.remove(&call_id);
                    bail!("SIP response channel closed");
                }
                Err(_) => {
                    self.pending_responses.lock().await.remove(&call_id);
                    bail!("SIP registration timeout");
                }
            };
            if let Some(code) = msg.status_code
                && code >= 200 {
                    break msg;
                }
        };

        if resp.status_code == Some(200) {
            self.pending_responses.lock().await.remove(&call_id);
            if expires == 0 {
                info!(stream = %self.config.stream_name, ext = %current_ext, "SIP unregistered successfully");
            } else {
                info!(stream = %self.config.stream_name, ext = %current_ext, "SIP registered successfully");
            }
            return Ok(());
        }

        if resp.status_code == Some(401) || resp.status_code == Some(407) {
            let resp2 = self
                .send_authenticated_register(
                    &resp,
                    &call_id,
                    &from_uri,
                    &to_uri,
                    &contact,
                    expires,
                    local_port,
                    server_addr,
                    &mut rx,
                )
                .await?;

            self.pending_responses.lock().await.remove(&call_id);

            if resp2.status_code == Some(200) {
                if expires == 0 {
                    info!(
                        stream = %self.config.stream_name,
                        ext = %current_ext,
                        auth_user = %reg_user,
                        "SIP unregistered successfully with auth"
                    );
                } else {
                    info!(
                        stream = %self.config.stream_name,
                        ext = %current_ext,
                        auth_user = %reg_user,
                        "SIP registered successfully with auth"
                    );
                }
                return Ok(());
            } else if resp2.status_code == Some(401) || resp2.status_code == Some(403) {
                bail!(
                    "SIP registration rejected with status {:?} for auth_user='{}' ext='{}'. \
                     Add ha_token to sip: in rust2rtc.yaml (or set HA_TOKEN env var) to auto-create via voip_stack.create_account",
                    resp2.status_code, reg_user, current_ext
                );
            } else {
                bail!("SIP registration rejected with status {:?}", resp2.status_code);
            }
        }

        self.pending_responses.lock().await.remove(&call_id);
        bail!("SIP unexpected response: {:?}", resp.status_code);
    }

    #[allow(clippy::too_many_arguments)]
    async fn send_authenticated_register(
        &self,
        challenge_resp: &SipMessage,
        call_id: &str,
        from_uri: &str,
        to_uri: &str,
        contact: &str,
        expires: u32,
        local_port: u16,
        server_addr: SocketAddr,
        rx: &mut mpsc::Receiver<SipMessage>,
    ) -> Result<SipMessage> {
        let auth_hdr = challenge_resp
            .get_header("www-authenticate")
            .or_else(|| challenge_resp.get_header("proxy-authenticate"))
            .context("Missing WWW-Authenticate in 401 response")?;

        let realm = extract_param(auth_hdr, "realm").unwrap_or_else(|| self.config.domain.clone());
        let nonce = extract_param(auth_hdr, "nonce").context("Missing nonce in 401 response")?;
        let qop = extract_param(auth_hdr, "qop");
        let opaque = extract_param(auth_hdr, "opaque");
        let algorithm = extract_param(auth_hdr, "algorithm");
        let uri = format!("sip:{}", self.config.domain);

        debug!(
            stream = %self.config.stream_name,
            auth_hdr = %auth_hdr,
            realm = %realm,
            nonce = %nonce,
            qop = ?qop,
            algorithm = ?algorithm,
            "Received 401/407 authentication challenge from SIP server"
        );

        let auth_val = if let Some(_qop_val) = qop.as_deref().filter(|q| q.contains("auth")) {
            let nc = "00000001";
            let cnonce = uuid::Uuid::new_v4().to_string()[..8].to_string();
            let digest_resp = compute_digest_response_qop(
                &self.config.auth_user,
                &realm,
                &self.config.password,
                "REGISTER",
                &uri,
                &nonce,
                "auth",
                nc,
                &cnonce,
            );
            let mut val = format!(
                r#"Digest username="{}", realm="{}", nonce="{}", uri="{}", response="{}", qop=auth, nc={}, cnonce="{}""#,
                self.config.auth_user, realm, nonce, uri, digest_resp, nc, cnonce
            );
            if let Some(op) = opaque {
                val.push_str(&format!(r#", opaque="{}""#, op));
            }
            if let Some(alg) = algorithm {
                val.push_str(&format!(r#", algorithm={}"#, alg));
            }
            val
        } else {
            let digest_resp = compute_digest_response(
                &self.config.auth_user,
                &realm,
                &self.config.password,
                "REGISTER",
                &uri,
                &nonce,
            );
            let mut val = format!(
                r#"Digest username="{}", realm="{}", nonce="{}", uri="{}", response="{}""#,
                self.config.auth_user, realm, nonce, uri, digest_resp
            );
            if let Some(op) = opaque {
                val.push_str(&format!(r#", opaque="{}""#, op));
            }
            if let Some(alg) = algorithm {
                val.push_str(&format!(r#", algorithm={}"#, alg));
            }
            val
        };

        let seq2 = self.cseq.fetch_add(1, Ordering::SeqCst);
        let branch2 = format!("z9hG4bK-{}", uuid::Uuid::new_v4());

        let mut auth_reg = SipMessage::new_request(SipMethod::Register, &uri);
        auth_reg.set_header(
            "Via",
            &format!(
                "SIP/2.0/UDP {}:{};branch={};rport",
                self.config.local_ip, local_port, branch2
            ),
        );
        auth_reg.set_header("From", &format!("<{}>;tag={}", from_uri, self.local_tag));
        auth_reg.set_header("To", &format!("<{}>", to_uri));
        auth_reg.set_header("Call-ID", call_id);
        auth_reg.set_header("CSeq", &format!("{} REGISTER", seq2));
        auth_reg.set_header("Contact", &format!("<{}>;expires={}", contact, expires));
        auth_reg.set_header("Expires", &expires.to_string());
        let auth_hdr_name = if challenge_resp.status_code == Some(407) {
            "Proxy-Authorization"
        } else {
            "Authorization"
        };
        auth_reg.set_header(auth_hdr_name, &auth_val);
        auth_reg.set_header("Max-Forwards", "70");
        auth_reg.set_header("User-Agent", "rust2rtc");

        self.socket
            .send_to(auth_reg.serialize().as_bytes(), server_addr)
            .await?;

        let resp2 = loop {
            let msg = match tokio::time::timeout(Duration::from_secs(5), rx.recv()).await {
                Ok(Some(m)) => m,
                Ok(None) => {
                    self.pending_responses.lock().await.remove(call_id);
                    bail!("SIP response channel closed");
                }
                Err(_) => {
                    self.pending_responses.lock().await.remove(call_id);
                    bail!("SIP authenticated registration timeout");
                }
            };
            if let Some(code) = msg.status_code
                && code >= 200 {
                    break msg;
                }
        };

        Ok(resp2)
    }

    /// Handle incoming SIP request or response
    async fn handle_message(self: &Arc<Self>, msg: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        if msg.is_response {
            debug!(code = ?msg.status_code, "Received SIP response");
            let call_id = msg.get_header("call-id").map(|s| s.trim().to_string());

            // Route to a live originate wait loop if one is still listening.
            if let Some(ref cid) = call_id {
                let pending = self.pending_responses.lock().await;
                if let Some(tx) = pending.get(cid.as_str()) {
                    let _ = tx.send(msg).await;
                    return Ok(());
                }
            }

            // No wait loop is listening (it already exited, e.g. on ring
            // timeout). If this is a final response to an INVITE we sent, ACK
            // it so the UAS stops retransmitting and does not get wedged in
            // "terminating".
            if let Some(cid) = call_id {
                let pc = {
                    let pending = self.pending_calls.lock().await;
                    pending.get(cid.as_str()).cloned()
                };
                if let Some(pc) = pc {
                    let is_invite_final = msg
                        .get_cseq()
                        .map(|(_, m)| m.eq_ignore_ascii_case("INVITE"))
                        .unwrap_or(false);
                    let code = msg.status_code.unwrap_or(0);
                    if is_invite_final && code >= 300 {
                        let to_hdr =
                            msg.get_header("to").unwrap_or(pc.to_uri.as_str()).to_string();
                        let mut ack = SipMessage::new_request(SipMethod::Ack, &pc.to_uri);
                        ack.set_header(
                            "Via",
                            &format!("SIP/2.0/UDP {}:{};branch={}", pc.local_ip, pc.local_sip_port, pc.branch),
                        );
                        ack.set_header(
                            "From",
                            &format!(
                                r#""{}" <{}>;tag={}"#,
                                self.config.display_name,
                                pc.from_uri,
                                pc.local_tag
                            ),
                        );
                        ack.set_header("To", &to_hdr);
                        ack.set_header("Call-ID", &pc.call_id);
                        ack.set_header("CSeq", &format!("{} ACK", pc.seq));
                        ack.set_header("Max-Forwards", "70");
                        ack.set_header("User-Agent", "rust2rtc");
                        let _ = self.socket.send_to(ack.serialize().as_bytes(), pc.target_addr).await;
                        self.pending_calls.lock().await.remove(cid.as_str());
                        debug!(
                            call_id = %cid,
                            code = code,
                            "ACKed late INVITE final response"
                        );
                    }
                }
            }
            return Ok(());
        }

        match msg.method {
            Some(SipMethod::Invite) => self.handle_invite(msg, peer_addr).await,
            Some(SipMethod::Ack) => {
                debug!("Received SIP ACK - Call connected");
                Ok(())
            }
            Some(SipMethod::Bye) => self.handle_bye(msg, peer_addr).await,
            Some(SipMethod::Cancel) => self.handle_cancel(msg, peer_addr).await,
            Some(SipMethod::Options) => self.handle_options(msg, peer_addr).await,
            Some(SipMethod::Other(ref m)) if m.eq_ignore_ascii_case("INFO") => {
                self.handle_info(msg, peer_addr).await
            }
            _ => {
                debug!("Unhandled SIP method: {:?}", msg.method);
                Ok(())
            }
        }
    }

    /// Helper to extract sprop-parameter-sets from local H.264 video track if available
    async fn lookup_h264_sprop(&self) -> Option<String> {
        let tracks = self.stream.get_tracks().await;
        let vt = tracks
            .iter()
            .find(|t| t.kind == MediaKind::Video && t.codec.name.eq_ignore_ascii_case("H264"))?;
        if let Some(ref fmtp) = vt.codec.fmtp
            && let Some(pos) = fmtp.find("sprop-parameter-sets=")
        {
            let after = &fmtp[pos + "sprop-parameter-sets=".len()..];
            let val = after.split(';').next().unwrap_or("").trim();
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
        if let Some(sprop_full) = vt.get_sprop()
            && let Some(val) = sprop_full.strip_prefix("sprop-parameter-sets=")
        {
            return Some(val.to_string());
        }
        None
    }

    /// Handle incoming call (e.g. from ESPHome intercom panel dialing doorbell) or in-dialog re-INVITE
    async fn handle_invite(self: &Arc<Self>, req: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        let call_id = req.get_header("call-id").unwrap_or("unknown").to_string();
        let from_hdr = req.get_header("from").unwrap_or("").to_string();
        let req_cseq = req.get_cseq().map(|(n, _)| n);

        // Parse SDP media from caller
        let media_info = parse_sdp_media(&req.body);
        let (audio_codec_kind, negotiated_audio_pt) = media_info.preferred_audio_codec();
        let peer_ip = peer_addr.ip().to_string();
        let sdp_ip = media_info
            .connection_ip
            .clone()
            .unwrap_or_else(|| peer_ip.clone());

        let remote_audio_opt = media_info
            .audio_port
            .and_then(|port| format!("{}:{}", peer_ip, port).parse::<SocketAddr>().ok());
        let alt_audio_addr = media_info.audio_port.and_then(|port| {
            if sdp_ip != peer_ip {
                format!("{}:{}", sdp_ip, port).parse::<SocketAddr>().ok()
            } else {
                None
            }
        });

        let remote_video_addr = media_info.video_port.and_then(|p| {
            let ip = if sdp_ip != "0.0.0.0" && !sdp_ip.is_empty() {
                &sdp_ip
            } else {
                &peer_ip
            };
            format!("{}:{}", ip, p).parse::<SocketAddr>().ok()
        });
        let alt_video_addr = media_info.video_port.and_then(|p| {
            if sdp_ip != peer_ip && !peer_ip.is_empty() {
                format!("{}:{}", peer_ip, p).parse::<SocketAddr>().ok()
            } else {
                None
            }
        });

        // 0. Check if call_id is already active (in-dialog re-INVITE or UDP retransmit) or cap reached
        enum InviteAction {
            Existing {
                local_audio_port: u16,
                audio_pt: u8,
                local_video_port: Option<u16>,
                video_codec: Option<(VideoCodecKind, u8)>,
                dialog_local_tag: String,
                is_reinvite: bool,
                audio_dir: SdpDirection,
            },
            Busy,
            NewCall,
        }

        let action = {
            let mut active = self.active_calls.lock().await;
            if let Some(existing) = active.get_mut(&call_id) {
                if let Some(ra) = remote_audio_opt {
                    existing.update_remote_targets(
                        (ra, alt_audio_addr),
                        remote_video_addr.map(|rv| (rv, alt_video_addr)),
                    );
                }
                let is_reinvite = match (req_cseq, existing.last_invite_cseq) {
                    (Some(c), Some(prev)) => c != prev,
                    _ => false,
                };
                if is_reinvite {
                    existing.last_invite_cseq = req_cseq;
                    match media_info.audio_direction {
                        SdpDirection::RecvOnly | SdpDirection::Inactive => {
                            existing.set_explicit_muted(true);
                        }
                        SdpDirection::SendRecv | SdpDirection::SendOnly => {
                            existing.set_explicit_muted(false);
                        }
                    }
                }
                InviteAction::Existing {
                    local_audio_port: existing.local_audio_port,
                    audio_pt: existing.audio_pt,
                    local_video_port: existing.local_video_port,
                    video_codec: existing.video_codec,
                    dialog_local_tag: existing
                        .dialog
                        .as_ref()
                        .map(|d| d.local_tag.clone())
                        .unwrap_or_else(|| self.local_tag.clone()),
                    is_reinvite,
                    audio_dir: media_info.audio_direction,
                }
            } else if active.len() >= MAX_CONCURRENT_SIP_CALLS {
                InviteAction::Busy
            } else {
                InviteAction::NewCall
            }
        };

        match action {
            InviteAction::Busy => {
                warn!(
                    new_call_id = %call_id,
                    stream = %self.config.stream_name,
                    max = MAX_CONCURRENT_SIP_CALLS,
                    "Rejecting incoming call with 486 Busy Here: concurrent call limit reached"
                );
                let busy_resp = self.create_reply(&req, 486, "Busy Here");
                self.socket
                    .send_to(busy_resp.serialize().as_bytes(), peer_addr)
                    .await?;
                return Ok(());
            }
            InviteAction::Existing {
                local_audio_port,
                audio_pt,
                local_video_port,
                video_codec,
                dialog_local_tag,
                is_reinvite,
                audio_dir,
            } => {
                if is_reinvite {
                    info!(
                        call_id = %call_id,
                        stream = %self.config.stream_name,
                        audio_dir = ?audio_dir,
                        "Processed in-dialog SIP re-INVITE"
                    );
                    match audio_dir {
                        SdpDirection::RecvOnly | SdpDirection::Inactive => {
                            self.talk_arbiter.release_if_owner(&call_id).await;
                        }
                        SdpDirection::SendRecv | SdpDirection::SendOnly => {
                            self.talk_arbiter.force_claim(&call_id).await;
                        }
                    }
                } else {
                    debug!(call_id = %call_id, "Re-answering retransmitted SIP INVITE for active dialog");
                }

                let sprop = if video_codec.is_some_and(|(k, _)| k == VideoCodecKind::H264) {
                    self.lookup_h264_sprop().await
                } else {
                    None
                };
                let answer_sdp = build_sdp(
                    &self.config.local_ip,
                    local_audio_port,
                    audio_pt,
                    local_video_port,
                    video_codec,
                    sprop.as_deref(),
                );
                let local_port = self.socket.local_addr()?.port();
                let contact_user = if !self.config.auth_user.is_empty() {
                    &self.config.auth_user
                } else {
                    &self.config.extension
                };
                let contact = format!("sip:{}@{}:{}", contact_user, self.config.local_ip, local_port);
                let mut ok_resp = self.create_reply_with_tag(&req, 200, "OK", &dialog_local_tag);
                ok_resp.set_header("Contact", &format!("<{}>", contact));
                ok_resp.set_header("Content-Type", "application/sdp");
                ok_resp.set_header("Content-Length", &answer_sdp.len().to_string());
                ok_resp.body = answer_sdp;
                self.socket
                    .send_to(ok_resp.serialize().as_bytes(), peer_addr)
                    .await?;
                return Ok(());
            }
            InviteAction::NewCall => {}
        }

        info!(
            call_id = %call_id,
            from = ?req.get_header("from"),
            stream = %self.config.stream_name,
            "Incoming SIP call received"
        );

        let dialog_local_tag = uuid::Uuid::new_v4().to_string()[..8].to_string();

        // 1. Send 100 Trying
        let trying = self.create_reply_with_tag(&req, 100, "Trying", &dialog_local_tag);
        self.socket.send_to(trying.serialize().as_bytes(), peer_addr).await?;

        // 2. Send 180 Ringing
        let ringing = self.create_reply_with_tag(&req, 180, "Ringing", &dialog_local_tag);
        self.socket.send_to(ringing.serialize().as_bytes(), peer_addr).await?;

        info!(
            call_id = %call_id,
            peer = %peer_addr,
            sdp_ip = %sdp_ip,
            audio_port = ?media_info.audio_port,
            audio_dir = ?media_info.audio_direction,
            video_port = ?media_info.video_port,
            "Parsed caller SDP media"
        );
        debug!(call_id = %call_id, raw_sdp = %req.body, "Full incoming SDP");

        let remote_audio_addr = match remote_audio_opt {
            Some(addr) => addr,
            None => bail!("Caller SDP did not specify audio port"),
        };

        let negotiated_video = media_info.preferred_video_codec();
        let (negotiated_video_codec, negotiated_video_pt) = match negotiated_video {
            Some((kind, pt)) => (kind, pt),
            None => (VideoCodecKind::H264, 96),
        };

        // Construct dialog info for incoming call
        let (remote_uri, remote_tag) = extract_uri_and_tag(&from_hdr);
        let to_hdr = req.get_header("to").unwrap_or("");
        let (local_uri, _) = extract_uri_and_tag(to_hdr);
        let contact_hdr = req.get_header("contact");
        let request_uri = contact_hdr
            .map(|c| extract_uri_and_tag(c).0)
            .filter(|u| !u.is_empty())
            .unwrap_or_else(|| remote_uri.clone());

        let dialog = SipDialog {
            call_id: call_id.clone(),
            peer_addr,
            request_uri,
            local_uri,
            remote_uri,
            local_tag: dialog_local_tag.clone(),
            remote_tag,
        };

        let initial_explicit_muted = matches!(
            media_info.audio_direction,
            SdpDirection::RecvOnly | SdpDirection::Inactive
        );

        // 4. Start media bridge session using shared stream video
        let mut session = SipCallSession::start(
            call_id.clone(),
            from_hdr,
            Arc::clone(&self.stream),
            Arc::clone(&self.talk_arbiter),
            self.rtsp_port,
            Arc::clone(&self.ffmpeg),
            &self.config.local_ip,
            remote_audio_addr,
            alt_audio_addr,
            audio_codec_kind,
            negotiated_audio_pt,
            remote_video_addr,
            alt_video_addr,
            negotiated_video_codec,
            negotiated_video_pt,
            initial_explicit_muted,
        )
        .await?;
        session.last_invite_cseq = req_cseq;
        session.set_dialog(dialog);

        // Insert into active_calls (guard against concurrent duplicate INVITEs racing)
        let (dup_session, local_audio_port, local_video_port, answer_audio_pt, answer_video_codec, reply_tag) = {
            let mut active = self.active_calls.lock().await;
            if let Some(existing) = active.get(&call_id) {
                (
                    Some(session),
                    existing.local_audio_port,
                    existing.local_video_port,
                    existing.audio_pt,
                    existing.video_codec,
                    existing
                        .dialog
                        .as_ref()
                        .map(|d| d.local_tag.clone())
                        .unwrap_or_else(|| dialog_local_tag.clone()),
                )
            } else {
                let ap = session.local_audio_port;
                let vp = session.local_video_port;
                let apt = session.audio_pt;
                let vc = session.video_codec;
                active.insert(call_id.clone(), session);
                (None, ap, vp, apt, vc, dialog_local_tag.clone())
            }
        };

        if let Some(mut dup) = dup_session {
            dup.stop().await;
        } else {
            // Spawn per-call maximum duration watchdog
            let call_account = Arc::clone(self);
            let call_id_timeout = call_id.clone();
            let max_secs = self
                .config
                .max_call_duration_secs
                .unwrap_or(DEFAULT_MAX_CALL_DURATION_SECS);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(max_secs)).await;
                let removed = {
                    let mut active = call_account.active_calls.lock().await;
                    active.remove(&call_id_timeout)
                };
                if let Some(mut session) = removed {
                    warn!(
                        call_id = %call_id_timeout,
                        stream = %call_account.config.stream_name,
                        max_secs = max_secs,
                        "Inbound SIP call reached maximum duration limit; terminating with BYE"
                    );
                    if let Some(ref dialog) = session.dialog {
                        let _ = call_account.send_bye(dialog).await;
                    }
                    session.stop().await;
                }
            });
        }

        // Extract sprop-parameter-sets from video track if native H.264 is available
        let sprop = if answer_video_codec.is_some_and(|(k, _)| k == VideoCodecKind::H264) {
            self.lookup_h264_sprop().await
        } else {
            None
        };

        // 5. Send 200 OK with Answer SDP
        let answer_sdp = build_sdp(
            &self.config.local_ip,
            local_audio_port,
            answer_audio_pt,
            local_video_port,
            answer_video_codec,
            sprop.as_deref(),
        );
        let local_port = self.socket.local_addr()?.port();
        let contact_user = if !self.config.auth_user.is_empty() {
            &self.config.auth_user
        } else {
            &self.config.extension
        };
        let contact = format!("sip:{}@{}:{}", contact_user, self.config.local_ip, local_port);

        let mut ok_resp = self.create_reply_with_tag(&req, 200, "OK", &reply_tag);
        ok_resp.set_header("Contact", &format!("<{}>", contact));
        ok_resp.set_header("Content-Type", "application/sdp");
        ok_resp.set_header("Content-Length", &answer_sdp.len().to_string());
        ok_resp.body = answer_sdp;

        self.socket.send_to(ok_resp.serialize().as_bytes(), peer_addr).await?;
        info!(call_id = %call_id, "SIP call answered with 200 OK");

        Ok(())
    }

    /// Handle BYE (call hung up)
    async fn handle_bye(&self, req: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        let call_id = req.get_header("call-id").unwrap_or("unknown");
        info!(call_id = %call_id, "SIP call terminated by peer (BYE)");

        let removed = {
            let mut active = self.active_calls.lock().await;
            active.remove(call_id)
        };
        if let Some(mut session) = removed {
            session.stop().await;
        }

        let ok_resp = self.create_reply(&req, 200, "OK");
        self.socket.send_to(ok_resp.serialize().as_bytes(), peer_addr).await?;
        Ok(())
    }

    /// Handle CANCEL
    async fn handle_cancel(&self, req: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        let ok_resp = self.create_reply(&req, 200, "OK");
        self.socket.send_to(ok_resp.serialize().as_bytes(), peer_addr).await?;

        let call_id = req.get_header("call-id").unwrap_or("unknown");
        let removed = {
            let mut active = self.active_calls.lock().await;
            active.remove(call_id)
        };
        if let Some(mut session) = removed {
            session.stop().await;
        }
        Ok(())
    }

    /// Handle OPTIONS (keepalive ping)
    async fn handle_options(&self, req: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        let ok_resp = self.create_reply(&req, 200, "OK");
        self.socket.send_to(ok_resp.serialize().as_bytes(), peer_addr).await?;
        Ok(())
    }

    /// Handle INFO (e.g. Picture Fast Update / keyframe request)
    async fn handle_info(&self, req: SipMessage, peer_addr: SocketAddr) -> Result<()> {
        let call_id = req.get_header("call-id").unwrap_or("unknown");
        info!(call_id = %call_id, body = %req.body, "Received SIP INFO request - replying 200 OK");
        let ok_resp = self.create_reply(&req, 200, "OK");
        self.socket.send_to(ok_resp.serialize().as_bytes(), peer_addr).await?;
        Ok(())
    }

    /// Trigger an outbound call to an extension or ring group (e.g. Doorbell button pressed)
    pub async fn trigger_outbound_call(self: &Arc<Self>, target_extension: &str) -> Result<()> {
        self.originate_parallel_call(&[target_extension.to_string()]).await
    }

    /// Build an `Authorization` / `Proxy-Authorization` header for a 401/407 INVITE challenge.
    fn build_invite_auth_header(&self, challenge_resp: &SipMessage, to_uri: &str) -> Option<(&'static str, String)> {
        let auth_hdr = challenge_resp
            .get_header("www-authenticate")
            .or_else(|| challenge_resp.get_header("proxy-authenticate"))?;

        let realm = extract_param(auth_hdr, "realm").unwrap_or_else(|| self.config.domain.clone());
        let nonce = extract_param(auth_hdr, "nonce")?;
        let qop = extract_param(auth_hdr, "qop");
        let opaque = extract_param(auth_hdr, "opaque");
        let algorithm = extract_param(auth_hdr, "algorithm");
        let username = if !self.config.auth_user.is_empty() {
            &self.config.auth_user
        } else {
            &self.config.extension
        };

        let mut val = if qop.as_deref().is_some_and(|q| q.contains("auth")) {
            let nc = "00000001";
            let cnonce = uuid::Uuid::new_v4().to_string()[..8].to_string();
            let digest_resp = compute_digest_response_qop(
                username,
                &realm,
                &self.config.password,
                "INVITE",
                to_uri,
                &nonce,
                "auth",
                nc,
                &cnonce,
            );
            format!(
                r#"Digest username="{}", realm="{}", nonce="{}", uri="{}", response="{}", qop=auth, nc={}, cnonce="{}""#,
                username, realm, nonce, to_uri, digest_resp, nc, cnonce
            )
        } else {
            let digest_resp = compute_digest_response(
                username,
                &realm,
                &self.config.password,
                "INVITE",
                to_uri,
                &nonce,
            );
            format!(
                r#"Digest username="{}", realm="{}", nonce="{}", uri="{}", response="{}""#,
                username, realm, nonce, to_uri, digest_resp
            )
        };

        if let Some(op) = opaque {
            val.push_str(&format!(r#", opaque="{}""#, op));
        }
        if let Some(alg) = algorithm {
            val.push_str(&format!(r#", algorithm={}"#, alg));
        }

        let hdr_name = if challenge_resp.status_code == Some(407) {
            "Proxy-Authorization"
        } else {
            "Authorization"
        };
        Some((hdr_name, val))
    }

    async fn resolve_sip_target(&self, target: &str, server_default: SocketAddr) -> (String, String, SocketAddr) {
        let target_trimmed = target.trim();
        if let Some(clean) = target_trimmed.strip_prefix("sip:").or_else(|| target_trimmed.contains('@').then_some(target_trimmed))
            && let Some((u, host_part)) = clean.split_once('@')
        {
            let addr = match tokio::net::lookup_host(host_part).await {
                Ok(mut addrs) => addrs.next().unwrap_or(server_default),
                Err(_) => server_default,
            };
            return (u.to_string(), host_part.to_string(), addr);
        }
        if target_trimmed.contains(':') {
            let addr = match tokio::net::lookup_host(target_trimmed).await {
                Ok(mut addrs) => addrs.next().unwrap_or(server_default),
                Err(_) => server_default,
            };
            return ("intercom".to_string(), target_trimmed.to_string(), addr);
        }
        (target_trimmed.to_string(), self.config.domain.clone(), server_default)
    }

    fn local_ip_for_target(target: SocketAddr, fallback: &str) -> String {
        let bind_addr = if target.is_ipv6() { "[::]:0" } else { "0.0.0.0:0" };
        if let Ok(sock) = std::net::UdpSocket::bind(bind_addr) {
            if sock.connect(target).is_ok() {
                if let Ok(local) = sock.local_addr() {
                    let ip = local.ip().to_string();
                    if ip != "0.0.0.0" && ip != "::" {
                        return ip;
                    }
                }
            }
        }
        fallback.to_string()
    }

    #[allow(clippy::too_many_arguments)]
    fn build_outbound_invite(
        &self,
        to_uri: &str,
        from_uri: &str,
        local_ip: &str,
        local_tag: &str,
        local_sip_port: u16,
        branch: &str,
        call_id: &str,
        seq: u32,
        offer_sdp: &str,
        extra_auth: Option<(&str, &str)>,
        conference_auto_answer: bool,
    ) -> SipMessage {
        let contact_user = if !self.config.auth_user.is_empty() {
            &self.config.auth_user
        } else {
            &self.config.extension
        };
        let contact = format!("sip:{}@{}:{}", contact_user, local_ip, local_sip_port);

        let mut invite = SipMessage::new_request(SipMethod::Invite, to_uri);
        invite.set_header(
            "Via",
            &format!("SIP/2.0/UDP {}:{};branch={};rport", local_ip, local_sip_port, branch),
        );
        invite.set_header(
            "From",
            &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, from_uri, local_tag),
        );
        invite.set_header("To", &format!("<{}>", to_uri));
        invite.set_header("Call-ID", call_id);
        invite.set_header("CSeq", &format!("{} INVITE", seq));
        invite.set_header("Contact", &format!("<{}>", contact));
        if conference_auto_answer {
            invite.set_header("Call-Info", &format!("<sip:{}>;answer-after=0", self.config.domain));
            invite.set_header("Alert-Info", "<http://127.0.0.1>;info=alert-autoanswer");
            invite.set_header("X-Doorbell-Preview", "true");
        }
        if let Some((hdr, val)) = extra_auth {
            invite.set_header(hdr, val);
        }
        invite.set_header("Content-Type", "application/sdp");
        invite.set_header("Content-Length", &offer_sdp.len().to_string());
        invite.set_header("Max-Forwards", "70");
        invite.set_header("User-Agent", "rust2rtc");
        invite.body = offer_sdp.to_string();
        invite
    }

    /// Place an outbound doorbell video conference call to all target intercom panels.
    /// Each target gets its own RTP sockets, keeps its session alive on answer (no CANCEL
    /// of sibling panels), starts muted with `talk_owner = None`, and hangs up panels that
    /// remain muted past `preview_timeout_secs` (unless 0).
    pub async fn originate_conference_call(
        self: &Arc<Self>,
        targets: &[String],
        preview_timeout_secs: u64,
    ) -> Result<()> {
        if targets.is_empty() {
            bail!("No targets provided for outbound conference call");
        }

        if let Some(ref owner) = self.talk_arbiter.current_owner() {
            info!(
                stream = %self.config.stream_name,
                owner = %owner,
                "Doorbell talk already active; ignoring conference ring trigger"
            );
            return Ok(());
        }

        let current_active = self.active_calls.lock().await.len();
        if current_active >= MAX_CONCURRENT_SIP_CALLS {
            info!(
                stream = %self.config.stream_name,
                active = current_active,
                "Concurrent SIP call limit already reached; ignoring conference ring trigger"
            );
            return Ok(());
        }

        let server_default: SocketAddr = tokio::net::lookup_host(&self.config.server)
            .await?
            .next()
            .context("Failed to resolve SIP server address")?;
        let local_sip_port = self.socket.local_addr()?.port();

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum LegState {
            Ringing,
            Answered,
            Failed,
        }

        struct ConfLeg {
            target_addr: SocketAddr,
            local_ip: String,
            call_id: String,
            to_uri: String,
            from_uri: String,
            local_tag: String,
            branch: String,
            seq: u32,
            offer_sdp: String,
            audio_sock: Option<Arc<UdpSocket>>,
            video_sock: Option<Arc<UdpSocket>>,
            auth_retried: bool,
            state: LegState,
        }

        let mut legs = Vec::new();
        let (unified_tx, mut unified_rx) = mpsc::channel::<(usize, SipMessage)>(64);
        let available_slots = MAX_CONCURRENT_SIP_CALLS.saturating_sub(current_active);

        for target in targets.iter().take(available_slots) {
            let target_trimmed = target.trim();
            if target_trimmed.is_empty() {
                continue;
            }
            let (target_user, target_domain, target_addr) =
                self.resolve_sip_target(target_trimmed, server_default).await;
            let leg_local_ip = Self::local_ip_for_target(target_addr, &self.config.local_ip);

            let audio_sock = Arc::new(
                UdpSocket::bind("0.0.0.0:0")
                    .await
                    .context("Failed to bind audio RTP socket for doorbell conference leg")?,
            );
            let video_sock = Arc::new(
                UdpSocket::bind("0.0.0.0:0")
                    .await
                    .context("Failed to bind video RTP socket for doorbell conference leg")?,
            );
            let local_audio_port = audio_sock.local_addr()?.port();
            let local_video_port = video_sock.local_addr()?.port();

            let sess_id = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();
            let offer_sdp = format!(
                "v=0\r\n\
                 o=- {sess_id} 1 IN IP4 {local_ip}\r\n\
                 s=rust2rtc\r\n\
                 c=IN IP4 {local_ip}\r\n\
                 t=0 0\r\n\
                 m=audio {local_audio_port} RTP/AVP 96 8 0 101\r\n\
                 a=rtpmap:96 L16/16000/1\r\n\
                 a=rtpmap:8 PCMA/8000\r\n\
                 a=rtpmap:0 PCMU/8000\r\n\
                 a=rtpmap:101 telephone-event/8000\r\n\
                 a=ptime:10\r\n\
                 a=sendrecv\r\n\
                 m=video {local_video_port} RTP/AVP 26\r\n\
                 a=rtpmap:26 JPEG/90000\r\n\
                 a=sendonly\r\n",
                sess_id = sess_id,
                local_ip = leg_local_ip,
                local_audio_port = local_audio_port,
                local_video_port = local_video_port,
            );

            let idx = legs.len();
            let call_id = format!("conf-{}@{}", uuid::Uuid::new_v4(), leg_local_ip);
            let local_tag = uuid::Uuid::new_v4().to_string()[..8].to_string();
            let branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
            let seq = self.cseq.fetch_add(1, Ordering::SeqCst);
            let from_uri = format!("sip:{}@{}", self.config.extension, self.config.domain);
            let to_uri = format!("sip:{}@{}", target_user, target_domain);

            let (tx, mut rx) = mpsc::channel(16);
            self.pending_responses.lock().await.insert(call_id.clone(), tx);

            let u_tx = unified_tx.clone();
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    if u_tx.send((idx, msg)).await.is_err() {
                        break;
                    }
                }
            });

            let invite = self.build_outbound_invite(
                &to_uri,
                &from_uri,
                &leg_local_ip,
                &local_tag,
                local_sip_port,
                &branch,
                &call_id,
                seq,
                &offer_sdp,
                None,
                true,
            );

            info!(
                target = %target_addr,
                local_ip = %leg_local_ip,
                to = %to_uri,
                call_id = %call_id,
                stream = %self.config.stream_name,
                "Calling intercom panel via doorbell conference INVITE"
            );

            if let Err(e) = self.socket.send_to(invite.serialize().as_bytes(), target_addr).await {
                warn!(target = %target_addr, "Failed to send conference INVITE: {}", e);
                self.pending_responses.lock().await.remove(&call_id);
                continue;
            }

            self.pending_calls.lock().await.insert(
                call_id.clone(),
                PendingCall {
                    call_id: call_id.clone(),
                    target_addr,
                    to_uri: to_uri.clone(),
                    from_uri: from_uri.clone(),
                    branch: branch.clone(),
                    seq,
                    local_ip: leg_local_ip.clone(),
                    local_sip_port,
                    local_tag: local_tag.clone(),
                },
            );

            legs.push(ConfLeg {
                target_addr,
                local_ip: leg_local_ip,
                call_id,
                to_uri,
                from_uri,
                local_tag,
                branch,
                seq,
                offer_sdp,
                audio_sock: Some(audio_sock),
                video_sock: Some(video_sock),
                auth_retried: false,
                state: LegState::Ringing,
            });
        }

        if legs.is_empty() {
            bail!("Failed to dispatch doorbell conference INVITE to any target");
        }

        drop(unified_tx);

        let ring_wait_secs = if preview_timeout_secs > 0 {
            preview_timeout_secs.clamp(10, 25)
        } else {
            20
        };
        let ring_timeout = tokio::time::sleep(Duration::from_secs(ring_wait_secs));
        tokio::pin!(ring_timeout);

        while legs.iter().any(|l| l.state == LegState::Ringing) {
            tokio::select! {
                _ = &mut ring_timeout => {
                    info!(stream = %self.config.stream_name, "Doorbell conference ring window finished");
                    break;
                }
                maybe_item = unified_rx.recv() => {
                    let Some((idx, msg)) = maybe_item else { break };
                    let Some(code) = msg.status_code else { continue };
                    let leg = &mut legs[idx];
                    debug!(target = %leg.target_addr, call_id = %leg.call_id, code = code, "Conference leg SIP response");

                    if (100..200).contains(&code) {
                        if code == 180 || code == 183 {
                            info!(target = %leg.target_addr, call_id = %leg.call_id, "Intercom panel ringing (180/183)");
                        }
                        continue;
                    }

                    if (code == 401 || code == 407) && leg.state == LegState::Ringing && !leg.auth_retried {
                        // ACK challenge response first
                        let mut ack = SipMessage::new_request(SipMethod::Ack, &leg.to_uri);
                        ack.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, leg.branch));
                        ack.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, leg.local_tag));
                        ack.set_header("To", msg.get_header("to").unwrap_or(&leg.to_uri));
                        ack.set_header("Call-ID", &leg.call_id);
                        ack.set_header("CSeq", &format!("{} ACK", leg.seq));
                        ack.set_header("Max-Forwards", "70");
                        ack.set_header("User-Agent", "rust2rtc");
                        let _ = self.socket.send_to(ack.serialize().as_bytes(), leg.target_addr).await;

                        if let Some((hdr_name, auth_val)) = self.build_invite_auth_header(&msg, &leg.to_uri) {
                            leg.seq = self.cseq.fetch_add(1, Ordering::SeqCst);
                            leg.branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
                            leg.auth_retried = true;
                            let auth_inv = self.build_outbound_invite(
                                &leg.to_uri,
                                &leg.from_uri,
                                &leg.local_ip,
                                &leg.local_tag,
                                local_sip_port,
                                &leg.branch,
                                &leg.call_id,
                                leg.seq,
                                &leg.offer_sdp,
                                Some((hdr_name, &auth_val)),
                                true,
                            );
                            if let Err(e) = self.socket.send_to(auth_inv.serialize().as_bytes(), leg.target_addr).await {
                                warn!(target = %leg.target_addr, "Failed to resend authenticated conference INVITE: {}", e);
                                leg.state = LegState::Failed;
                            }
                        } else {
                            warn!(target = %leg.target_addr, code = code, "Unable to build digest auth for conference INVITE challenge");
                            leg.state = LegState::Failed;
                        }
                        continue;
                    }

                    if code == 200
                        && msg
                            .get_cseq()
                            .map(|(_, m)| m.eq_ignore_ascii_case("INVITE"))
                            .unwrap_or(false)
                    {
                        let contact_hdr = msg.get_header("contact");
                        let request_uri = contact_hdr
                            .map(|c| extract_uri_and_tag(c).0)
                            .filter(|u| !u.is_empty())
                            .unwrap_or_else(|| leg.to_uri.clone());

                        let mut ack = SipMessage::new_request(SipMethod::Ack, &request_uri);
                        let ack_branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
                        ack.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, ack_branch));
                        ack.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, leg.local_tag));
                        let to_hdr = msg.get_header("to").unwrap_or(&leg.to_uri);
                        ack.set_header("To", to_hdr);
                        ack.set_header("Call-ID", &leg.call_id);
                        ack.set_header("CSeq", &format!("{} ACK", leg.seq));
                        ack.set_header("Max-Forwards", "70");
                        ack.set_header("User-Agent", "rust2rtc");
                        let _ = self.socket.send_to(ack.serialize().as_bytes(), leg.target_addr).await;

                        if leg.state != LegState::Ringing {
                            continue;
                        }
                        leg.state = LegState::Answered;

                        let Some(audio_sock) = leg.audio_sock.take() else { continue };
                        let video_sock = leg.video_sock.take();

                        let media_info = parse_sdp_media(&msg.body);
                        let (audio_codec_kind, negotiated_audio_pt) = media_info.preferred_audio_codec();
                        let peer_ip = leg.target_addr.ip().to_string();
                        let sdp_ip = media_info.connection_ip.clone().unwrap_or_else(|| peer_ip.clone());
                        let audio_port = media_info.audio_port.unwrap_or(40000);
                        let remote_audio_addr = format!("{}:{}", peer_ip, audio_port)
                            .parse::<SocketAddr>()
                            .unwrap_or(leg.target_addr);
                        let alt_audio_addr = if sdp_ip != peer_ip {
                            format!("{}:{}", sdp_ip, audio_port).parse::<SocketAddr>().ok()
                        } else {
                            None
                        };

                        let negotiated_video = media_info.preferred_video_codec();
                        let (negotiated_video_codec, negotiated_video_pt) = match negotiated_video {
                            Some((kind, pt)) => (kind, pt),
                            None => (VideoCodecKind::Jpeg, 26),
                        };
                        let remote_video_addr = media_info.video_port.and_then(|p| {
                            let ip = if sdp_ip != "0.0.0.0" && !sdp_ip.is_empty() { &sdp_ip } else { &peer_ip };
                            format!("{}:{}", ip, p).parse::<SocketAddr>().ok()
                        });
                        let alt_video_addr = media_info.video_port.and_then(|p| {
                            if sdp_ip != peer_ip && !peer_ip.is_empty() {
                                format!("{}:{}", peer_ip, p).parse::<SocketAddr>().ok()
                            } else {
                                None
                            }
                        });

                        let initial_explicit_muted = matches!(
                            media_info.audio_direction,
                            SdpDirection::RecvOnly | SdpDirection::Inactive
                        );

                        match SipCallSession::start_with_sockets(
                            leg.call_id.clone(),
                            leg.to_uri.clone(),
                            Arc::clone(&self.stream),
                            Arc::clone(&self.talk_arbiter),
                            self.rtsp_port,
                            Arc::clone(&self.ffmpeg),
                            &leg.local_ip,
                            audio_sock,
                            video_sock,
                            remote_audio_addr,
                            alt_audio_addr,
                            audio_codec_kind,
                            negotiated_audio_pt,
                            remote_video_addr,
                            alt_video_addr,
                            negotiated_video_codec,
                            negotiated_video_pt,
                            initial_explicit_muted,
                        )
                        .await
                        {
                            Ok(mut session) => {
                                let (remote_uri, remote_tag) = extract_uri_and_tag(to_hdr);
                                let dialog = SipDialog {
                                    call_id: leg.call_id.clone(),
                                    peer_addr: leg.target_addr,
                                    request_uri,
                                    local_uri: leg.from_uri.clone(),
                                    remote_uri,
                                    local_tag: leg.local_tag.clone(),
                                    remote_tag,
                                };
                                session.set_dialog(dialog);
                                self.active_calls.lock().await.insert(leg.call_id.clone(), session);
                                self.pending_calls.lock().await.remove(leg.call_id.as_str());
                                info!(
                                    target = %leg.target_addr,
                                    to = %leg.to_uri,
                                    call_id = %leg.call_id,
                                    stream = %self.config.stream_name,
                                    "Panel joined doorbell conference call (muted video preview)"
                                );

                                // Spawn per-leg preview/max-duration watchdog
                                let call_account = Arc::clone(self);
                                let call_id_wd = leg.call_id.clone();
                                let arbiter_wd = Arc::clone(&self.talk_arbiter);
                                let max_secs = self
                                    .config
                                    .max_call_duration_secs
                                    .unwrap_or(DEFAULT_MAX_CALL_DURATION_SECS);
                                tokio::spawn(async move {
                                    let mut remaining_max = max_secs;
                                    if preview_timeout_secs > 0 {
                                        let mut rx = arbiter_wd.subscribe();
                                        let mut ever_claimed_talk =
                                            rx.borrow().0.as_deref() == Some(call_id_wd.as_str());
                                        let deadline =
                                            tokio::time::Instant::now() + Duration::from_secs(preview_timeout_secs);
                                        loop {
                                            if rx.borrow().0.as_deref() == Some(call_id_wd.as_str()) {
                                                ever_claimed_talk = true;
                                            }
                                            let now = tokio::time::Instant::now();
                                            if now >= deadline {
                                                break;
                                            }
                                            if tokio::time::timeout(deadline - now, rx.changed()).await.is_err() {
                                                break;
                                            }
                                        }
                                        if !ever_claimed_talk {
                                            let removed = {
                                                let mut active = call_account.active_calls.lock().await;
                                                active.remove(&call_id_wd)
                                            };
                                            if let Some(mut sess) = removed {
                                                info!(
                                                    call_id = %call_id_wd,
                                                    stream = %call_account.config.stream_name,
                                                    preview_timeout_secs = preview_timeout_secs,
                                                    "Doorbell preview call timed out without unmute; sending BYE"
                                                );
                                                if let Some(ref dialog) = sess.dialog {
                                                    let _ = call_account.send_bye(dialog).await;
                                                }
                                                sess.stop().await;
                                            }
                                            return;
                                        }
                                        remaining_max = max_secs.saturating_sub(preview_timeout_secs);
                                    }

                                    tokio::time::sleep(Duration::from_secs(remaining_max)).await;
                                    let removed = {
                                        let mut active = call_account.active_calls.lock().await;
                                        active.remove(&call_id_wd)
                                    };
                                    if let Some(mut sess) = removed {
                                        warn!(
                                            call_id = %call_id_wd,
                                            stream = %call_account.config.stream_name,
                                            max_secs = max_secs,
                                            "Doorbell conference call reached maximum duration limit; sending BYE"
                                        );
                                        if let Some(ref dialog) = sess.dialog {
                                            let _ = call_account.send_bye(dialog).await;
                                        }
                                        sess.stop().await;
                                    }
                                });
                            }
                            Err(e) => {
                                warn!(target = %leg.target_addr, call_id = %leg.call_id, "Failed to start conference session: {}", e);
                                leg.state = LegState::Failed;
                            }
                        }
                        continue;
                    }

                    if code >= 300 && leg.state == LegState::Ringing {
                        warn!(target = %leg.target_addr, call_id = %leg.call_id, code = code, "Doorbell conference leg rejected/ended");
                        let mut non2xx_ack = SipMessage::new_request(SipMethod::Ack, &leg.to_uri);
                        non2xx_ack.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, leg.branch));
                        non2xx_ack.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, leg.local_tag));
                        non2xx_ack.set_header("To", msg.get_header("to").unwrap_or(&leg.to_uri));
                        non2xx_ack.set_header("Call-ID", &leg.call_id);
                        non2xx_ack.set_header("CSeq", &format!("{} ACK", leg.seq));
                        non2xx_ack.set_header("Max-Forwards", "70");
                        non2xx_ack.set_header("User-Agent", "rust2rtc");
                        let _ = self.socket.send_to(non2xx_ack.serialize().as_bytes(), leg.target_addr).await;
                        self.pending_calls.lock().await.remove(leg.call_id.as_str());
                        leg.state = LegState::Failed;
                    }
                }
            }
        }

        // Cancel only legs still ringing; keep all answered panels alive
        for leg in &legs {
            if leg.state == LegState::Ringing {
                let mut cancel = SipMessage::new_request(SipMethod::Cancel, &leg.to_uri);
                cancel.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, leg.branch));
                cancel.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, leg.local_tag));
                cancel.set_header("To", &format!("<{}>", leg.to_uri));
                cancel.set_header("Call-ID", &leg.call_id);
                cancel.set_header("CSeq", &format!("{} CANCEL", leg.seq));
                cancel.set_header("Max-Forwards", "70");
                cancel.set_header("User-Agent", "rust2rtc");
                let _ = self.socket.send_to(cancel.serialize().as_bytes(), leg.target_addr).await;
            }
        }
        let mut pending = self.pending_responses.lock().await;
        for leg in &legs {
            pending.remove(&leg.call_id);
        }

        Ok(())
    }

    /// Place a parallel fork / conference call to multiple intercom targets.
    /// Rings all target screens in parallel with camera video + audio.
    /// The first target to answer wins, and all other ringing targets are cancelled.
    pub async fn originate_parallel_call(self: &Arc<Self>, targets: &[String]) -> Result<()> {
        if targets.is_empty() {
            bail!("No targets provided for outbound parallel call");
        }

        // Check if a call is already active on this account
        {
            let active = self.active_calls.lock().await;
            if !active.is_empty() {
                info!(
                    stream = %self.config.stream_name,
                    "Call session already active for stream; ignoring trigger"
                );
                return Ok(());
            }
        }

        let server_default: SocketAddr = tokio::net::lookup_host(&self.config.server)
            .await?
            .next()
            .context("Failed to resolve SIP server address")?;

        let audio_sock = Arc::new(
            UdpSocket::bind("0.0.0.0:0")
                .await
                .context("Failed to bind audio RTP socket for doorbell call")?,
        );
        let video_sock = Arc::new(
            UdpSocket::bind("0.0.0.0:0")
                .await
                .context("Failed to bind video RTP socket for doorbell call")?,
        );
        let local_audio_port = audio_sock.local_addr()?.port();
        let local_video_port = video_sock.local_addr()?.port();
        let local_sip_port = self.socket.local_addr()?.port();

        let sess_id = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        struct DialLeg {
            target_addr: SocketAddr,
            local_ip: String,
            call_id: String,
            to_uri: String,
            from_uri: String,
            branch: String,
            seq: u32,
        }

        let mut legs = Vec::new();
        let (unified_tx, mut unified_rx) = mpsc::channel::<(usize, SipMessage)>(32);

        for (idx, target) in targets.iter().enumerate() {
            let target_trimmed = target.trim();
            if target_trimmed.is_empty() {
                continue;
            }

            let (target_user, target_domain, target_addr) =
                self.resolve_sip_target(target_trimmed, server_default).await;
            let leg_local_ip = Self::local_ip_for_target(target_addr, &self.config.local_ip);

            let offer_sdp = format!(
                "v=0\r\n\
                 o=- {sess_id} 1 IN IP4 {local_ip}\r\n\
                 s=rust2rtc\r\n\
                 c=IN IP4 {local_ip}\r\n\
                 t=0 0\r\n\
                 m=audio {local_audio_port} RTP/AVP 96 8 0 101\r\n\
                 a=rtpmap:96 L16/16000/1\r\n\
                 a=rtpmap:8 PCMA/8000\r\n\
                 a=rtpmap:0 PCMU/8000\r\n\
                 a=rtpmap:101 telephone-event/8000\r\n\
                 a=ptime:10\r\n\
                 a=sendrecv\r\n\
                 m=video {local_video_port} RTP/AVP 26 97\r\n\
                 a=rtpmap:26 JPEG/90000\r\n\
                 a=rtpmap:97 H264/90000\r\n\
                 a=sendonly\r\n",
                sess_id = sess_id,
                local_ip = leg_local_ip,
                local_audio_port = local_audio_port,
                local_video_port = local_video_port,
            );

            let call_id = format!("call-{}@{}", uuid::Uuid::new_v4(), leg_local_ip);
            let branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
            let seq = self.cseq.fetch_add(1, Ordering::SeqCst);
            let from_uri = format!("sip:{}@{}", self.config.extension, self.config.domain);
            let to_uri = format!("sip:{}@{}", target_user, target_domain);

            let (tx, mut rx) = mpsc::channel(16);
            self.pending_responses.lock().await.insert(call_id.clone(), tx);

            let u_tx = unified_tx.clone();
            tokio::spawn(async move {
                while let Some(msg) = rx.recv().await {
                    if u_tx.send((idx, msg)).await.is_err() {
                        break;
                    }
                }
            });

            let invite = self.build_outbound_invite(
                &to_uri,
                &from_uri,
                &leg_local_ip,
                &self.local_tag,
                local_sip_port,
                &branch,
                &call_id,
                seq,
                &offer_sdp,
                None,
                false,
            );

            info!(
                target = %target_addr,
                to = %to_uri,
                stream = %self.config.stream_name,
                "Calling intercom target via parallel SIP INVITE"
            );

            if let Err(e) = self.socket.send_to(invite.serialize().as_bytes(), target_addr).await {
                warn!(target = %target_addr, "Failed to send INVITE to target: {}", e);
                self.pending_responses.lock().await.remove(&call_id);
                continue;
            }

            self.pending_calls.lock().await.insert(
                call_id.clone(),
                PendingCall {
                    call_id: call_id.clone(),
                    target_addr,
                    to_uri: to_uri.clone(),
                    from_uri: from_uri.clone(),
                    branch: branch.clone(),
                    seq,
                    local_ip: leg_local_ip.clone(),
                    local_sip_port,
                    local_tag: self.local_tag.clone(),
                },
            );

            legs.push(DialLeg {
                target_addr,
                local_ip: leg_local_ip,
                call_id,
                to_uri,
                from_uri,
                branch,
                seq,
            });
        }

        if legs.is_empty() {
            bail!("Failed to dispatch INVITE to any target");
        }

        drop(unified_tx);

        // Wait for answers across all legs (30s overall ring timeout)
        let ring_timeout = tokio::time::sleep(Duration::from_secs(30));
        tokio::pin!(ring_timeout);

        let mut winner: Option<(usize, SipMessage)> = None;

        while winner.is_none() {
            tokio::select! {
                _ = &mut ring_timeout => {
                    warn!(stream = %self.config.stream_name, "Doorbell conference call timed out after 30s (unanswered)");
                    break;
                }
                maybe_item = unified_rx.recv() => {
                    match maybe_item {
                        Some((idx, msg)) => {
                            if let Some(code) = msg.status_code {
                                let leg = &legs[idx];
                                debug!(target = %leg.target_addr, code = code, "Received SIP response on outbound leg");
                                if code == 180 || code == 183 {
                                    info!(target = %leg.target_addr, "Intercom screen is ringing (180/183)...");
                                } else if code == 200
                                    && msg
                                        .get_cseq()
                                        .map(|(_, m)| m.eq_ignore_ascii_case("INVITE"))
                                        .unwrap_or(false)
                                {
                                    info!(target = %leg.target_addr, "Intercom answered! Winning call leg selected.");
                                    winner = Some((idx, msg));
                                    break;
                                } else if code >= 300 {
                                    warn!(target = %leg.target_addr, code = code, "Intercom leg ended without answering");
                                    // Send ACK to terminate the non-2xx client transaction on UAS (RFC 3261 §17.1.1.3)
                                    let mut non2xx_ack = SipMessage::new_request(SipMethod::Ack, &leg.to_uri);
                                    non2xx_ack.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, leg.branch));
                                    non2xx_ack.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, self.local_tag));
                                    let to_hdr = msg.get_header("to").unwrap_or(&leg.to_uri);
                                    non2xx_ack.set_header("To", to_hdr);
                                    non2xx_ack.set_header("Call-ID", &leg.call_id);
                                    non2xx_ack.set_header("CSeq", &format!("{} ACK", leg.seq));
                                    non2xx_ack.set_header("Max-Forwards", "70");
                                    non2xx_ack.set_header("User-Agent", "rust2rtc");
                                    let _ = self.socket.send_to(non2xx_ack.serialize().as_bytes(), leg.target_addr).await;
                                    self.pending_calls.lock().await.remove(leg.call_id.as_str());
                                }
                            }
                        }
                        None => {
                            break;
                        }
                    }
                }
            }
        }

        if let Some((w_idx, resp)) = winner {
            let winning_leg = &legs[w_idx];
            self.pending_calls.lock().await.remove(winning_leg.call_id.as_str());

            // 1. Send ACK to winning target
            let mut ack = SipMessage::new_request(SipMethod::Ack, &winning_leg.to_uri);
            let ack_branch = format!("z9hG4bK-{}", uuid::Uuid::new_v4());
            ack.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", winning_leg.local_ip, local_sip_port, ack_branch));
            ack.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, winning_leg.from_uri, self.local_tag));
            let to_hdr = resp.get_header("to").unwrap_or(&winning_leg.to_uri);
            ack.set_header("To", to_hdr);
            ack.set_header("Call-ID", &winning_leg.call_id);
            ack.set_header("CSeq", &format!("{} ACK", winning_leg.seq));
            ack.set_header("Max-Forwards", "70");
            ack.set_header("User-Agent", "rust2rtc");

            let _ = self.socket.send_to(ack.serialize().as_bytes(), winning_leg.target_addr).await;

            // 2. Parse SDP from winning target
            let media_info = parse_sdp_media(&resp.body);
            let (audio_codec_kind, negotiated_audio_pt) = media_info.preferred_audio_codec();
            let peer_ip = winning_leg.target_addr.ip().to_string();
            let sdp_ip = media_info.connection_ip.clone().unwrap_or_else(|| peer_ip.clone());
            let audio_port = media_info.audio_port.unwrap_or(40000);
            let remote_audio_addr = format!("{}:{}", peer_ip, audio_port).parse::<SocketAddr>().unwrap_or(winning_leg.target_addr);
            let alt_audio_addr = if sdp_ip != peer_ip {
                format!("{}:{}", sdp_ip, audio_port).parse::<SocketAddr>().ok()
            } else {
                None
            };

            let negotiated_video = media_info.preferred_video_codec();
            let (negotiated_video_codec, negotiated_video_pt) = match negotiated_video {
                Some((kind, pt)) => (kind, pt),
                None => (VideoCodecKind::Jpeg, 26),
            };
            let remote_video_addr = media_info.video_port.and_then(|p| {
                let ip = if sdp_ip != "0.0.0.0" && !sdp_ip.is_empty() { &sdp_ip } else { &peer_ip };
                format!("{}:{}", ip, p).parse::<SocketAddr>().ok()
            });
            let alt_video_addr = media_info.video_port.and_then(|p| {
                if sdp_ip != peer_ip && !peer_ip.is_empty() {
                    format!("{}:{}", peer_ip, p).parse::<SocketAddr>().ok()
                } else {
                    None
                }
            });

            // 3. Connect audio/video media session
            let mut session = SipCallSession::start_with_sockets(
                winning_leg.call_id.clone(),
                winning_leg.to_uri.clone(),
                Arc::clone(&self.stream),
                Arc::clone(&self.talk_arbiter),
                self.rtsp_port,
                Arc::clone(&self.ffmpeg),
                &winning_leg.local_ip,
                audio_sock,
                Some(video_sock),
                remote_audio_addr,
                alt_audio_addr,
                audio_codec_kind,
                negotiated_audio_pt,
                remote_video_addr,
                alt_video_addr,
                negotiated_video_codec,
                negotiated_video_pt,
                false,
            ).await?;

            let to_hdr = resp.get_header("to").unwrap_or(&winning_leg.to_uri);
            let (remote_uri, remote_tag) = extract_uri_and_tag(to_hdr);
            let contact_hdr = resp.get_header("contact");
            let request_uri = contact_hdr
                .map(|c| extract_uri_and_tag(c).0)
                .filter(|u| !u.is_empty())
                .unwrap_or_else(|| winning_leg.to_uri.clone());

            let dialog = SipDialog {
                call_id: winning_leg.call_id.clone(),
                peer_addr: winning_leg.target_addr,
                request_uri,
                local_uri: winning_leg.from_uri.clone(),
                remote_uri,
                local_tag: self.local_tag.clone(),
                remote_tag,
            };
            session.set_dialog(dialog);

            self.active_calls.lock().await.insert(winning_leg.call_id.clone(), session);
            self.talk_arbiter.force_claim(&winning_leg.call_id).await;
            info!(target = %winning_leg.target_addr, stream = %self.config.stream_name, "Bidirectional intercom call connected!");

            // Spawn maximum call duration watchdog
            let call_account = Arc::clone(self);
            let call_id_timeout = winning_leg.call_id.clone();
            let max_secs = self
                .config
                .max_call_duration_secs
                .unwrap_or(DEFAULT_MAX_CALL_DURATION_SECS);
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(max_secs)).await;
                let removed = {
                    let mut active = call_account.active_calls.lock().await;
                    active.remove(&call_id_timeout)
                };
                if let Some(mut session) = removed {
                    warn!(
                        call_id = %call_id_timeout,
                        stream = %call_account.config.stream_name,
                        max_secs = max_secs,
                        "Outbound SIP call reached maximum duration limit; terminating with BYE"
                    );
                    if let Some(ref dialog) = session.dialog {
                        let _ = call_account.send_bye(dialog).await;
                    }
                    session.stop().await;
                }
            });

            // 4. Cancel all other ringing legs
            for (k, other_leg) in legs.iter().enumerate() {
                if k != w_idx {
                    let mut cancel = SipMessage::new_request(SipMethod::Cancel, &other_leg.to_uri);
                    cancel.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", other_leg.local_ip, local_sip_port, other_leg.branch));
                    cancel.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, other_leg.from_uri, self.local_tag));
                    cancel.set_header("To", &format!("<{}>", other_leg.to_uri));
                    cancel.set_header("Call-ID", &other_leg.call_id);
                    cancel.set_header("CSeq", &format!("{} CANCEL", other_leg.seq));
                    cancel.set_header("Max-Forwards", "70");
                    cancel.set_header("User-Agent", "rust2rtc");
                    let _ = self.socket.send_to(cancel.serialize().as_bytes(), other_leg.target_addr).await;
                }
            }

            // Clean up non-winning pending responses
            let mut pending = self.pending_responses.lock().await;
            for (k, other_leg) in legs.iter().enumerate() {
                if k != w_idx {
                    pending.remove(&other_leg.call_id);
                }
            }
        } else {
            // Cancel any remaining legs
            for leg in &legs {
                let mut cancel = SipMessage::new_request(SipMethod::Cancel, &leg.to_uri);
                cancel.set_header("Via", &format!("SIP/2.0/UDP {}:{};branch={}", leg.local_ip, local_sip_port, leg.branch));
                cancel.set_header("From", &format!(r#""{}" <{}>;tag={}"#, self.config.display_name, leg.from_uri, self.local_tag));
                cancel.set_header("To", &format!("<{}>", leg.to_uri));
                cancel.set_header("Call-ID", &leg.call_id);
                cancel.set_header("CSeq", &format!("{} CANCEL", leg.seq));
                cancel.set_header("Max-Forwards", "70");
                cancel.set_header("User-Agent", "rust2rtc");
                let _ = self.socket.send_to(cancel.serialize().as_bytes(), leg.target_addr).await;
            }
            let mut pending = self.pending_responses.lock().await;
            for leg in &legs {
                pending.remove(&leg.call_id);
            }
        }

        Ok(())
    }

    fn create_reply(&self, req: &SipMessage, code: u16, reason: &str) -> SipMessage {
        self.create_reply_with_tag(req, code, reason, &self.local_tag)
    }

    fn create_reply_with_tag(&self, req: &SipMessage, code: u16, reason: &str, local_tag: &str) -> SipMessage {
        let mut resp = SipMessage::new_response(code, reason);
        if let Some(via) = req.get_header("via") {
            resp.set_header("Via", via);
        }
        if let Some(from) = req.get_header("from") {
            resp.set_header("From", from);
        }
        if let Some(to) = req.get_header("to") {
            if to.contains("tag=") {
                resp.set_header("To", to);
            } else {
                resp.set_header("To", &format!("{};tag={}", to, local_tag));
            }
        }
        if let Some(call_id) = req.get_header("call-id") {
            resp.set_header("Call-ID", call_id);
        }
        if let Some(cseq) = req.get_header("cseq") {
            resp.set_header("CSeq", cseq);
        }
        resp.set_header("User-Agent", "rust2rtc");
        resp
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_uri_and_tag() {
        let (uri, tag) = extract_uri_and_tag(r#""Living Room 1" <sip:105@198.51.100.4>;tag=719bf1add5545bcc"#);
        assert_eq!(uri, "sip:105@198.51.100.4");
        assert_eq!(tag, Some("719bf1add5545bcc".to_string()));

        let (uri, tag) = extract_uri_and_tag("<sip:camera_doorbell@198.51.100.4:35720>");
        assert_eq!(uri, "sip:camera_doorbell@198.51.100.4:35720");
        assert_eq!(tag, None);

        let (uri, tag) = extract_uri_and_tag("sip:101@198.51.100.4;transport=udp");
        assert_eq!(uri, "sip:101@198.51.100.4");
        assert_eq!(tag, None);

        let (uri, tag) = extract_uri_and_tag("<sip:101@198.51.100.4>;tag=localtag123;transport=udp");
        assert_eq!(uri, "sip:101@198.51.100.4");
        assert_eq!(tag, Some("localtag123".to_string()));
    }

    #[test]
    fn test_sip_dialog_construction() {
        let dialog = SipDialog {
            call_id: "call-1234@198.51.100.4".to_string(),
            peer_addr: "198.51.100.4:5060".parse().unwrap(),
            request_uri: "sip:105@198.51.100.4:5060".to_string(),
            local_uri: "sip:101@198.51.100.4".to_string(),
            remote_uri: "sip:105@198.51.100.4".to_string(),
            local_tag: "localtag".to_string(),
            remote_tag: Some("remotetag".to_string()),
        };

        let mut bye = SipMessage::new_request(SipMethod::Bye, &dialog.request_uri);
        bye.set_header("Via", "SIP/2.0/UDP 198.51.100.4:5060;branch=z9hG4bK-test;rport");
        bye.set_header("From", &format!(r#""Front Doorbell" <{}>;tag={}"#, dialog.local_uri, dialog.local_tag));
        bye.set_header("To", &format!("<{}>;tag={}", dialog.remote_uri, dialog.remote_tag.as_ref().unwrap()));
        bye.set_header("Call-ID", &dialog.call_id);
        bye.set_header("CSeq", "2 BYE");
        bye.set_header("Max-Forwards", "70");
        bye.set_header("User-Agent", "rust2rtc");

        let serialized = bye.serialize();
        assert!(serialized.starts_with("BYE sip:105@198.51.100.4:5060 SIP/2.0\r\n"));
        assert!(serialized.contains("Call-ID: call-1234@198.51.100.4\r\n"));
        assert!(serialized.contains("CSeq: 2 BYE\r\n"));
        assert!(serialized.contains("To: <sip:105@198.51.100.4>;tag=remotetag\r\n"));
        assert!(serialized.contains("From: \"Front Doorbell\" <sip:101@198.51.100.4>;tag=localtag\r\n"));
    }

    fn make_test_invite(call_id: &str, cseq: u32, from: &str, audio_port: u16, video_port: u16, audio_dir: &str) -> SipMessage {
        let mut msg = SipMessage::new_request(SipMethod::Invite, "sip:101@127.0.0.1");
        msg.set_header("Via", &format!("SIP/2.0/UDP 127.0.0.1:5060;branch=z9hG4bK-{}-{}", call_id, cseq));
        msg.set_header("From", from);
        msg.set_header("To", "<sip:101@127.0.0.1>");
        msg.set_header("Call-ID", call_id);
        msg.set_header("CSeq", &format!("{} INVITE", cseq));
        msg.set_header("Content-Type", "application/sdp");
        msg.body = format!(
            "v=0\r\n\
             o=- 1 1 IN IP4 127.0.0.1\r\n\
             s=ESPHome\r\n\
             c=IN IP4 127.0.0.1\r\n\
             t=0 0\r\n\
             m=audio {audio_port} RTP/AVP 8\r\n\
             a=rtpmap:8 PCMA/8000\r\n\
             a={audio_dir}\r\n\
             m=video {video_port} RTP/AVP 26\r\n\
             a=rtpmap:26 JPEG/90000\r\n\
             a=sendrecv\r\n"
        );
        msg
    }

    #[tokio::test]
    async fn test_multi_call_concurrent_invites_reinvite_takeover_and_bye() {
        let stream = Arc::new(Stream::new(
            "doorbell".to_string(),
            vec!["rtsp://127.0.0.1:8554/doorbell".to_string()],
        ));
        let ffmpeg = Arc::new(FfmpegManager::new("ffmpeg".into(), "".into(), None, HashMap::new()));
        let used_ext = Arc::new(Mutex::new(HashSet::new()));
        let cfg = SipAccountConfig {
            stream_name: "doorbell".to_string(),
            server: "127.0.0.1:5060".to_string(),
            domain: "127.0.0.1".to_string(),
            extension: "101".to_string(),
            auth_user: "camera_doorbell".to_string(),
            password: "pw".to_string(),
            display_name: "Front Doorbell".to_string(),
            ring_group: None,
            auto_answer: true,
            local_ip: "127.0.0.1".to_string(),
            ha_client: None,
            max_call_duration_secs: None,
        };
        let account = Arc::new(SipCameraAccount::new(cfg, stream, 8554, ffmpeg, used_ext).await.unwrap());

        let peer1_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer2_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let peer1_addr = peer1_sock.local_addr().unwrap();
        let peer2_addr = peer2_sock.local_addr().unwrap();

        // Both panels dial extension 101 concurrently with a=recvonly (muted preview)
        let inv1 = make_test_invite(
            "call-panel-1",
            1,
            "\"Kitchen Panel\" <sip:kitchen-panel@127.0.0.1>;tag=p1",
            41000,
            41002,
            "recvonly",
        );
        let inv2 = make_test_invite(
            "call-panel-2",
            1,
            "\"Living Room Panel\" <sip:living-panel@127.0.0.1>;tag=p2",
            42000,
            42002,
            "recvonly",
        );

        account.handle_invite(inv1, peer1_addr).await.unwrap();
        account.handle_invite(inv2, peer2_addr).await.unwrap();

        // Drain UDP replies on both peer sockets and verify 200 OK (no 486 Busy Here)
        let mut buf = [0u8; 4096];
        let mut saw_ok_1 = false;
        while let Ok(Ok((n, _))) = tokio::time::timeout(Duration::from_millis(50), peer1_sock.recv_from(&mut buf)).await {
            if String::from_utf8_lossy(&buf[..n]).starts_with("SIP/2.0 200 OK") {
                saw_ok_1 = true;
            }
        }
        let mut saw_ok_2 = false;
        while let Ok(Ok((n, _))) = tokio::time::timeout(Duration::from_millis(50), peer2_sock.recv_from(&mut buf)).await {
            if String::from_utf8_lossy(&buf[..n]).starts_with("SIP/2.0 200 OK") {
                saw_ok_2 = true;
            }
        }
        assert!(saw_ok_1, "Panel 1 should receive 200 OK");
        assert!(saw_ok_2, "Panel 2 should also receive 200 OK (no 486 Busy Here)");

        let status = account.status().await;
        assert_eq!(status.active_calls, 2);
        assert_eq!(status.talk_owner, None);

        // Panel 2 unmutes via in-dialog re-INVITE a=sendrecv -> claims talk while Panel 1 stays connected
        let reinv2 = make_test_invite(
            "call-panel-2",
            2,
            "\"Living Room Panel\" <sip:living-panel@127.0.0.1>;tag=p2",
            42000,
            42002,
            "sendrecv",
        );
        account.handle_invite(reinv2, peer2_addr).await.unwrap();
        let status = account.status().await;
        assert_eq!(status.active_calls, 2);
        assert_eq!(status.talk_owner.as_deref(), Some("call-panel-2"));

        // Explicit takeover to Panel 1 by From substring -> transfers ownership, still keeps both calls alive
        let winner = account.takeover("Kitchen Panel").await.unwrap();
        assert_eq!(winner, "call-panel-1");
        let status = account.status().await;
        assert_eq!(status.active_calls, 2);
        assert_eq!(status.talk_owner.as_deref(), Some("call-panel-1"));

        // Panel 1 hangs up -> talk_owner releases while Panel 2 remains active
        let mut bye1 = SipMessage::new_request(SipMethod::Bye, "sip:camera_doorbell@127.0.0.1");
        bye1.set_header("Call-ID", "call-panel-1");
        bye1.set_header("CSeq", "2 BYE");
        account.handle_bye(bye1, peer1_addr).await.unwrap();
        let status = account.status().await;
        assert_eq!(status.active_calls, 1);
        assert_eq!(status.talk_owner, None);

        // Hang up remaining calls cleanly
        account.hangup(None).await.unwrap();
        let status = account.status().await;
        assert_eq!(status.active_calls, 0);
        assert_eq!(status.talk_owner, None);
    }

    #[tokio::test]
    async fn test_outbound_conference_all_panels_answer_auth_and_preview_timeout() {
        let stream = Arc::new(Stream::new(
            "doorbell".to_string(),
            vec!["rtsp://127.0.0.1:8554/doorbell".to_string()],
        ));
        let ffmpeg = Arc::new(FfmpegManager::new("ffmpeg".into(), "".into(), None, HashMap::new()));
        let used_ext = Arc::new(Mutex::new(HashSet::new()));

        let panel1_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let panel2_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let panel1_addr = panel1_sock.local_addr().unwrap();
        let panel2_addr = panel2_sock.local_addr().unwrap();

        let cfg = SipAccountConfig {
            stream_name: "doorbell".to_string(),
            server: panel1_addr.to_string(),
            domain: "127.0.0.1".to_string(),
            extension: "101".to_string(),
            auth_user: "camera_doorbell".to_string(),
            password: "pw".to_string(),
            display_name: "Front Doorbell".to_string(),
            ring_group: None,
            auto_answer: true,
            local_ip: "127.0.0.1".to_string(),
            ha_client: None,
            max_call_duration_secs: None,
        };
        let account = Arc::new(SipCameraAccount::new(cfg, stream, 8554, ffmpeg, used_ext).await.unwrap());

        // Start account UDP listener so responses from simulated panels are dispatched
        let acc_runner = Arc::clone(&account);
        let run_handle = tokio::spawn(async move {
            let _ = acc_runner.run().await;
        });

        // Helper responder simulating an ESPHome panel answering the conference INVITE
        // (with optional 401 Digest challenge first)
        async fn mock_panel(sock: UdpSocket, require_auth: bool, media_port: u16, tag: &'static str) -> (bool, bool, bool, bool) {
            let mut buf = [0u8; 4096];
            let mut challenged = false;
            let mut saw_call_info = false;
            let mut saw_expected_sdp = false;
            let mut saw_ack = false;
            let mut saw_bye = false;
            let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
            while tokio::time::Instant::now() < deadline {
                let rem = deadline - tokio::time::Instant::now();
                let Ok(Ok((n, peer))) = tokio::time::timeout(rem, sock.recv_from(&mut buf)).await else {
                    break;
                };
                let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
                let Ok(msg) = SipMessage::parse(&raw) else { continue };
                match msg.method {
                    Some(SipMethod::Invite) => {
                        if msg.get_header("call-info").is_some_and(|v| v.contains("answer-after=0")) {
                            saw_call_info = true;
                        }
                        if msg.body.contains("a=rtpmap:96 L16/16000/1")
                            && msg.body.contains("a=ptime:10")
                            && msg.body.contains("m=video ")
                            && msg.body.contains("RTP/AVP 26")
                            && !msg.body.contains("a=rtpmap:97 H264")
                        {
                            saw_expected_sdp = true;
                        }
                        if require_auth && !challenged && msg.get_header("authorization").is_none() {
                            challenged = true;
                            let mut unauth = SipMessage::new_response(401, "Unauthorized");
                            unauth.set_header("Via", msg.get_header("via").unwrap_or(""));
                            unauth.set_header("From", msg.get_header("from").unwrap_or(""));
                            unauth.set_header("To", &format!("{};tag={}", msg.get_header("to").unwrap_or(""), tag));
                            unauth.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                            unauth.set_header("CSeq", msg.get_header("cseq").unwrap_or(""));
                            unauth.set_header("WWW-Authenticate", r#"Digest realm="127.0.0.1", nonce="testnonce", qop="auth""#);
                            let _ = sock.send_to(unauth.serialize().as_bytes(), peer).await;
                            continue;
                        }
                        let answer_sdp = format!(
                            "v=0\r\no=- 1 1 IN IP4 127.0.0.1\r\ns=Panel\r\nc=IN IP4 127.0.0.1\r\nt=0 0\r\n\
                             m=audio {media_port} RTP/AVP 96\r\na=rtpmap:96 L16/16000/1\r\na=ptime:10\r\na=recvonly\r\n\
                             m=video {} RTP/AVP 26\r\na=rtpmap:26 JPEG/90000\r\na=recvonly\r\n",
                            media_port + 2
                        );
                        let mut ok = SipMessage::new_response(200, "OK");
                        ok.set_header("Via", msg.get_header("via").unwrap_or(""));
                        ok.set_header("From", msg.get_header("from").unwrap_or(""));
                        ok.set_header("To", &format!("{};tag={}", msg.get_header("to").unwrap_or(""), tag));
                        ok.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                        ok.set_header("CSeq", msg.get_header("cseq").unwrap_or(""));
                        ok.set_header("Content-Type", "application/sdp");
                        ok.set_header("Content-Length", &answer_sdp.len().to_string());
                        ok.body = answer_sdp;
                        let _ = sock.send_to(ok.serialize().as_bytes(), peer).await;
                    }
                    Some(SipMethod::Ack) => {
                        if saw_call_info {
                            saw_ack = true;
                        }
                    }
                    Some(SipMethod::Bye) => {
                        saw_bye = true;
                        let mut ok = SipMessage::new_response(200, "OK");
                        ok.set_header("Via", msg.get_header("via").unwrap_or(""));
                        ok.set_header("From", msg.get_header("from").unwrap_or(""));
                        ok.set_header("To", msg.get_header("to").unwrap_or(""));
                        ok.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                        ok.set_header("CSeq", msg.get_header("cseq").unwrap_or(""));
                        let _ = sock.send_to(ok.serialize().as_bytes(), peer).await;
                        break;
                    }
                    _ => {}
                }
            }
            (saw_call_info, saw_expected_sdp, saw_ack, saw_bye)
        }

        let p1_task = tokio::spawn(mock_panel(panel1_sock, true, 43100, "tag-p1"));
        let p2_task = tokio::spawn(mock_panel(panel2_sock, false, 43200, "tag-p2"));

        let targets = vec![
            format!("waveshare@{}", panel1_addr),
            format!("guition@{}", panel2_addr),
        ];
        // Short 1s preview timeout so the test verifies auto-BYE on un-unmuted panels quickly
        account.originate_conference_call(&targets, 1).await.unwrap();

        let status_mid = account.status().await;
        assert_eq!(status_mid.active_calls, 2, "Both panels must remain active concurrently");
        assert_eq!(status_mid.talk_owner, None, "Preview conference starts with talk_owner = None");

        // Wait for 1s preview timeout to tear down both un-unmuted panels with BYE
        tokio::time::sleep(Duration::from_millis(1300)).await;
        let status_after = account.status().await;
        assert_eq!(status_after.active_calls, 0);

        let (r1, r2) = tokio::join!(p1_task, p2_task);
        let (ci1, sdp1, ack1, bye1) = r1.unwrap();
        let (ci2, sdp2, ack2, bye2) = r2.unwrap();
        assert!(ci1 && sdp1 && ack1 && bye1, "Panel 1 should get Call-Info auto-answer, L16/ptime:10/MJPEG SDP, pass 401 auth ACK, and receive preview BYE");
        assert!(ci2 && sdp2 && ack2 && bye2, "Panel 2 should get Call-Info auto-answer, L16/ptime:10/MJPEG SDP, ACK, and receive preview BYE");

        run_handle.abort();
    }

    #[tokio::test]
    async fn test_hangup_during_ringing_cancels_and_acks_final_response() {
        let stream = Arc::new(Stream::new(
            "kitchen".to_string(),
            vec!["rtsp://127.0.0.1:8554/kitchen".to_string()],
        ));
        let ffmpeg = Arc::new(FfmpegManager::new("ffmpeg".into(), "".into(), None, HashMap::new()));
        let used_ext = Arc::new(Mutex::new(HashSet::new()));

        let panel_sock = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let panel_addr = panel_sock.local_addr().unwrap();

        let cfg = SipAccountConfig {
            stream_name: "kitchen".to_string(),
            server: panel_addr.to_string(),
            domain: "127.0.0.1".to_string(),
            extension: "105".to_string(),
            auth_user: "camera_kitchen".to_string(),
            password: "pw".to_string(),
            display_name: "Camera kitchen".to_string(),
            ring_group: None,
            auto_answer: false,
            local_ip: "127.0.0.1".to_string(),
            ha_client: None,
            max_call_duration_secs: None,
        };
        let account =
            Arc::new(SipCameraAccount::new(cfg, stream, 8554, ffmpeg, used_ext).await.unwrap());

        // Start the account UDP listener so responses are dispatched.
        let acc_runner = Arc::clone(&account);
        let run_handle = tokio::spawn(async move {
            let _ = acc_runner.run().await;
        });

        // Mock panel: 180 Ringing to INVITE, then on CANCEL reply 200 OK and a
        // 486 Busy Here final response to the INVITE (which must be ACKed so the
        // UAS is not wedged in "terminating").
        let panel_task = tokio::spawn(async move {
            let mut buf = [0u8; 4096];
            let mut saw_cancel = false;
            let mut saw_ack = false;
            let mut sent_final = false;
            let mut to_with_tag = String::new();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
            while tokio::time::Instant::now() < deadline {
                let rem = deadline - tokio::time::Instant::now();
                let Ok(Ok((n, peer))) =
                    tokio::time::timeout(rem, panel_sock.recv_from(&mut buf)).await
                else {
                    break;
                };
                let raw = String::from_utf8_lossy(&buf[..n]).into_owned();
                let Ok(msg) = SipMessage::parse(&raw) else { continue };
                match msg.method {
                    Some(SipMethod::Invite) => {
                        to_with_tag =
                            format!("{};tag=panel-tag", msg.get_header("to").unwrap_or(""));
                        let mut ring = SipMessage::new_response(180, "Ringing");
                        ring.set_header("Via", msg.get_header("via").unwrap_or(""));
                        ring.set_header("From", msg.get_header("from").unwrap_or(""));
                        ring.set_header("To", &to_with_tag);
                        ring.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                        ring.set_header("CSeq", msg.get_header("cseq").unwrap_or(""));
                        let _ = panel_sock.send_to(ring.serialize().as_bytes(), peer).await;
                    }
                    Some(SipMethod::Cancel) => {
                        saw_cancel = true;
                        let mut ok = SipMessage::new_response(200, "OK");
                        ok.set_header("Via", msg.get_header("via").unwrap_or(""));
                        ok.set_header("From", msg.get_header("from").unwrap_or(""));
                        ok.set_header("To", msg.get_header("to").unwrap_or(""));
                        ok.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                        ok.set_header("CSeq", msg.get_header("cseq").unwrap_or(""));
                        let _ = panel_sock.send_to(ok.serialize().as_bytes(), peer).await;

                        if !sent_final {
                            sent_final = true;
                            let seq = msg
                                .get_header("cseq")
                                .unwrap_or("1")
                                .split_whitespace()
                                .next()
                                .unwrap_or("1");
                            let mut busy = SipMessage::new_response(486, "Busy Here");
                            busy.set_header("Via", msg.get_header("via").unwrap_or(""));
                            busy.set_header("From", msg.get_header("from").unwrap_or(""));
                            busy.set_header("To", &to_with_tag);
                            busy.set_header("Call-ID", msg.get_header("call-id").unwrap_or(""));
                            busy.set_header("CSeq", &format!("{} INVITE", seq));
                            let _ = panel_sock.send_to(busy.serialize().as_bytes(), peer).await;
                        }
                    }
                    Some(SipMethod::Ack) => {
                        saw_ack = true;
                    }
                    _ => {}
                }
                if saw_cancel && saw_ack {
                    break;
                }
            }
            (saw_cancel, saw_ack)
        });

        // Place the outbound call (rings the panel).
        let acct = Arc::clone(&account);
        let call_handle = tokio::spawn(async move {
            let _ = acct
                .trigger_outbound_call(&format!("sip:105@{}", panel_addr))
                .await;
        });

        // Let the INVITE reach the panel and the 180 come back.
        tokio::time::sleep(Duration::from_millis(300)).await;

        // Hang up while the panel is still ringing.
        account.hangup(None).await.unwrap();

        let (saw_cancel, saw_ack) = panel_task.await.unwrap();
        assert!(
            saw_cancel,
            "Panel should receive CANCEL when hung up during ringing"
        );
        assert!(
            saw_ack,
            "rust2rtc should ACK the late 486 final response so the UAS is not wedged"
        );

        call_handle.abort();
        run_handle.abort();
    }
}
