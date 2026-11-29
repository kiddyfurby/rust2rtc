//! Standalone Baichuan probe.
//!
//! Connects to a Reolink camera over the proprietary protocol, logs in,
//! requests a `Preview` stream and prints media statistics. Useful for
//! validating credentials / the wire protocol without running the whole
//! rust2rtc server.
//!
//! Usage:
//!   cargo run --example baichuan_probe -- 'baichuan://user:pass@host:9000#sub'
//!
//! Set `BAICHUAN_PROBE_SECS` to change how long it listens (default 20).

// Reuse the real protocol/media implementations without pulling in the server
// modules (Stream, Track, rustrtc, mimalloc).
#[path = "baichuan.rs"]
mod baichuan;

use anyhow::{bail, Context, Result};
use baichuan::media::{MediaDecoder, MediaEvent};
use baichuan::proto::{Connection, CLASS_MODERN, MSG_ID_VIDEO};
use std::time::{Duration, Instant};
use url::Url;

fn preview_xml(channel: u8, handle: u32, stream_type: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n\
         <body>\n\
         <Preview version=\"1.1\">\n\
         <channelId>{}</channelId>\n\
         <handle>{}</handle>\n\
         <streamType>{}</streamType>\n\
         </Preview>\n\
         </body>\n",
        channel, handle, stream_type
    )
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info".into()),
        )
        .init();

    let source = std::env::args()
        .nth(1)
        .context("usage: baichuan_probe baichuan://user:pass@host[:port][#main|#sub|#extern]")?;
    let url = Url::parse(&source).context("invalid URL")?;
    let host = url.host_str().context("missing host")?.to_string();
    let port = url.port().unwrap_or(9000);
    let username = url.username().to_string();
    let password = url.password().unwrap_or("").to_string();

    let selector = url
        .fragment()
        .filter(|f| !f.is_empty())
        .or_else(|| {
            let p = url.path().trim_matches('/');
            if p.is_empty() { None } else { Some(p) }
        })
        .unwrap_or("main")
        .to_ascii_lowercase();
    let (handle, stream_type, header_stream_type) = match selector.as_str() {
        "sub" | "substream" => (256u32, "subStream", 1u8),
        "extern" | "externstream" | "ext" => (1024, "externStream", 0),
        _ => (0, "mainStream", 0),
    };

    println!("connecting to {}:{} as {} ({})", host, port, username, stream_type);

    let mut conn = Connection::connect(&host, port).await?;
    conn.login(&username, &password).await?;
    println!("login OK (encryption {:?})", conn.encryption());

    let xml = preview_xml(0, handle, stream_type);
    conn.send(
        MSG_ID_VIDEO,
        CLASS_MODERN,
        0,
        header_stream_type,
        0,
        &[],
        xml.as_bytes(),
        true,
    )
    .await?;
    println!("preview requested");

    let secs: u64 = std::env::var("BAICHUAN_PROBE_SECS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(20);
    let deadline = Instant::now() + Duration::from_secs(secs);

    let mut decoder = MediaDecoder::new();
    let mut frames = 0u64;
    let mut keyframes = 0u64;
    let mut bytes = 0u64;
    let mut audio = 0u64;
    let mut first_keyframe: Option<(usize, String, u32)> = None;
    let mut last_report = Instant::now();

    while Instant::now() < deadline {
        let msg = match tokio::time::timeout(Duration::from_secs(2), conn.read_message()).await {
            Ok(Ok(msg)) => msg,
            Ok(Err(e)) => bail!("read error: {e:#}"),
            Err(_) => {
                println!("(no message for 2s)");
                continue;
            }
        };

        if msg.msg_id != MSG_ID_VIDEO {
            println!(
                "msg_id {} class 0x{:04x} code {} body {} bytes",
                msg.msg_id,
                msg.class,
                msg.response_code,
                msg.payload.len()
            );
            continue;
        }

        for event in decoder.push(&msg.payload) {
            match event {
                MediaEvent::StreamHeader { width, height } => {
                    println!("stream header: {}x{}", width, height);
                }
                MediaEvent::Video {
                    keyframe,
                    codec,
                    timestamp_us,
                    data,
                } => {
                    frames += 1;
                    bytes += data.len() as u64;
                    if keyframe {
                        keyframes += 1;
                        if first_keyframe.is_none() {
                            let nals = data.windows(3).filter(|w| *w == [0, 0, 1]).count();
                            first_keyframe =
                                Some((data.len(), format!("{:?}", codec), timestamp_us));
                            println!(
                                "first keyframe: {} bytes, codec {:?}, ~{} start codes, first bytes {:02x?}",
                                data.len(),
                                codec,
                                nals,
                                &data[..data.len().min(16)]
                            );
                        }
                    }
                }
                MediaEvent::Audio { codec, data } => {
                    audio += 1;
                    if audio == 1 {
                        println!(
                            "first audio frame: {} bytes, codec {}",
                            data.len(),
                            String::from_utf8_lossy(&codec)
                        );
                    }
                }
            }
        }

        if last_report.elapsed() >= Duration::from_secs(2) {
            last_report = Instant::now();
            println!(
                "stats: {} frames ({} key), {} audio, {:.1} KB, dup {}",
                frames,
                keyframes,
                audio,
                bytes as f64 / 1024.0,
                decoder.duplicate_frames()
            );
        }
    }

    println!(
        "done: {} frames ({} key), {} audio, {:.1} KB, duplicates {}, skipped {}",
        frames,
        keyframes,
        audio,
        bytes as f64 / 1024.0,
        decoder.duplicate_frames(),
        decoder.skipped_bytes()
    );

    if frames == 0 {
        bail!("no video frames received");
    }
    Ok(())
}
