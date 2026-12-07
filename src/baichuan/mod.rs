//! Native Reolink Baichuan (`baichuan://`) source.
//!
//! Connects to the camera's proprietary TCP protocol on port 9000, performs the
//! login handshake, requests a `Preview` stream and converts the BcMedia frames
//! into RTP packets for a rust2rtc [`Track`]. This bypasses RTSP/ONVIF entirely
//! so it can be benchmarked against the existing camera path.

mod media;
mod proto;
mod rtp;

use crate::config::DoorbellConfig;
use crate::core::{Codec, MediaKind, Track};
use crate::doorbell::DoorbellCoordinator;
use crate::streams::Stream;
use anyhow::{bail, Context, Result};
use media::{MediaDecoder, MediaEvent};
use proto::{Connection, CLASS_MODERN, MSG_ID_ALARM, MSG_ID_PING, MSG_ID_SUBSCRIBE, MSG_ID_VIDEO};
use rtp::{detect_codec, parse_adts, AacPacketizer, VideoCodec, VideoPacketizer};
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;
use tracing::{debug, info, warn};
use url::Url;

const DEFAULT_PORT: u16 = 9000;

/// Camera stream selection (`baichuan://...#sub`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamSelector {
    Main,
    Sub,
    Extern,
}

impl StreamSelector {
    /// Value written to the Baichuan header `stream_type` byte.
    fn header_byte(self) -> u8 {
        match self {
            Self::Main | Self::Extern => 0,
            Self::Sub => 1,
        }
    }

    fn handle(self) -> u32 {
        match self {
            Self::Main => 0,
            Self::Sub => 256,
            Self::Extern => 1024,
        }
    }

    fn xml_name(self) -> &'static str {
        match self {
            Self::Main => "mainStream",
            Self::Sub => "subStream",
            Self::Extern => "externStream",
        }
    }
}

/// Parsed `baichuan://user:pass@host[:port][/stream][?channel=N][#stream]` URL.
#[derive(Debug, Clone)]
pub struct BaichuanSource {
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub channel: u8,
    pub stream: StreamSelector,
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn parse_selector(value: &str) -> Option<StreamSelector> {
    match value.to_ascii_lowercase().as_str() {
        "" | "main" | "mainstream" => Some(StreamSelector::Main),
        "sub" | "substream" => Some(StreamSelector::Sub),
        "extern" | "externstream" | "ext" => Some(StreamSelector::Extern),
        _ => None,
    }
}

impl BaichuanSource {
    pub fn parse(source: &str) -> Result<Self> {
        let url = Url::parse(source).with_context(|| format!("Invalid Baichuan URL: {}", source))?;
        if url.scheme() != "baichuan" {
            bail!("Not a baichuan:// URL: {}", source);
        }
        let host = url
            .host_str()
            .context("Baichuan URL is missing a host")?
            .to_string();
        let port = url.port().unwrap_or(DEFAULT_PORT);
        let username = percent_decode(url.username());
        let password = percent_decode(url.password().unwrap_or(""));

        let channel = url
            .query_pairs()
            .find(|(k, _)| k == "channel")
            .and_then(|(_, v)| v.parse::<u8>().ok())
            .unwrap_or(0);

        let stream = url
            .fragment()
            .filter(|f| !f.is_empty())
            .or_else(|| {
                let path = url.path().trim_matches('/');
                if path.is_empty() { None } else { Some(path) }
            })
            .and_then(parse_selector)
            .unwrap_or(StreamSelector::Main);

        Ok(Self {
            host,
            port,
            username,
            password,
            channel,
            stream,
        })
    }
}

fn preview_xml(channel: u8, stream: StreamSelector) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\" ?>\n\
         <body>\n\
         <Preview version=\"1.1\">\n\
         <channelId>{}</channelId>\n\
         <handle>{}</handle>\n\
         <streamType>{}</streamType>\n\
         </Preview>\n\
         </body>\n",
        channel,
        stream.handle(),
        stream.xml_name()
    )
}

/// Idle stop granularity mirrors the RTSP producer: 25 s ticks, ~50 s by default.
fn idle_stop_ticks(keep_warm_secs: u64) -> u64 {
    if keep_warm_secs > 0 {
        keep_warm_secs.div_ceil(25).max(1)
    } else {
        2
    }
}

pub struct BaichuanClient;

impl BaichuanClient {
    /// Run the in-process Baichuan producer, reconnecting until cancelled.
    pub async fn run(source: String, stream: Arc<Stream>, mut cancel_rx: oneshot::Receiver<()>) {
        let stream_name = stream.name.clone();
        let parsed = match BaichuanSource::parse(&source) {
            Ok(p) => p,
            Err(e) => {
                warn!(stream = %stream_name, source = %source, "Invalid Baichuan source: {:#}", e);
                return;
            }
        };

        info!(
            stream = %stream_name,
            host = %parsed.host,
            port = parsed.port,
            stream_type = ?parsed.stream,
            "Starting native in-process Baichuan producer"
        );

        loop {
            if cancel_rx.try_recv().is_ok() {
                info!(stream = %stream_name, "Baichuan producer cancelled");
                break;
            }

            match Self::connect_and_stream(&parsed, &stream, &mut cancel_rx).await {
                Ok(true) => {
                    info!(stream = %stream_name, "Baichuan producer shut down");
                    break;
                }
                Ok(false) => {
                    warn!(stream = %stream_name, "Baichuan connection closed. Reconnecting in 2s...");
                }
                Err(e) => {
                    warn!(stream = %stream_name, "Baichuan error: {:#}. Reconnecting in 2s...", e);
                }
            }

            tokio::select! {
                _ = &mut cancel_rx => {
                    info!(stream = %stream_name, "Baichuan producer cancelled during reconnect backoff");
                    break;
                }
                _ = tokio::time::sleep(Duration::from_secs(2)) => {}
            }
        }
    }

    /// Connect, login, request preview and pump media.
    /// Returns `Ok(true)` when the producer should stop for good.
    async fn connect_and_stream(
        src: &BaichuanSource,
        stream: &Arc<Stream>,
        cancel_rx: &mut oneshot::Receiver<()>,
    ) -> Result<bool> {
        let mut conn = Connection::connect(&src.host, src.port).await?;
        conn.login(&src.username, &src.password).await?;
        info!(stream = %stream.name, "Baichuan login successful");

        let xml = preview_xml(src.channel, src.stream);
        conn.send(
            MSG_ID_VIDEO,
            CLASS_MODERN,
            src.channel,
            src.stream.header_byte(),
            0,
            &[],
            xml.as_bytes(),
            true,
        )
        .await?;
        debug!(stream = %stream.name, "Baichuan Preview requested");

        let mut decoder = MediaDecoder::new();
        let mut packetizer: Option<VideoPacketizer> = None;
        let mut track: Option<Arc<Track>> = None;
        let mut tracks: Vec<Arc<Track>> = Vec::new();

        // Audio (BcMedia "05wb" = ADTS AAC): raw AU re-packetized as RFC 3640.
        let mut aac_packetizer: Option<AacPacketizer> = None;
        let mut audio_track: Option<Arc<Track>> = None;
        let mut audio_codec_sample_rate = 0u32;
        let mut audio_codec_channels = 0u8;
        let mut warned_adpcm = false;

        /// Replace/add `t` in `tracks` and republish the list on the stream.
        async fn publish_tracks(stream: &Arc<Stream>, tracks: &mut Vec<Arc<Track>>, t: Arc<Track>) {
            tracks.push(t);
            stream.set_tracks(tracks.clone()).await;
        }

        let idle_stop_ticks = idle_stop_ticks(stream.keep_warm_secs);
        let mut idle_keepalives = 0u64;
        let mut last_tick = tokio::time::Instant::now();
        let tick_interval = Duration::from_secs(25);

        let mut last_video_at = tokio::time::Instant::now();
        let mut got_video = false;

        loop {
            if cancel_rx.try_recv().is_ok() {
                info!(stream = %stream.name, "Stopping Baichuan stream (cancellation received)");
                return Ok(true);
            }

            // Poll with a short timeout so cancellation and keepalive stay
            // responsive. `read_message` is cancel-safe: partial bytes stay in
            // the connection's buffer.
            let message = match tokio::time::timeout(
                Duration::from_millis(500),
                conn.read_message(),
            )
            .await
            {
                Ok(Ok(msg)) => Some(msg),
                Ok(Err(e)) => return Err(e),
                Err(_) => None,
            };

            if let Some(msg) = message
                && msg.msg_id == MSG_ID_VIDEO
            {
                for event in decoder.push(&msg.payload) {
                    match event {
                        MediaEvent::StreamHeader { width, height } => {
                            info!(stream = %stream.name, width, height, "Baichuan stream header");
                        }
                        MediaEvent::Video {
                            keyframe,
                            codec,
                            timestamp_us,
                            data,
                        } => {
                            let codec = codec
                                .or_else(|| detect_codec(&data))
                                .unwrap_or(VideoCodec::H264);

                            let needs_track = match &packetizer {
                                Some(p) => p.codec() != codec,
                                None => true,
                            };
                            if needs_track {
                                let (codec_cfg, payload_type) = match codec {
                                    VideoCodec::H264 => (Codec::new_h264(), 96),
                                    VideoCodec::H265 => (Codec::new_h265(), 97),
                                };
                                let new_track = Arc::new(Track::new_with_gop(
                                    codec_cfg,
                                    MediaKind::Video,
                                    Track::DEFAULT_VIDEO_CAPACITY,
                                    stream.gop_cache,
                                ));
                                publish_tracks(stream, &mut tracks, Arc::clone(&new_track)).await;
                                info!(
                                    stream = %stream.name,
                                    codec = ?codec,
                                    pt = payload_type,
                                    "Registered Baichuan video track"
                                );
                                track = Some(new_track);
                                packetizer =
                                    Some(VideoPacketizer::new(codec, payload_type, 0xBA1C_0001));
                            }

                            if let (Some(track), Some(packetizer)) = (&track, &mut packetizer) {
                                if keyframe {
                                    debug!(stream = %stream.name, bytes = data.len(), "Baichuan keyframe");
                                }
                                packetizer.push_frame(&data, timestamp_us, track);
                                stream.packets_recv.fetch_add(1, Ordering::Relaxed);
                                stream.bytes_recv.fetch_add(data.len() as u64, Ordering::Relaxed);
                                last_video_at = tokio::time::Instant::now();
                                got_video = true;
                            }
                        }
                        MediaEvent::Audio { codec, data } => {
                            // "05wb" = AAC (ADTS), "01wb" = ADPCM (unsupported).
                            if codec != *b"05wb" {
                                if !warned_adpcm {
                                    warned_adpcm = true;
                                    tracing::warn!(
                                        stream = %stream.name,
                                        codec = %String::from_utf8_lossy(&codec),
                                        "Baichuan audio codec not supported; dropping audio"
                                    );
                                }
                                continue;
                            }
                            if data.is_empty() {
                                continue;
                            }

                            // (Re)create the audio track when the format changes
                            // (first frame, or a camera-side codec switch).
                            let info = parse_adts(&data);
                            let sample_rate = info.map(|i| i.sample_rate).unwrap_or(16000);
                            let channels = info.map(|i| i.channels).unwrap_or(1);
                            if audio_track.is_none() || sample_rate != audio_codec_sample_rate || channels != audio_codec_channels {
                                let mut codec_cfg = Codec::new_aac();
                                codec_cfg.clock_rate = sample_rate;
                                codec_cfg.channels = Some(channels);
                                if let Some(ref info) = info {
                                    codec_cfg.fmtp = Some(info.fmtp());
                                }
                                let audio_pt = codec_cfg.payload_type;
                                let new_track = Arc::new(Track::new(
                                    codec_cfg,
                                    MediaKind::Audio,
                                    Track::DEFAULT_AUDIO_CAPACITY,
                                ));
                                publish_tracks(stream, &mut tracks, Arc::clone(&new_track)).await;
                                info!(
                                    stream = %stream.name,
                                    sample_rate,
                                    channels,
                                    pt = audio_pt,
                                    "Registered Baichuan AAC audio track"
                                );
                                audio_track = Some(new_track);
                                aac_packetizer = Some(AacPacketizer::new(sample_rate, audio_pt, 0xBA1C_0002));
                                audio_codec_sample_rate = sample_rate;
                                audio_codec_channels = channels;
                            }

                            if let (Some(track), Some(aac)) = (&audio_track, &mut aac_packetizer) {
                                aac.push_frame(&data, track);
                                stream.packets_recv.fetch_add(1, Ordering::Relaxed);
                                stream.bytes_recv.fetch_add(data.len() as u64, Ordering::Relaxed);
                            }
                        }
                    }
                }
            }

            if last_tick.elapsed() >= tick_interval {
                last_tick = tokio::time::Instant::now();

                if stream.total_consumers().await == 0 {
                    idle_keepalives += 1;
                    if idle_keepalives >= idle_stop_ticks {
                        info!(
                            stream = %stream.name,
                            idle_secs = idle_stop_ticks * 25,
                            "No active consumers on Baichuan stream; stopping on-demand producer"
                        );
                        *stream.producer.lock().await = None;
                        stream.has_producer.store(false, Ordering::Relaxed);
                        stream.clear_tracks().await;
                        return Ok(true);
                    }
                } else {
                    idle_keepalives = 0;
                }

                conn.send(MSG_ID_PING, CLASS_MODERN, 0, 0, 0, &[], &[], true)
                    .await
                    .context("Baichuan keepalive failed")?;
            }

            if got_video && last_video_at.elapsed() > Duration::from_secs(10) {
                bail!("No Baichuan video received for 10s");
            }
        }
    }
}

fn extract_tag_value<'a>(xml: &'a str, tag: &str) -> Option<&'a str> {
    let open = format!("<{}>", tag);
    let close = format!("</{}>", tag);
    let start = xml.find(&open)? + open.len();
    let end = start + xml[start..].find(&close)?;
    Some(xml[start..end].trim())
}

/// Parse a Baichuan `AlarmEventList` / `AlarmEvent` XML notification (`msg_id = 33`)
/// for `expected_channel`. Returns `Some(true)` if visitor/doorbell press is active,
/// `Some(false)` if matching channel event(s) have no visitor active, or `None` if unrelated.
pub fn parse_baichuan_visitor_event(xml: &[u8], expected_channel: u8) -> Option<bool> {
    let text = String::from_utf8_lossy(xml);
    let mut matched_channel = false;

    let mut check_block = |block: &str| -> bool {
        let ch = extract_tag_value(block, "channelId")
            .and_then(|v| v.parse::<u8>().ok())
            .unwrap_or(0);
        if ch != expected_channel {
            return false;
        }
        matched_channel = true;
        if let Some(status) = extract_tag_value(block, "status")
            && status
                .split(|c: char| !c.is_ascii_alphanumeric())
                .any(|tok| tok.eq_ignore_ascii_case("visitor"))
        {
            return true;
        }
        if let Some(visitor) = extract_tag_value(block, "visitor")
            && (visitor == "1" || visitor.eq_ignore_ascii_case("true"))
        {
            return true;
        }
        false
    };

    let mut search = text.as_ref();
    let mut saw_block = false;
    while let Some(start) = search.find("<AlarmEvent") {
        // Skip `<AlarmEventList` wrapper open tags
        let after_tag = &search[start + "<AlarmEvent".len()..];
        if after_tag.starts_with("List") {
            search = &search[start + "<AlarmEventList".len()..];
            continue;
        }
        saw_block = true;
        if let Some(end) = search[start..].find("</AlarmEvent>") {
            let block = &search[start..start + end + "</AlarmEvent>".len()];
            if check_block(block) {
                return Some(true);
            }
            search = &search[start + end + "</AlarmEvent>".len()..];
        } else {
            if check_block(&search[start..]) {
                return Some(true);
            }
            break;
        }
    }

    if !saw_block && check_block(&text) {
        return Some(true);
    }

    if matched_channel { Some(false) } else { None }
}

/// Start a persistent Baichuan TCP 9000 push-event listener for doorbell button presses.
pub fn start_doorbell_listener(
    stream_name: String,
    baichuan_url: String,
    cfg: DoorbellConfig,
    coordinator: Arc<DoorbellCoordinator>,
) {
    tokio::spawn(async move {
        let src = match BaichuanSource::parse(&baichuan_url) {
            Ok(s) => s,
            Err(e) => {
                warn!(stream = %stream_name, url = %baichuan_url, "Invalid Baichuan doorbell URL: {:#}", e);
                return;
            }
        };
        info!(
            stream = %stream_name,
            host = %src.host,
            port = src.port,
            channel = src.channel,
            "Starting native Baichuan doorbell button listener"
        );

        loop {
            match run_doorbell_session(&stream_name, &src, &cfg, &coordinator).await {
                Ok(()) => warn!(stream = %stream_name, "Baichuan doorbell listener ended; reconnecting in 2s..."),
                Err(e) => warn!(stream = %stream_name, "Baichuan doorbell listener error: {:#}; reconnecting in 2s...", e),
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
}

async fn run_doorbell_session(
    stream_name: &str,
    src: &BaichuanSource,
    cfg: &DoorbellConfig,
    coordinator: &Arc<DoorbellCoordinator>,
) -> Result<()> {
    let mut conn = Connection::connect(&src.host, src.port).await?;
    conn.login(&src.username, &src.password).await?;

    conn.send(MSG_ID_SUBSCRIBE, CLASS_MODERN, 0, 0, 0, &[], &[], true)
        .await
        .context("Failed to subscribe to Baichuan push events")?;
    info!(stream = %stream_name, host = %src.host, "Subscribed to native Baichuan push events (cmd_id=31)");

    let mut keepalive = tokio::time::interval_at(
        tokio::time::Instant::now() + Duration::from_secs(25),
        Duration::from_secs(25),
    );
    keepalive.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut visitor_active = false;

    loop {
        tokio::select! {
            _ = keepalive.tick() => {
                conn.send(MSG_ID_SUBSCRIBE, CLASS_MODERN, 0, 0, 0, &[], &[], true)
                    .await
                    .context("Baichuan event subscription keepalive failed")?;
            }
            msg_res = conn.read_message() => {
                let msg = msg_res?;
                if msg.msg_id == MSG_ID_ALARM {
                    let xml_bytes = if !msg.payload.is_empty() {
                        &msg.payload
                    } else {
                        &msg.extension
                    };
                    debug!(
                        stream = %stream_name,
                        xml = %String::from_utf8_lossy(xml_bytes),
                        "Received Baichuan alarm push event (cmd_id=33)"
                    );
                    if let Some(is_visitor) = parse_baichuan_visitor_event(xml_bytes, src.channel) {
                        if is_visitor && !visitor_active {
                            visitor_active = true;
                            info!(stream = %stream_name, channel = src.channel, "Native Baichuan visitor doorbell press detected");
                            coordinator.on_press(stream_name, "baichuan", cfg).await;
                        } else if !is_visitor {
                            visitor_active = false;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_url_variants() {
        let src = BaichuanSource::parse("baichuan://admin:secret@192.168.1.42:9000").unwrap();
        assert_eq!(src.host, "192.168.1.42");
        assert_eq!(src.port, 9000);
        assert_eq!(src.username, "admin");
        assert_eq!(src.password, "secret");
        assert_eq!(src.channel, 0);
        assert_eq!(src.stream, StreamSelector::Main);

        let src = BaichuanSource::parse("baichuan://u:p@cam/#sub").unwrap();
        assert_eq!(src.port, 9000);
        assert_eq!(src.stream, StreamSelector::Sub);

        let src = BaichuanSource::parse("baichuan://u:p@cam/extern?channel=2").unwrap();
        assert_eq!(src.stream, StreamSelector::Extern);
        assert_eq!(src.channel, 2);

        let src = BaichuanSource::parse("baichuan://us%40er:pa%3Ass@cam").unwrap();
        assert_eq!(src.username, "us@er");
        assert_eq!(src.password, "pa:ss");
    }

    #[test]
    fn rejects_non_baichuan_url() {
        assert!(BaichuanSource::parse("rtsp://cam/stream").is_err());
        assert!(BaichuanSource::parse("baichuan://").is_err());
    }

    #[test]
    fn preview_xml_contains_handle_and_stream() {
        let xml = preview_xml(1, StreamSelector::Sub);
        assert!(xml.contains("<channelId>1</channelId>"));
        assert!(xml.contains("<handle>256</handle>"));
        assert!(xml.contains("<streamType>subStream</streamType>"));
    }

    #[test]
    fn idle_ticks_match_rtsp_producer() {
        assert_eq!(idle_stop_ticks(0), 2);
        assert_eq!(idle_stop_ticks(1), 1);
        assert_eq!(idle_stop_ticks(86400), 3456);
    }

    #[test]
    fn parses_visitor_alarm_event_xml() {
        let visitor_xml = br#"<?xml version="1.0" encoding="UTF-8" ?>
<AlarmEventList version="1.1">
  <AlarmEvent version="1.1">
    <channelId>0</channelId>
    <status>MD,visitor</status>
    <AItype>people</AItype>
  </AlarmEvent>
</AlarmEventList>"#;
        assert_eq!(parse_baichuan_visitor_event(visitor_xml, 0), Some(true));
        assert_eq!(parse_baichuan_visitor_event(visitor_xml, 1), None);

        let motion_only_xml = br#"<AlarmEventList version="1.1"><AlarmEvent version="1.1"><channelId>0</channelId><status>MD</status></AlarmEvent></AlarmEventList>"#;
        assert_eq!(parse_baichuan_visitor_event(motion_only_xml, 0), Some(false));

        let multi_block = br#"<AlarmEventList><AlarmEvent><channelId>0</channelId><status>MD</status></AlarmEvent><AlarmEvent><channelId>0</channelId><status>visitor</status></AlarmEvent></AlarmEventList>"#;
        assert_eq!(parse_baichuan_visitor_event(multi_block, 0), Some(true));
    }
}
