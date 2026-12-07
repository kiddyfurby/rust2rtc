#![allow(dead_code)]

use crate::core::{MediaKind, Track};
use crate::ffmpeg::FfmpegManager;
use anyhow::Result;
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use tokio::io::AsyncReadExt;
use tokio::process::Child;
use tokio::sync::{broadcast, oneshot, watch, Mutex, RwLock};
use tracing::{debug, info};

#[derive(Clone, Debug)]
pub struct MseFrame {
    pub seq: u32,
    pub is_keyframe: bool,
    pub data: Bytes,
}

/// One fMP4 media segment carrying audio samples for the MSE audio track
/// (track_id=2 in the init segment's `moov`).
#[derive(Clone, Debug)]
pub struct MseAudioFrame {
    /// Base decode time in the audio track's timescale units.
    pub base_decode_time: u64,
    /// Per-sample duration in timescale units.
    pub sample_duration: u32,
    /// Raw fMP4 fragment bytes (moof+mdat).
    pub data: Bytes,
}

pub struct MseBroadcaster {
    pub is_hevc: bool,
    pub init_segment: Arc<std::sync::RwLock<Option<Bytes>>>,
    pub gop_segments: Arc<std::sync::RwLock<Vec<(u32, Bytes)>>>,
    pub tx: broadcast::Sender<MseFrame>,
    /// Optional audio track configuration advertised in the init segment.
    pub audio_codec: Option<crate::mp4::AudioCodecConfig>,
    /// Broadcast of audio fMP4 fragments; `None` when the stream has no audio.
    pub audio_tx: Option<broadcast::Sender<MseAudioFrame>>,
}

/// What kind of audio the MSE audio track carries.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum MseAudioMode {
    /// Remux AAC access units directly (no transcoding).
    AacRemux,
    /// Transcode to Opus via `AudioTranscoder` (PCMA/PCMU/other).
    OpusTranscode,
    /// Transcode G.711 (PCMA/PCMU) to AAC-LC via `G711ToAacEncoder`.
    ///
    /// Safari (incl. iOS) does not support Opus-in-MSE, so a G.711 source's live
    /// MSE audio must be AAC or Safari drops the audio track while still playing
    /// video. AAC-in-MSE is universally supported, so all G.711 MSE audio uses
    /// this mode. WebRTC keeps Opus (separate path, Opus-in-WebRTC is universal).
    AacTranscode,
}

pub struct SipJpegBroadcaster {
    pub tx: broadcast::Sender<Bytes>,
    pub last_frame: std::sync::RwLock<Option<Bytes>>,
}

pub struct ActiveProducer {
    pub source: String,
    pub child: Option<Child>,
    pub cancel_tx: Option<oneshot::Sender<()>>,
}

pub struct Stream {
    pub name: String,
    pub sources: Vec<String>,
    /// Seconds to keep an on-demand native RTSP producer alive after its last
    /// consumer disconnects (0 = default 50s idle stop). Keeps the GOP cache
    /// hot so SIP calls get an instant keyframe instead of a cold RTSP
    /// handshake with the camera.
    pub keep_warm_secs: u64,
    /// Whether the per-track GOP cache is enabled for this stream.
    pub gop_cache: bool,
    pub tracks: RwLock<Vec<Arc<Track>>>,
    track_count_tx: watch::Sender<usize>,
    pub producer: Mutex<Option<ActiveProducer>>,
    pub has_producer: AtomicBool,
    pub bytes_recv: AtomicU64,
    pub packets_recv: AtomicU64,
    pub backchannel: Mutex<Option<Arc<crate::backchannel::BackchannelSession>>>,
    pub opus_track: Arc<Mutex<Option<Arc<Track>>>>,
    pub mjpeg_broadcaster: Arc<std::sync::Mutex<Option<broadcast::Sender<Bytes>>>>,
    pub mse_broadcaster: Arc<std::sync::Mutex<Option<Arc<MseBroadcaster>>>>,
    pub sip_jpeg_broadcaster: Arc<std::sync::Mutex<Option<Arc<SipJpegBroadcaster>>>>,
}

/// Pick the primary media producer source from a stream's configured sources.
///
/// Skips sources that cannot provide primary media:
/// - `multitrans://` / `tapo://` backchannel-only producers
/// - `#video=mjpeg` transcode directives
/// - `ffmpeg:` sources
/// - backchannel-marked entries (`?backchannel=1` / `#backchannel=1`): these only
///   provide the two-way audio channel. A doorbell stream that lists its own
///   internal-RTSP backchannel URL first would otherwise make the producer pull
///   from the internal server (circular - no live media) instead of the real
///   camera source listed below it.
///
/// Falls back to any non-multitrans source (e.g. a stream whose only real camera
///   source is backchannel-marked, like `living`), then to the first source.
fn select_primary_source(sources: &[String]) -> &String {
    sources
        .iter()
        .find(|s| {
            !s.starts_with("multitrans://")
                && !s.starts_with("tapo://")
                && !s.contains("#video=mjpeg")
                && !s.starts_with("ffmpeg:")
                && !s.contains("backchannel=1")
        })
        .or_else(|| {
            sources
                .iter()
                .find(|s| !s.starts_with("multitrans://") && !s.starts_with("tapo://"))
        })
        .unwrap_or(&sources[0])
}

impl Stream {
    pub fn new(name: String, sources: Vec<String>) -> Self {
        Self::with_options(name, sources, 0, true)
    }

    pub fn with_options(name: String, sources: Vec<String>, keep_warm_secs: u64, gop_cache: bool) -> Self {
        let (track_count_tx, _) = watch::channel(0);
        Self {
            name,
            sources,
            keep_warm_secs,
            gop_cache,
            tracks: RwLock::new(Vec::new()),
            track_count_tx,
            producer: Mutex::new(None),
            has_producer: AtomicBool::new(false),
            bytes_recv: AtomicU64::new(0),
            packets_recv: AtomicU64::new(0),
            backchannel: Mutex::new(None),
            opus_track: Arc::new(Mutex::new(None)),
            mjpeg_broadcaster: Arc::new(std::sync::Mutex::new(None)),
            mse_broadcaster: Arc::new(std::sync::Mutex::new(None)),
            sip_jpeg_broadcaster: Arc::new(std::sync::Mutex::new(None)),
        }
    }

    /// Check if this stream has a configured backchannel source (Reolink ONVIF or Tapo MULTITRANS)
    pub fn has_backchannel(&self) -> bool {
        crate::backchannel::detect_backchannel(&self.sources).is_some()
    }

    /// Start a backchannel session on demand if not already active
    pub async fn start_backchannel(&self) -> Result<Option<Arc<crate::backchannel::BackchannelSession>>> {
        let mut guard = self.backchannel.lock().await;
        if let Some(session) = &*guard {
            return Ok(Some(Arc::clone(session)));
        }

        if let Some(session) = crate::backchannel::start_backchannel(&self.sources).await? {
            let session_arc = Arc::new(session);
            *guard = Some(Arc::clone(&session_arc));
            Ok(Some(session_arc))
        } else {
            Ok(None)
        }
    }

    /// Stop the active backchannel session
    pub async fn stop_backchannel(&self) {
        let mut guard = self.backchannel.lock().await;
        *guard = None;
    }

    /// Send audio payload to the backchannel speaker
    pub async fn send_backchannel_audio(&self, payload: Bytes, is_pcmu: bool) -> Result<()> {
        let guard = self.backchannel.lock().await;
        if let Some(session) = &*guard {
            session.send_audio(payload, is_pcmu).await?;
        }
        Ok(())
    }

    pub async fn add_track(&self, track: Arc<Track>) {
        let mut tracks = self.tracks.write().await;
        tracks.push(track);
        let len = tracks.len();
        drop(tracks);
        let _ = self.track_count_tx.send_replace(len);
    }

    pub async fn set_tracks(&self, new_tracks: Vec<Arc<Track>>) {
        let mut tracks = self.tracks.write().await;
        *tracks = new_tracks;
        let len = tracks.len();
        drop(tracks);
        let mut opus = self.opus_track.lock().await;
        *opus = None;
        *self.mjpeg_broadcaster.lock().unwrap() = None;
        *self.mse_broadcaster.lock().unwrap() = None;
        *self.sip_jpeg_broadcaster.lock().unwrap() = None;
        let _ = self.track_count_tx.send_replace(len);
    }

    pub async fn clear_tracks(&self) {
        let mut tracks = self.tracks.write().await;
        for t in tracks.iter() {
            t.clear_gop_cache();
        }
        tracks.clear();
        drop(tracks);
        let mut opus = self.opus_track.lock().await;
        *opus = None;
        *self.mjpeg_broadcaster.lock().unwrap() = None;
        *self.mse_broadcaster.lock().unwrap() = None;
        *self.sip_jpeg_broadcaster.lock().unwrap() = None;
        let _ = self.track_count_tx.send_replace(0);
    }

    pub async fn get_tracks(&self) -> Vec<Arc<Track>> {
        let tracks = self.tracks.read().await;
        tracks.clone()
    }

    pub async fn total_consumers(&self) -> usize {
        let mut count: usize = self.tracks.read().await.iter().map(|t| t.consumer_count()).sum();
        if let Some(ref opus) = *self.opus_track.lock().await {
            count += opus.consumer_count();
        }
        if let Some(ref mjpeg) = *self.mjpeg_broadcaster.lock().unwrap() {
            count += mjpeg.receiver_count();
        }
        if let Some(ref mse) = *self.mse_broadcaster.lock().unwrap() {
            count += mse.tx.receiver_count();
        }
        if let Some(ref sip_jpeg) = *self.sip_jpeg_broadcaster.lock().unwrap() {
            count += sip_jpeg.tx.receiver_count();
        }
        count
    }

    /// Wait until at least one track is registered on this stream, or until `timeout` elapses.
    pub async fn wait_for_tracks(&self, timeout: std::time::Duration) {
        if !self.tracks.read().await.is_empty() {
            return;
        }
        let mut rx = self.track_count_tx.subscribe();
        let _ = tokio::time::timeout(timeout, rx.wait_for(|&c| c > 0)).await;
    }

    /// Wait until a track matching `predicate` is registered, or until `timeout` elapses.
    pub async fn wait_for_track<F>(&self, timeout: std::time::Duration, mut predicate: F) -> Option<Arc<Track>>
    where
        F: FnMut(&Arc<Track>) -> bool,
    {
        let mut rx = self.track_count_tx.subscribe();
        let deadline = tokio::time::Instant::now() + timeout;
        loop {
            {
                let tracks = self.tracks.read().await;
                if let Some(t) = tracks.iter().find(|t| predicate(t)) {
                    return Some(Arc::clone(t));
                }
            }
            let now = tokio::time::Instant::now();
            if now >= deadline {
                return None;
            }
            if tokio::time::timeout(deadline - now, rx.changed()).await.is_err() {
                return None;
            }
        }
    }

    /// Get or dynamically spawn a shared in-process Opus transcoding track
    pub async fn get_or_create_opus_track(&self) -> Option<Arc<Track>> {
        // 1. If this stream already has a native OPUS WebRTC audio track, return it
        // directly without transcoding. G.711 (PCMA/PCMU) sources are transcoded to
        // Opus below so WebRTC always negotiates Opus (universally browser-supported).
        let tracks = self.tracks.read().await;
        for t in tracks.iter() {
            if t.kind == MediaKind::Audio {
                let name = t.codec.name.to_uppercase();
                if name.contains("OPUS") {
                    return Some(Arc::clone(t));
                }
            }
        }

        // 2. Check if a shared transcoded Opus track is already active
        let mut guard = self.opus_track.lock().await;
        if let Some(track) = &*guard {
            return Some(Arc::clone(track));
        }

        // 3. Find an audio track (e.g. AAC / MPEG4-GENERIC) to transcode from
        let source_audio_track = tracks.iter().find(|t| t.kind == MediaKind::Audio)?.clone();
        drop(tracks);

        // 4. Create shared Opus track
        let opus_track = Arc::new(Track::new(crate::core::Codec::new_opus(), MediaKind::Audio, 256));
        *guard = Some(Arc::clone(&opus_track));

        // 5. Spawn background in-process audio transcode worker
        let stream_name = self.name.clone();
        let track_for_worker = Arc::clone(&opus_track);
        let opus_track_slot = Arc::clone(&self.opus_track);
        tokio::spawn(async move {
            info!(stream = %stream_name, codec = %source_audio_track.codec.name, "Starting shared in-process Opus audio transcode worker");
            let mut transcoder = match crate::audio::AudioTranscoder::new(&source_audio_track.codec) {
                Ok(t) => t,
                Err(e) => {
                    tracing::error!(stream = %stream_name, "Failed to initialize AudioTranscoder: {}", e);
                    let mut guard = opus_track_slot.lock().await;
                    *guard = None;
                    return;
                }
            };

            let mut rx = source_audio_track.subscribe();
            let mut idle_ticks = 0;
            let mut opus_packets = Vec::with_capacity(4);

            loop {
                // If no viewers are listening to this Opus track for ~5 seconds, shut down worker to save CPU
                if track_for_worker.consumer_count() == 0 {
                    idle_ticks += 1;
                    if idle_ticks > 250 { // ~5 seconds with 20ms audio packets
                        info!(stream = %stream_name, "No active consumers on shared Opus track after 5s, terminating transcode worker");
                        break;
                    }
                } else {
                    idle_ticks = 0;
                }

                match tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv()).await {
                    Ok(Ok(packet)) => {
                        opus_packets.clear();
                        transcoder.process_packet_into(&packet, &mut opus_packets);
                        for opus_pkt in opus_packets.drain(..) {
                            track_for_worker.send(opus_pkt);
                        }
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Lagged(n))) => {
                        tracing::warn!(stream = %stream_name, lagged = n, "Audio transcoder lagged");
                        continue;
                    }
                    Ok(Err(tokio::sync::broadcast::error::RecvError::Closed)) => {
                        break;
                    }
                    Err(_) => {
                        if track_for_worker.consumer_count() == 0 {
                            info!(stream = %stream_name, "Shared Opus source idle with no consumers, terminating transcode worker");
                            break;
                        }
                    }
                }
            }

            // Always reset the slot so subsequent connections restart a fresh worker
            let mut guard = opus_track_slot.lock().await;
            *guard = None;
            info!(stream = %stream_name, "Shared Opus audio transcode worker terminated and slot cleared");
        });

        Some(opus_track)
    }

    /// Get or dynamically spawn a shared in-process FFmpeg MJPEG broadcaster
    pub async fn get_or_create_mjpeg_broadcaster(
        self: &Arc<Self>,
        rtsp_port: u16,
        ffmpeg: &FfmpegManager,
    ) -> Option<broadcast::Sender<Bytes>> {
        let mut guard = self.mjpeg_broadcaster.lock().unwrap();
        if let Some(ref sender) = *guard {
            if sender.receiver_count() > 0 {
                return Some(sender.clone());
            }
        }

        let custom_pipeline = self.sources.iter().find(|s| s.contains("#video=mjpeg")).cloned();
        let source = format!("rtsp://127.0.0.1:{}/{}", rtsp_port, self.name);
        let args = ffmpeg.build_mjpeg_stream_args(&source, custom_pipeline.as_deref(), None, None, None, None);

        let mut child = match ffmpeg.spawn_stdout_process(&args) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(stream = %self.name, "Failed to spawn shared FFmpeg MJPEG transcoder: {}", e);
                return None;
            }
        };

        let mut stdout = child.stdout.take()?;

        let (tx, _rx) = broadcast::channel::<Bytes>(16);
        let tx_clone = tx.clone();
        *guard = Some(tx.clone());
        drop(guard);

        let stream_name = self.name.clone();
        let slot = Arc::clone(&self.mjpeg_broadcaster);

        tokio::spawn(async move {
            info!(stream = %stream_name, "Starting shared MJPEG broadcaster worker");
            let mut stream_buf = bytes::BytesMut::with_capacity(131072);
            let mut scan_pos = 0usize;
            let soi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD8]);
            let eoi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD9]);
            let mut idle_seconds = 0;

            loop {
                tokio::select! {
                    read_res = stdout.read_buf(&mut stream_buf) => {
                        let _n = match read_res {
                            Ok(0) => {
                                debug!(stream = %stream_name, "FFmpeg MJPEG stdout reached EOF");
                                break;
                            }
                            Ok(n) => n,
                            Err(e) => {
                                debug!(stream = %stream_name, "Error reading from FFmpeg MJPEG stdout: {}", e);
                                break;
                            }
                        };

                        loop {
                            // 1. Ensure buffer starts with JPEG SOI ([0xFF, 0xD8])
                            if !stream_buf.starts_with(&[0xFF, 0xD8]) {
                                if let Some(soi_pos) = soi_finder.find(&stream_buf) {
                                    let _ = stream_buf.split_to(soi_pos);
                                    scan_pos = 2;
                                } else {
                                    // No SOI in buffer; preserve at most 1 trailing byte if 0xFF
                                    if stream_buf.ends_with(&[0xFF]) {
                                        let drop_len = stream_buf.len() - 1;
                                        let _ = stream_buf.split_to(drop_len);
                                    } else {
                                        stream_buf.clear();
                                    }
                                    scan_pos = 0;
                                    break;
                                }
                            }

                            if stream_buf.len() < 4 {
                                break;
                            }

                            // 2. Scan for JPEG EOI ([0xFF, 0xD9]) starting from scan_pos - 1
                            let search_start = scan_pos.saturating_sub(1).max(2);
                            if let Some(rel) = eoi_finder.find(&stream_buf[search_start..]) {
                                let eoi_end = search_start + rel + 2;
                                let jpeg = stream_buf.split_to(eoi_end).freeze();
                                scan_pos = 0;

                                let part_header = format!(
                                    "--frame\r\nContent-Type: image/jpeg\r\nContent-Length: {}\r\n\r\n",
                                    jpeg.len()
                                );
                                let mut packet = bytes::BytesMut::with_capacity(part_header.len() + jpeg.len() + 2);
                                packet.extend_from_slice(part_header.as_bytes());
                                packet.extend_from_slice(&jpeg);
                                packet.extend_from_slice(b"\r\n");

                                let _ = tx_clone.send(packet.freeze());
                            } else {
                                scan_pos = stream_buf.len();
                                break;
                            }
                        }
                    }
                    _ = tokio::time::sleep(tokio::time::Duration::from_secs(1)) => {
                        if tx_clone.receiver_count() == 0 {
                            idle_seconds += 1;
                            if idle_seconds >= 8 {
                                info!(stream = %stream_name, "No active consumers on shared MJPEG stream for 8s, terminating worker");
                                break;
                            }
                        } else {
                            idle_seconds = 0;
                        }
                    }
                }
            }

            let _ = child.kill().await;
            let mut guard = slot.lock().unwrap();
            *guard = None;
            info!(stream = %stream_name, "Shared MJPEG broadcaster worker terminated and slot cleared");
        });

        Some(tx)
    }

    /// Get or dynamically spawn a shared in-process FFmpeg baseline-JPEG broadcaster for RFC 2435 SIP video calls.
    pub fn get_or_create_sip_jpeg_broadcaster(
        self: &Arc<Self>,
        rtsp_port: u16,
        ffmpeg: &FfmpegManager,
    ) -> Option<(Arc<SipJpegBroadcaster>, broadcast::Receiver<Bytes>)> {
        let mut guard = self.sip_jpeg_broadcaster.lock().unwrap();
        if let Some(ref existing) = *guard
            && existing.tx.receiver_count() > 0
        {
            let rx = existing.tx.subscribe();
            return Some((Arc::clone(existing), rx));
        }

        let source = format!("rtsp://127.0.0.1:{}/{}", rtsp_port, self.name);
        let args = vec![
            "-hide_banner".to_string(),
            "-v".to_string(),
            "warning".to_string(),
            "-fflags".to_string(),
            "nobuffer".to_string(),
            "-flags".to_string(),
            "low_delay".to_string(),
            "-rtsp_transport".to_string(),
            "tcp".to_string(),
            "-i".to_string(),
            source,
            "-an".to_string(),
            "-c:v".to_string(),
            "mjpeg".to_string(),
            "-q:v".to_string(),
            "5".to_string(),
            "-r".to_string(),
            "15".to_string(),
            "-vf".to_string(),
            "scale='min(640,iw)':-2".to_string(),
            "-pix_fmt".to_string(),
            "yuvj420p".to_string(),
            "-huffman".to_string(),
            "default".to_string(),
            "-f".to_string(),
            "mjpeg".to_string(),
            "pipe:1".to_string(),
        ];

        let mut child = match ffmpeg.spawn_stdout_process(&args) {
            Ok(c) => c,
            Err(e) => {
                tracing::error!(stream = %self.name, "Failed to spawn shared FFmpeg SIP JPEG transcoder: {}", e);
                return None;
            }
        };

        let mut stdout = child.stdout.take()?;
        let (tx, rx) = broadcast::channel::<Bytes>(8);
        let broadcaster = Arc::new(SipJpegBroadcaster {
            tx,
            last_frame: std::sync::RwLock::new(None),
        });
        *guard = Some(Arc::clone(&broadcaster));
        drop(guard);

        let stream_name = self.name.clone();
        let slot = Arc::clone(&self.sip_jpeg_broadcaster);
        let broadcaster_worker = Arc::clone(&broadcaster);

        tokio::spawn(async move {
            info!(stream = %stream_name, "Starting shared SIP RFC 2435 JPEG broadcaster");
            let mut stream_buf = bytes::BytesMut::with_capacity(131072);
            let mut scan_pos = 0usize;
            let soi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD8]);
            let eoi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD9]);
            let mut idle_since: Option<tokio::time::Instant> = None;
            let mut idle_tick = tokio::time::interval_at(
                tokio::time::Instant::now() + tokio::time::Duration::from_secs(1),
                tokio::time::Duration::from_secs(1),
            );
            idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                tokio::select! {
                    read_res = stdout.read_buf(&mut stream_buf) => {
                        match read_res {
                            Ok(0) => {
                                debug!(stream = %stream_name, "FFmpeg SIP JPEG stdout reached EOF");
                                break;
                            }
                            Ok(_) => {}
                            Err(e) => {
                                debug!(stream = %stream_name, "Error reading from FFmpeg SIP JPEG stdout: {}", e);
                                break;
                            }
                        }

                        let mut latest_frame: Option<Bytes> = None;
                        loop {
                            if !stream_buf.starts_with(&[0xFF, 0xD8]) {
                                if let Some(soi_pos) = soi_finder.find(&stream_buf) {
                                    let _ = stream_buf.split_to(soi_pos);
                                    scan_pos = 2;
                                } else {
                                    if stream_buf.ends_with(&[0xFF]) {
                                        let drop_len = stream_buf.len() - 1;
                                        let _ = stream_buf.split_to(drop_len);
                                    } else {
                                        stream_buf.clear();
                                    }
                                    scan_pos = 0;
                                    break;
                                }
                            }

                            if stream_buf.len() < 4 {
                                break;
                            }

                            let search_start = scan_pos.saturating_sub(1).max(2);
                            if let Some(rel) = eoi_finder.find(&stream_buf[search_start..]) {
                                let eoi_end = search_start + rel + 2;
                                let jpeg = stream_buf.split_to(eoi_end).freeze();
                                scan_pos = 0;
                                latest_frame = Some(jpeg);
                            } else {
                                scan_pos = stream_buf.len();
                                break;
                            }
                        }

                        if stream_buf.len() > 1_000_000 {
                            stream_buf.clear();
                            scan_pos = 0;
                        }

                        if let Some(jpeg) = latest_frame {
                            *broadcaster_worker.last_frame.write().unwrap() = Some(jpeg.clone());
                            let _ = broadcaster_worker.tx.send(jpeg);
                        }

                        if broadcaster_worker.tx.receiver_count() == 0 {
                            let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
                            if since.elapsed() >= tokio::time::Duration::from_secs(2) {
                                info!(stream = %stream_name, "No active consumers on shared SIP JPEG stream for 2s, terminating worker");
                                break;
                            }
                        } else {
                            idle_since = None;
                        }
                    }
                    _ = idle_tick.tick() => {
                        if broadcaster_worker.tx.receiver_count() == 0 {
                            let since = *idle_since.get_or_insert_with(tokio::time::Instant::now);
                            if since.elapsed() >= tokio::time::Duration::from_secs(2) {
                                info!(stream = %stream_name, "No active consumers on shared SIP JPEG stream for 2s, terminating worker");
                                break;
                            }
                        } else {
                            idle_since = None;
                        }
                    }
                }
            }

            let _ = child.kill().await;
            let _ = child.wait().await;
            let mut guard = slot.lock().unwrap();
            if guard.as_ref().is_some_and(|cur| Arc::ptr_eq(cur, &broadcaster_worker)) {
                *guard = None;
            }
            info!(stream = %stream_name, "Shared SIP JPEG broadcaster worker terminated and slot cleared");
        });

        Some((broadcaster, rx))
    }

    /// Get or dynamically spawn a shared in-process MSE fMP4 broadcaster for a video track.
    /// `audio_track` is the stream's audio `Track` (if any); `audio_mode` decides
    /// remux vs transcode. The returned broadcaster exposes `audio_tx` for
    /// clients that negotiated audio.
    pub fn get_or_create_mse_broadcaster(
        self: &Arc<Self>,
        vtrack: Arc<Track>,
        is_hevc: bool,
        audio_track: Option<Arc<Track>>,
        audio_mode: Option<MseAudioMode>,
    ) -> Arc<MseBroadcaster> {
        let mut guard = self.mse_broadcaster.lock().unwrap();
        if let Some(ref existing) = *guard
            && existing.is_hevc == is_hevc
            && existing.tx.receiver_count() > 0
            // Recreate when a client now wants audio but the shared broadcaster
            // was started video-only.
            && (audio_track.is_none() || existing.audio_tx.is_some())
        {
            return Arc::clone(existing);
        }

        // Decide the audio codec config for the init segment up-front so the
        // `moov` declares the right sample entry before any fragment arrives.
        // For `AacTranscode` we also build the G.711 -> AAC encoder here (its
        // sample rate/channels/ASC define the config) and hand it to the worker.
        let (audio_codec, audio_tx, aac_enc) = if let (Some(atrack), Some(mode)) = (&audio_track, audio_mode) {
            let (cfg, enc) = match mode {
                MseAudioMode::AacRemux => {
                    let asc = crate::mp4::parse_aac_config(
                        atrack.codec.fmtp.as_deref(),
                        atrack.codec.clock_rate,
                        atrack.codec.channels.unwrap_or(1) as usize,
                    );
                    (
                        crate::mp4::AudioCodecConfig::Aac {
                            channels: atrack.codec.channels.unwrap_or(1) as u16,
                            sample_rate: atrack.codec.clock_rate,
                            config: asc,
                        },
                        None,
                    )
                }
                MseAudioMode::OpusTranscode => (
                    crate::mp4::AudioCodecConfig::Opus {
                        channels: atrack.codec.channels.map(|c| c.clamp(1, 2) as u16).unwrap_or(1),
                        sample_rate: 48000,
                    },
                    None,
                ),
                MseAudioMode::AacTranscode => {
                    let e = crate::audio::G711ToAacEncoder::new(&atrack.codec);
                    let cfg = crate::mp4::AudioCodecConfig::Aac {
                        channels: e.channels(),
                        sample_rate: e.sample_rate(),
                        config: e.asc().to_vec(),
                    };
                    (cfg, Some(e))
                }
            };
            let (atx, _arx) = broadcast::channel::<MseAudioFrame>(256);
            (Some(cfg), Some(atx), enc)
        } else {
            (None, None, None)
        };

        let (tx, _rx) = broadcast::channel::<MseFrame>(64);
        let init_segment = Arc::new(std::sync::RwLock::new(None));
        let gop_segments = Arc::new(std::sync::RwLock::new(Vec::with_capacity(64)));
        let broadcaster = Arc::new(MseBroadcaster {
            is_hevc,
            init_segment: Arc::clone(&init_segment),
            gop_segments: Arc::clone(&gop_segments),
            tx: tx.clone(),
            audio_codec: audio_codec.clone(),
            audio_tx: audio_tx.clone(),
        });
        *guard = Some(Arc::clone(&broadcaster));
        drop(guard);

        // Spawn the audio fragment worker when an audio track + mode were given.
        if let (Some(atrack), Some(atx), Some(acfg)) = (audio_track, audio_tx, audio_codec.clone()) {
            let stream_name = self.name.clone();
            let init_segment_w = Arc::clone(&init_segment);
            tokio::spawn(async move {
                run_mse_audio_worker(stream_name, atrack, acfg, atx, init_segment_w, aac_enc).await;
            });
        }

        let stream_name = self.name.clone();
        let slot = Arc::clone(&self.mse_broadcaster);
        let broadcaster_weak = Arc::downgrade(&broadcaster);
        let audio_codec_for_worker = broadcaster.audio_codec.clone();

        tokio::spawn(async move {
            info!(stream = %stream_name, is_hevc = is_hevc, "Starting shared pure-Rust MSE fMP4 broadcaster");
            let mut rx = vtrack.subscribe();
            let mut sent_init = false;
            let mut seq = 1u32;
            let mut base_pts = 0u64;
            let mut last_rtp_ts: Option<u32> = None;
            let mut idle_seconds = 0u32;
            let mut idle_tick = tokio::time::interval_at(
                tokio::time::Instant::now() + tokio::time::Duration::from_secs(1),
                tokio::time::Duration::from_secs(1),
            );
            idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            if is_hevc {
                let mut depacketizer = crate::mp4::H265RtpDepacketizer::new();
                if let Some(ref fmtp) = vtrack.codec.fmtp
                    && let Some((vps, sps, pps)) = crate::webrtc::extract_h265_vps_sps_pps(fmtp)
                {
                    depacketizer.vps = Some(vps);
                    depacketizer.sps = Some(sps);
                    depacketizer.pps = Some(pps);
                }
                let (tv, ts, tp) = vtrack.get_h265_vps_sps_pps();
                if depacketizer.vps.is_none() {
                    depacketizer.vps = tv;
                }
                if depacketizer.sps.is_none() {
                    depacketizer.sps = ts;
                }
                if depacketizer.pps.is_none() {
                    depacketizer.pps = tp;
                }

                while rx.try_recv().is_ok() {}
                let mut initial_packets = std::collections::VecDeque::from(vtrack.get_gop_packets());

                loop {
                    let packet = if let Some(p) = initial_packets.pop_front() {
                        p
                    } else {
                        tokio::select! {
                            res = rx.recv() => match res {
                                Ok(p) => p,
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    tracing::warn!(stream = %stream_name, lagged = n, "MSE H.265 broadcaster lagged; resetting depacketizer");
                                    depacketizer.reset();
                                    gop_segments.write().unwrap().clear();
                                    continue;
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            },
                            _ = idle_tick.tick() => {
                                if tx.receiver_count() == 0 {
                                    idle_seconds += 1;
                                    if idle_seconds >= 8 {
                                        info!(stream = %stream_name, "No active MSE consumers for 8s, stopping shared broadcaster");
                                        break;
                                    }
                                } else {
                                    idle_seconds = 0;
                                }
                                continue;
                            }
                        }
                    };

                    let mut frame_opt = depacketizer.feed_packet(&packet);
                    while let Some((is_keyframe, rtp_ts, nalus)) = frame_opt {
                        if !sent_init {
                            if !is_keyframe {
                                frame_opt = depacketizer.pop_frame();
                                continue;
                            }
                            if let (Some(vps), Some(sps), Some(pps)) = (&depacketizer.vps, &depacketizer.sps, &depacketizer.pps) {
                                let (w, h, _) = crate::mp4::parse_h265_sps(sps);
                                let vcfg = crate::mp4::VideoCodecConfig::H265 {
                                    vps: vps.clone(),
                                    sps: sps.clone(),
                                    pps: pps.clone(),
                                    width: w,
                                    height: h,
                                };
                                let init_bytes = Bytes::from(crate::mp4::make_av_init_segment(
                                    &vcfg,
                                    audio_codec_for_worker.as_ref(),
                                ));
                                *init_segment.write().unwrap() = Some(init_bytes);
                                sent_init = true;
                            } else {
                                frame_opt = depacketizer.pop_frame();
                                continue;
                            }
                        }

                        let duration = if let Some(last) = last_rtp_ts {
                            rtp_ts.wrapping_sub(last).clamp(1000, 90000)
                        } else {
                            3000
                        };
                        last_rtp_ts = Some(rtp_ts);

                        let cur_seq = seq;
                        let media_seg = Bytes::from(crate::mp4::make_h264_media_segment(cur_seq, base_pts, duration, is_keyframe, &nalus));
                        seq = seq.wrapping_add(1);
                        base_pts += duration as u64;

                        {
                            let mut gop = gop_segments.write().unwrap();
                            if is_keyframe {
                                gop.clear();
                                gop.push((cur_seq, media_seg.clone()));
                            } else if !gop.is_empty() && gop.len() < 256 {
                                gop.push((cur_seq, media_seg.clone()));
                            }
                        }
                        let _ = tx.send(MseFrame {
                            seq: cur_seq,
                            is_keyframe,
                            data: media_seg,
                        });

                        frame_opt = depacketizer.pop_frame();
                    }
                }
            } else {
                let mut depacketizer = crate::mp4::H264RtpDepacketizer::new();
                if let Some(ref fmtp) = vtrack.codec.fmtp
                    && let Some((sps, pps)) = crate::webrtc::extract_h264_sps_pps(fmtp)
                {
                    depacketizer.sps = Some(sps);
                    depacketizer.pps = Some(pps);
                }
                let (ts, tp) = vtrack.get_h264_sps_pps();
                if depacketizer.sps.is_none() {
                    depacketizer.sps = ts;
                }
                if depacketizer.pps.is_none() {
                    depacketizer.pps = tp;
                }

                while rx.try_recv().is_ok() {}
                let mut initial_packets = std::collections::VecDeque::from(vtrack.get_gop_packets());

                loop {
                    let packet = if let Some(p) = initial_packets.pop_front() {
                        p
                    } else {
                        tokio::select! {
                            res = rx.recv() => match res {
                                Ok(p) => p,
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    tracing::warn!(stream = %stream_name, lagged = n, "MSE H.264 broadcaster lagged; resetting depacketizer");
                                    depacketizer.reset();
                                    gop_segments.write().unwrap().clear();
                                    continue;
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            },
                            _ = idle_tick.tick() => {
                                if tx.receiver_count() == 0 {
                                    idle_seconds += 1;
                                    if idle_seconds >= 8 {
                                        info!(stream = %stream_name, "No active MSE consumers for 8s, stopping shared broadcaster");
                                        break;
                                    }
                                } else {
                                    idle_seconds = 0;
                                }
                                continue;
                            }
                        }
                    };

                    let mut frame_opt = depacketizer.feed_packet(&packet);
                    while let Some((is_keyframe, rtp_ts, nalus)) = frame_opt {
                        if !sent_init {
                            if !is_keyframe {
                                frame_opt = depacketizer.pop_frame();
                                continue;
                            }
                            if let (Some(sps), Some(pps)) = (&depacketizer.sps, &depacketizer.pps) {
                                let (w, h) = crate::mp4::parse_h264_sps_dimensions(sps);
                                let vcfg = crate::mp4::VideoCodecConfig::H264 {
                                    sps: sps.clone(),
                                    pps: pps.clone(),
                                    width: w,
                                    height: h,
                                };
                                let init_bytes = Bytes::from(crate::mp4::make_av_init_segment(
                                    &vcfg,
                                    audio_codec_for_worker.as_ref(),
                                ));
                                *init_segment.write().unwrap() = Some(init_bytes);
                                sent_init = true;
                            } else {
                                frame_opt = depacketizer.pop_frame();
                                continue;
                            }
                        }

                        let duration = if let Some(last) = last_rtp_ts {
                            rtp_ts.wrapping_sub(last).clamp(1000, 90000)
                        } else {
                            3000
                        };
                        last_rtp_ts = Some(rtp_ts);

                        let cur_seq = seq;
                        let media_seg = Bytes::from(crate::mp4::make_h264_media_segment(cur_seq, base_pts, duration, is_keyframe, &nalus));
                        seq = seq.wrapping_add(1);
                        base_pts += duration as u64;

                        {
                            let mut gop = gop_segments.write().unwrap();
                            if is_keyframe {
                                gop.clear();
                                gop.push((cur_seq, media_seg.clone()));
                            } else if !gop.is_empty() && gop.len() < 256 {
                                gop.push((cur_seq, media_seg.clone()));
                            }
                        }
                        let _ = tx.send(MseFrame {
                            seq: cur_seq,
                            is_keyframe,
                            data: media_seg,
                        });

                        frame_opt = depacketizer.pop_frame();
                    }
                }
            }

            let mut guard = slot.lock().unwrap();
            if let Some(ref cur) = *guard
                && let Some(this_arc) = broadcaster_weak.upgrade()
                && Arc::ptr_eq(cur, &this_arc)
            {
                *guard = None;
            }
            info!(stream = %stream_name, "Shared MSE fMP4 broadcaster terminated");
        });

        broadcaster
    }

    /// Ensure that a producer is actively running for this stream
    pub async fn ensure_started(self: &Arc<Self>, rtsp_port: u16, ffmpeg: &FfmpegManager) -> Result<()> {
        let mut producer_guard = self.producer.lock().await;
        if producer_guard.is_some() {
            return Ok(());
        }

        if self.sources.is_empty() {
            return Ok(());
        }

        let source = select_primary_source(&self.sources);

        // Native Baichuan producer (Reolink proprietary protocol, port 9000).
        if source.starts_with("baichuan://") {
            info!(stream = %self.name, source = %source, "Starting native in-process Baichuan producer");
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let self_clone = Arc::clone(self);
            let source_clone = source.clone();

            tokio::spawn(async move {
                crate::baichuan::BaichuanClient::run(source_clone, self_clone, cancel_rx).await;
            });

            *producer_guard = Some(ActiveProducer {
                source: source.clone(),
                child: None,
                cancel_tx: Some(cancel_tx),
            });
            self.has_producer.store(true, Ordering::Relaxed);

            return Ok(());
        }

        let resolved = crate::ffmpeg::resolve_source(source, rtsp_port);

        // If source resolves to standard RTSP, ingest natively in-process (zero FFmpeg subprocess)
        if resolved.starts_with("rtsp://") {
            info!(stream = %self.name, source = %resolved, "Starting native in-process RTSP producer");
            let (cancel_tx, cancel_rx) = oneshot::channel();
            let self_clone = Arc::clone(self);
            let resolved_clone = resolved.clone();

            tokio::spawn(async move {
                crate::rtsp::RtspClient::run(resolved_clone, self_clone, cancel_rx).await;
            });

            *producer_guard = Some(ActiveProducer {
                source: source.clone(),
                child: None,
                cancel_tx: Some(cancel_tx),
            });
            self.has_producer.store(true, Ordering::Relaxed);

            return Ok(());
        }

        info!(stream = %self.name, source = %source, "Starting on-demand FFmpeg fallback producer");
        let (bin, args) = ffmpeg.build_command(source, rtsp_port, &self.name);
        let child = ffmpeg.spawn_process(&bin, &args)?;

        *producer_guard = Some(ActiveProducer {
            source: source.clone(),
            child: Some(child),
            cancel_tx: None,
        });
        self.has_producer.store(true, Ordering::Relaxed);

        Ok(())
    }

    /// Stop any active producer
    pub async fn stop(&self) {
        let mut producer_guard = self.producer.lock().await;
        if let Some(mut prod) = producer_guard.take() {
            if let Some(cancel_tx) = prod.cancel_tx {
                info!(stream = %self.name, "Stopping native in-process RTSP stream");
                let _ = cancel_tx.send(());
            }
            if let Some(mut child) = prod.child.take() {
                info!(stream = %self.name, "Stopping FFmpeg stream producer");
                let _ = child.kill().await;
            }
        }
        self.has_producer.store(false, Ordering::Relaxed);
        *self.mjpeg_broadcaster.lock().unwrap() = None;
        *self.mse_broadcaster.lock().unwrap() = None;
        *self.sip_jpeg_broadcaster.lock().unwrap() = None;
    }

    /// Generate SDP string for RTSP DESCRIBE
    pub async fn generate_sdp(&self, server_host: &str) -> String {
        let tracks = self.tracks.read().await;
        let mut sdp = String::new();

        sdp.push_str("v=0\r\n");
        sdp.push_str(&format!("o=- 0 0 IN IP4 {}\r\n", server_host));
        sdp.push_str("s=rust2rtc\r\n");
        sdp.push_str("c=IN IP4 0.0.0.0\r\n");
        sdp.push_str("t=0 0\r\n");

        if tracks.is_empty() {
            // Default video dummy track if not yet announced
            sdp.push_str("m=video 0 RTP/AVP 96\r\n");
            sdp.push_str("a=rtpmap:96 H264/90000\r\n");
            sdp.push_str("a=control:track0\r\n");
        } else {
            for (idx, track) in tracks.iter().enumerate() {
                let kind_str = match track.kind {
                    MediaKind::Video => "video",
                    MediaKind::Audio => "audio",
                };

                sdp.push_str(&format!(
                    "m={} 0 RTP/AVP {}\r\n",
                    kind_str, track.codec.payload_type
                ));
                let rtpmap_suffix = match track.codec.channels {
                    Some(ch) if track.kind == MediaKind::Audio => format!("/{}", ch),
                    _ => String::new(),
                };
                sdp.push_str(&format!(
                    "a=rtpmap:{} {}/{}{}\r\n",
                    track.codec.payload_type, track.codec.name, track.codec.clock_rate, rtpmap_suffix
                ));

                let effective_fmtp = if let Some(ref fmtp) = track.codec.fmtp {
                    if fmtp.contains("sprop-parameter-sets") || fmtp.contains("sprop-sps") {
                        Some(fmtp.clone())
                    } else if let Some(sprop) = track.get_sprop() {
                        Some(format!("{};{}", fmtp, sprop))
                    } else {
                        Some(fmtp.clone())
                    }
                } else { track.get_sprop().map(|sprop| format!("packetization-mode=1;{}", sprop)) };

                if let Some(ref fmtp) = effective_fmtp {
                    sdp.push_str(&format!(
                        "a=fmtp:{} {}\r\n",
                        track.codec.payload_type, fmtp
                    ));
                }

                sdp.push_str(&format!("a=control:track{}\r\n", idx));
            }
        }

        sdp
    }

    pub async fn to_info(&self) -> StreamInfo {
        let tracks = self.tracks.read().await;
        let mut track_infos = Vec::new();

        let mut total_consumers = 0;
        let mut total_packets = 0;
        let mut total_bytes = 0;

        for track in tracks.iter() {
            let consumers = track.consumer_count();
            let packets = track.packets_total.load(Ordering::Relaxed);
            let bytes = track.bytes_total.load(Ordering::Relaxed);

            total_consumers += consumers;
            total_packets += packets;
            total_bytes += bytes;

            track_infos.push(TrackInfo {
                kind: track.kind,
                codec: track.codec.name.clone(),
                clock_rate: track.codec.clock_rate,
                consumers,
                packets,
                bytes,
            });
        }

        let mjpeg_consumers = {
            let guard = self.mjpeg_broadcaster.lock().unwrap();
            guard.as_ref().map(|s| s.receiver_count()).unwrap_or(0)
        };
        let mse_consumers = {
            let guard = self.mse_broadcaster.lock().unwrap();
            guard.as_ref().map(|b| b.tx.receiver_count()).unwrap_or(0)
        };
        let sip_jpeg_consumers = {
            let guard = self.sip_jpeg_broadcaster.lock().unwrap();
            guard.as_ref().map(|b| b.tx.receiver_count()).unwrap_or(0)
        };
        total_consumers += mjpeg_consumers + mse_consumers + sip_jpeg_consumers;

        let is_active = self.has_producer.load(Ordering::Relaxed)
            || mjpeg_consumers > 0
            || mse_consumers > 0
            || sip_jpeg_consumers > 0;

        StreamInfo {
            name: self.name.clone(),
            sources: self.sources.clone(),
            active: is_active,
            consumers: total_consumers,
            packets_recv: total_packets,
            bytes_recv: total_bytes,
            tracks: track_infos,
        }
    }

    /// Convert to go2rtc-compatible stream schema for Home Assistant / Frigate / advanced-camera-card
    pub async fn to_go2rtc(&self) -> Go2rtcStream {
        let tracks = self.tracks.read().await;
        let mut total_consumers = 0;
        let mut total_packets = self.packets_recv.load(Ordering::Relaxed);
        let mut total_bytes = self.bytes_recv.load(Ordering::Relaxed);
        let mut medias = Vec::new();

        for track in tracks.iter() {
            total_consumers += track.consumer_count();
            total_packets += track.packets_total.load(Ordering::Relaxed);
            total_bytes += track.bytes_total.load(Ordering::Relaxed);
            // go2rtc serializes media kind lowercase ("video"/"audio"); match it
            // exactly. Frigate parses these strings case-sensitively
            // (media.includes("audio, ...")) to detect audio features.
            let kind_str = match track.kind {
                MediaKind::Video => "video",
                MediaKind::Audio => "audio",
            };
            medias.push(format!(
                "{}, sendonly, {}/{}",
                kind_str, track.codec.name, track.codec.clock_rate
            ));
            // Frigate's speaker/unmute button (supportsAudioOutput) requires the
            // producer to report audio as "audio, recvonly" (viewer receives audio),
            // while the mic/talk button (supports2WayTalk) needs "audio, sendonly".
            // Expose both so both buttons appear; this only affects Frigate's
            // audio-feature detection, not media delivery or codec negotiation.
            if track.kind == MediaKind::Audio {
                medias.push(format!(
                    "{}, recvonly, {}/{}",
                    kind_str, track.codec.name, track.codec.clock_rate
                ));
            }
        }

        let mjpeg_consumers = {
            let guard = self.mjpeg_broadcaster.lock().unwrap();
            guard.as_ref().map(|s| s.receiver_count()).unwrap_or(0)
        };
        let mse_consumers = {
            let guard = self.mse_broadcaster.lock().unwrap();
            guard.as_ref().map(|b| b.tx.receiver_count()).unwrap_or(0)
        };
        let sip_jpeg_consumers = {
            let guard = self.sip_jpeg_broadcaster.lock().unwrap();
            guard.as_ref().map(|b| b.tx.receiver_count()).unwrap_or(0)
        };
        total_consumers += mjpeg_consumers + mse_consumers + sip_jpeg_consumers;

        let is_active = self.has_producer.load(Ordering::Relaxed)
            || !tracks.is_empty()
            || mjpeg_consumers > 0
            || mse_consumers > 0
            || sip_jpeg_consumers > 0;
        let source_url = self.sources.first().cloned().unwrap_or_else(|| "unknown".to_string());

        let mut producers = Vec::new();
        if is_active {
            producers.push(Go2rtcProducer {
                id: Some(1),
                producer_type: "RTSP active producer".to_string(),
                url: source_url,
                remote_addr: None,
                medias: medias.clone(),
                recv: total_bytes,
                recv_packets: Some(total_packets),
            });
        } else if !self.sources.is_empty() {
            producers.push(Go2rtcProducer {
                id: None,
                producer_type: "configured".to_string(),
                url: source_url,
                remote_addr: None,
                medias: vec![],
                recv: 0,
                recv_packets: Some(0),
            });
        }

        let mut consumers = Vec::new();
        if total_consumers > 0 {
            consumers.push(Go2rtcConsumer {
                id: Some(2),
                consumer_type: "WebRTC / RTSP client".to_string(),
                remote_addr: None,
                medias,
                send: Some(total_bytes),
            });
        }

        if mjpeg_consumers > 0 {
            consumers.push(Go2rtcConsumer {
                id: Some(3),
                consumer_type: "HTTP MJPEG client".to_string(),
                remote_addr: None,
                medias: vec!["video, sendonly, JPEG/90000".to_string()],
                send: None,
            });
        }

        Go2rtcStream {
            producers,
            consumers,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Go2rtcProducer {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(rename = "type")]
    pub producer_type: String,
    pub url: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_addr: Option<String>,
    pub medias: Vec<String>,
    pub recv: u64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub recv_packets: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Go2rtcConsumer {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub id: Option<u64>,
    #[serde(rename = "type")]
    pub consumer_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub remote_addr: Option<String>,
    pub medias: Vec<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub send: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Go2rtcStream {
    pub producers: Vec<Go2rtcProducer>,
    pub consumers: Vec<Go2rtcConsumer>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct TrackInfo {
    pub kind: MediaKind,
    pub codec: String,
    pub clock_rate: u32,
    pub consumers: usize,
    pub packets: u64,
    pub bytes: u64,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StreamInfo {
    pub name: String,
    pub sources: Vec<String>,
    pub active: bool,
    pub consumers: usize,
    pub packets_recv: u64,
    pub bytes_recv: u64,
    pub tracks: Vec<TrackInfo>,
}

pub struct StreamManager {
    streams: RwLock<HashMap<String, Arc<Stream>>>,
    default_gop_cache: bool,
}

impl StreamManager {
    pub fn new() -> Self {
        Self::with_default_gop_cache(true)
    }

    pub fn with_default_gop_cache(default_gop_cache: bool) -> Self {
        Self {
            streams: RwLock::new(HashMap::new()),
            default_gop_cache,
        }
    }

    pub async fn add_configured_stream(&self, name: String, sources: Vec<String>) {
        self.add_configured_stream_with_options(name, sources, 0, self.default_gop_cache).await
    }

    pub async fn add_configured_stream_with_options(
        &self,
        name: String,
        sources: Vec<String>,
        keep_warm_secs: u64,
        gop_cache: bool,
    ) {
        let mut map = self.streams.write().await;
        map.insert(
            name.clone(),
            Arc::new(Stream::with_options(name, sources, keep_warm_secs, gop_cache)),
        );
    }

    pub async fn add_configured_stream_full(
        &self,
        name: String,
        sources: Vec<String>,
        keep_warm_secs: u64,
        gop_cache: bool,
    ) {
        self.add_configured_stream_with_options(name, sources, keep_warm_secs, gop_cache).await
    }

    pub async fn get(&self, name: &str) -> Option<Arc<Stream>> {
        let map = self.streams.read().await;
        map.get(name).cloned()
    }

    pub async fn get_or_create(&self, name: &str) -> Arc<Stream> {
        let mut map = self.streams.write().await;
        if let Some(stream) = map.get(name) {
            return Arc::clone(stream);
        }
        let stream = Arc::new(Stream::with_options(
            name.to_string(),
            vec![],
            0,
            self.default_gop_cache,
        ));
        map.insert(name.to_string(), Arc::clone(&stream));
        stream
    }

    pub async fn get_all_infos(&self) -> Vec<StreamInfo> {
        let map = self.streams.read().await;
        let mut list = Vec::new();
        for stream in map.values() {
            list.push(stream.to_info().await);
        }
        list
    }

    pub async fn get_go2rtc_streams(&self) -> HashMap<String, Go2rtcStream> {
        let map = self.streams.read().await;
        let mut result = HashMap::new();
        for (name, stream) in map.iter() {
            result.insert(name.clone(), stream.to_go2rtc().await);
        }
        result
    }

    pub async fn get_go2rtc_stream(&self, name: &str) -> Option<Go2rtcStream> {
        let map = self.streams.read().await;
        if let Some(stream) = map.get(name) {
            Some(stream.to_go2rtc().await)
        } else {
            None
        }
    }

    pub async fn delete(&self, name: &str) -> bool {
        let mut map = self.streams.write().await;
        map.remove(name).is_some()
    }
}

/// Audio worker feeding `MseAudioFrame`s for the MSE fMP4 audio track.
///
/// For `AudioCodecConfig::Aac` it remuxes raw AAC access units extracted from
/// RTP (RFC 3640 AU-header or raw payload). For `AudioCodecConfig::Opus` it
/// runs `AudioTranscoder` and strips the RTP header off each Opus packet.
///
/// Samples are batched into one fMP4 fragment per `AUDIO_FRAGMENT_SAMPLES`
/// samples (or on a >500 ms timestamp gap) to bound fragment count.
async fn run_mse_audio_worker(
    stream_name: String,
    atrack: Arc<Track>,
    audio_cfg: crate::mp4::AudioCodecConfig,
    atx: broadcast::Sender<MseAudioFrame>,
    _init_segment_w: Arc<std::sync::RwLock<Option<Bytes>>>,
    mut aac_transcoder: Option<crate::audio::G711ToAacEncoder>,
) {
    use crate::core::RtpPacket;
    use crate::mp4::{AudioCodecConfig, AudioSample};

    let clock_rate = atrack.codec.clock_rate.max(1);
    let is_aac = matches!(audio_cfg, AudioCodecConfig::Aac { .. });
    let is_opus_cfg = matches!(audio_cfg, AudioCodecConfig::Opus { .. });

    let mut rx = atrack.subscribe();
    // Drain stale packets so we start at the live edge.
    while rx.try_recv().is_ok() {}

    let mut transcoder = if is_opus_cfg {
        match crate::audio::AudioTranscoder::new(&atrack.codec) {
            Ok(t) => Some(t),
            Err(e) => {
                tracing::error!(stream = %stream_name, error = %e, "MSE audio: Opus transcoder init failed");
                return;
            }
        }
    } else {
        None
    };

    // Per-fragment batching state.
    const AUDIO_FRAGMENT_SAMPLES: usize = 50; // ~1s of 20ms frames, or ~0.5s of AAC frames
    let mut pending: Vec<AudioSample> = Vec::with_capacity(AUDIO_FRAGMENT_SAMPLES);
    let mut frag_start_decode_time: u64 = 0;
    let mut frag_duration_sum: u64 = 0;
    let mut last_rtp_ts: Option<u32> = None;
    let mut seq: u32 = 1;
    let mut idle_seconds: u32 = 0;
    let mut idle_tick = tokio::time::interval_at(
        tokio::time::Instant::now() + tokio::time::Duration::from_secs(1),
        tokio::time::Duration::from_secs(1),
    );
    idle_tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

    // For AAC remux we need each sample's duration in the *audio track
    // timescale* (the mdhd timescale = codec clock_rate for AAC; for Opus the
    // OpusSampleEntry declares sample_rate but the track timescale we wrote is
    // cfg.sample_rate() = 48000).
    let track_timescale: u64 = audio_cfg.sample_rate().max(1) as u64;

    loop {
        let packet = tokio::select! {
            res = rx.recv() => match res {
                Ok(p) => p,
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(stream = %stream_name, lagged = n, "MSE audio subscriber lagged");
                    pending.clear();
                    last_rtp_ts = None;
                    continue;
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            },
            _ = idle_tick.tick() => {
                if atx.receiver_count() == 0 {
                    idle_seconds += 1;
                    if idle_seconds >= 8 {
                        info!(stream = %stream_name, "No active MSE audio consumers for 8s, stopping audio worker");
                        break;
                    }
                } else {
                    idle_seconds = 0;
                }
                // Flush a partial fragment on idle so audio isn't starved.
                if !pending.is_empty() {
                    flush_audio_fragment(&atx, &mut pending, &mut frag_start_decode_time,
                                         frag_duration_sum, track_timescale, &mut seq);
                    frag_duration_sum = 0;
                }
                continue;
            }
        };

        // Produce zero or more AudioSamples from this RTP packet.
        let mut opus_scratch: Vec<RtpPacket> = Vec::with_capacity(4);
        let samples_out: &mut Vec<AudioSample> = &mut pending;

        if let Some(tc) = transcoder.as_mut() {
            // Opus path: RTP in -> Opus RTP out -> strip header -> AudioSample
            opus_scratch.clear();
            tc.process_packet_into(&packet, &mut opus_scratch);
            for op in &opus_scratch {
                let payload = op.payload();
                if payload.is_empty() {
                    continue;
                }
                // Each Opus RTP packet = one Opus frame; duration 960 @48kHz.
                let dur = 960u32;
                samples_out.push(AudioSample {
                    duration: dur,
                    data: payload.to_vec(),
                });
                frag_duration_sum += dur as u64;
            }
        } else if let Some(tc) = aac_transcoder.as_mut() {
            // G.711 -> AAC-LC transcode: each produced access unit is 1024 samples.
            let before = samples_out.len();
            tc.process_packet_into(&packet, samples_out);
            for s in &samples_out[before..] {
                frag_duration_sum += s.duration as u64;
            }
        } else if is_aac {
            // AAC remux: extract raw AU from RFC3640 AU-header or raw payload.
            let dur = if let Some(last) = last_rtp_ts {
                let d = packet.timestamp.wrapping_sub(last);
                if d > 0 && d < clock_rate * 2 { d } else { 1024 }
            } else {
                1024
            };
            last_rtp_ts = Some(packet.timestamp);
            let frame = crate::mp4::extract_aac_frame(packet.payload());
            if frame.is_empty() {
                continue;
            }
            samples_out.push(AudioSample {
                duration: dur,
                data: frame.to_vec(),
            });
            frag_duration_sum += dur as u64;
        } else {
            continue;
        }

        // Flush fragment when we have enough samples.
        if pending.len() >= AUDIO_FRAGMENT_SAMPLES {
            flush_audio_fragment(&atx, &mut pending, &mut frag_start_decode_time,
                                 frag_duration_sum, track_timescale, &mut seq);
            frag_duration_sum = 0;
        }
    }

    // Final flush on shutdown.
    if !pending.is_empty() {
        flush_audio_fragment(&atx, &mut pending, &mut frag_start_decode_time,
                             frag_duration_sum, track_timescale, &mut seq);
    }
    info!(stream = %stream_name, "MSE audio worker terminated");
}

/// Emit one fMP4 audio fragment containing all `pending` samples, then clear.
/// `frag_duration_sum` is the total duration of the fragment in timescale units
/// (used as the per-sample duration approximation is NOT what we want — instead
/// we pass the *average* per-sample duration). For simplicity each sample in a
/// fragment gets `frag_duration_sum / count` ticks; this is exact for CBR audio.
fn flush_audio_fragment(
    atx: &broadcast::Sender<MseAudioFrame>,
    pending: &mut Vec<crate::mp4::AudioSample>,
    frag_start_decode_time: &mut u64,
    frag_duration_sum: u64,
    _track_timescale: u64,
    seq: &mut u32,
) {
    if pending.is_empty() {
        return;
    }
    let count = pending.len() as u64;
    // Per-sample duration = total / count (all samples in a fragment are equal
    // duration for both AAC-CBR and Opus-20ms).
    let per_sample = (frag_duration_sum / count).max(1) as u32;
    let data = crate::mp4::make_audio_media_segment(
        *seq,
        *frag_start_decode_time,
        per_sample,
        pending,
    );
    *seq = seq.wrapping_add(1);
    *frag_start_decode_time += frag_duration_sum;
    pending.clear();
    let _ = atx.send(MseAudioFrame {
        base_decode_time: *frag_start_decode_time - frag_duration_sum,
        sample_duration: per_sample,
        data: Bytes::from(data),
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn srcs(list: &[&str]) -> Vec<String> {
        list.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn test_select_primary_source_skips_backchannel_and_transcode_sources() {
        // doorbell-style: own internal-RTSP backchannel URL first, real camera below
        let sources = srcs(&[
            "rtsp://198.51.100.4:8554/doorbell?backchannel=1#backchannel=1",
            "onvif://admin:pass@198.51.100.42:8000",
            "ffmpeg:doorbell#audio=opus",
            "ffmpeg:doorbell#video=mjpeg#height=480#raw=-r 15 -q:v 3",
        ]);
        assert_eq!(
            select_primary_source(&sources),
            "onvif://admin:pass@198.51.100.42:8000"
        );
    }

    #[test]
    fn test_select_primary_source_falls_back_to_backchannel_marked_camera() {
        // living-style: the only real camera source is backchannel-marked
        let sources = srcs(&[
            "rtsp://192.0.2.25/ch0_0.h264#backchannel=1",
            "ffmpeg:living#audio=opus",
        ]);
        assert_eq!(
            select_primary_source(&sources),
            "rtsp://192.0.2.25/ch0_0.h264#backchannel=1"
        );
    }

    #[test]
    fn test_select_primary_source_prefers_direct_rtsp_over_multitrans() {
        let sources = srcs(&[
            "rtsp://admin:pass@192.0.2.28:554/stream1",
            "multitrans://admin:pass@192.0.2.28:554/",
            "ffmpeg:driveway#video=mjpeg#raw=-r 15 -q:v 3",
        ]);
        assert_eq!(
            select_primary_source(&sources),
            "rtsp://admin:pass@192.0.2.28:554/stream1"
        );
    }

    #[test]
    fn test_select_primary_source_tapo_skipped_when_direct_available() {
        let sources = srcs(&[
            "tapo://admin:hash@192.0.2.27",
            "rtsp://frigate:pass@192.0.2.27/stream2",
        ]);
        assert_eq!(
            select_primary_source(&sources),
            "rtsp://frigate:pass@192.0.2.27/stream2"
        );
    }

    #[tokio::test]
    async fn test_go2rtc_stream_schema() {
        let stream = Stream::new("doorbell".to_string(), vec!["rtsp://198.51.100.10/stream".to_string()]);
        let go2rtc_info = stream.to_go2rtc().await;

        let json_val = serde_json::to_value(&go2rtc_info).expect("serialize to json");
        assert!(json_val.get("producers").is_some());
        assert!(json_val.get("consumers").is_some());

        let producers = json_val.get("producers").unwrap().as_array().unwrap();
        assert_eq!(producers.len(), 1);
        assert_eq!(producers[0].get("url").unwrap(), "rtsp://198.51.100.10/stream");
    }

    #[tokio::test]
    async fn test_mjpeg_consumer_reporting() {
        let stream = Stream::new("garden".to_string(), vec!["rtsp://198.51.100.20/stream".to_string()]);
        let (tx, rx) = broadcast::channel(16);
        drop(rx); // Drop initial receiver so receiver_count is 0
        {
            let mut guard = stream.mjpeg_broadcaster.lock().unwrap();
            *guard = Some(tx.clone());
        }

        // Before any subscriber
        let info = stream.to_info().await;
        assert_eq!(info.consumers, 0);

        // Subscribe an active consumer
        let _sub = tx.subscribe();
        let info_with_consumer = stream.to_info().await;
        assert_eq!(info_with_consumer.consumers, 1);
        assert!(info_with_consumer.active);

        let go2rtc_stream = stream.to_go2rtc().await;
        assert!(go2rtc_stream.consumers.iter().any(|c| c.consumer_type == "HTTP MJPEG client"));
    }

    #[test]
    fn test_mjpeg_bytesmut_split_parsing() {
        let mut buf = bytes::BytesMut::new();
        // Leading garbage before SOI
        buf.extend_from_slice(b"GARBAGE");
        // Frame 1
        buf.extend_from_slice(&[0xFF, 0xD8, 0x01, 0x02, 0xFF, 0xD9]);
        // Inter-frame garbage
        buf.extend_from_slice(b"\r\n\r\n");
        // Frame 2
        buf.extend_from_slice(&[0xFF, 0xD8, 0x03, 0x04, 0x05, 0xFF, 0xD9]);

        let soi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD8]);
        let eoi_finder = memchr::memmem::Finder::new(&[0xFF, 0xD9]);
        let mut scan_pos: usize = 0;
        let mut frames = Vec::new();

        loop {
            if !buf.starts_with(&[0xFF, 0xD8]) {
                if let Some(soi_pos) = soi_finder.find(&buf) {
                    let _ = buf.split_to(soi_pos);
                    scan_pos = 2;
                } else {
                    break;
                }
            }
            if buf.len() < 4 {
                break;
            }
            let search_start = scan_pos.saturating_sub(1).max(2);
            if let Some(rel) = eoi_finder.find(&buf[search_start..]) {
                let eoi_end = search_start + rel + 2;
                let jpeg = buf.split_to(eoi_end).freeze();
                frames.push(jpeg);
                scan_pos = 0;
            } else {
                break;
            }
        }

        assert_eq!(frames.len(), 2);
        assert_eq!(&frames[0][..], &[0xFF, 0xD8, 0x01, 0x02, 0xFF, 0xD9]);
        assert_eq!(&frames[1][..], &[0xFF, 0xD8, 0x03, 0x04, 0x05, 0xFF, 0xD9]);
    }
}
