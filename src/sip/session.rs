#![allow(dead_code)]

use crate::backchannel::pcm::{
    g711_8k_to_l16_16k, l16_16k_to_g711_8k,
    G711Repacker,
};
use super::message::{AudioCodecKind, VideoCodecKind};
use crate::core::{MediaKind, RtpPacket};
use crate::ffmpeg::FfmpegManager;
use crate::streams::Stream;
use anyhow::{Context, Result};
use bytes::Bytes;
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::process::Child;
use tokio::sync::{watch, Mutex};
use tokio::task::JoinHandle;
use tracing::{debug, info, warn};

pub type TalkState = (Option<String>, Option<Arc<crate::backchannel::BackchannelSession>>);

/// Coordinates exclusive two-way audio (backchannel + speaker) across multiple
/// concurrent SIP call sessions on the same stream/account.
pub struct TalkArbiter {
    stream: Arc<Stream>,
    state_tx: watch::Sender<TalkState>,
    inner: Mutex<()>,
}

impl TalkArbiter {
    pub fn new(stream: Arc<Stream>) -> Self {
        let (state_tx, _) = watch::channel((None, None));
        Self {
            stream,
            state_tx,
            inner: Mutex::new(()),
        }
    }

    pub fn subscribe(&self) -> watch::Receiver<TalkState> {
        self.state_tx.subscribe()
    }

    pub fn current_owner(&self) -> Option<String> {
        self.state_tx.borrow().0.clone()
    }

    async fn ensure_backchannel(&self) -> Option<Arc<crate::backchannel::BackchannelSession>> {
        if let Some(ref existing) = self.state_tx.borrow().1 {
            return Some(Arc::clone(existing));
        }
        if !self.stream.has_backchannel() {
            return None;
        }
        match self.stream.start_backchannel().await {
            Ok(opt) => opt,
            Err(e) => {
                warn!(stream = %self.stream.name, "Could not start backchannel for stream: {}", e);
                None
            }
        }
    }

    /// Claim exclusive talk ownership if nobody currently holds it.
    pub async fn try_claim(&self, call_id: &str) -> bool {
        let _guard = self.inner.lock().await;
        if self.state_tx.borrow().0.is_some() {
            return false;
        }
        let bc = self.ensure_backchannel().await;
        self.state_tx.send_replace((Some(call_id.to_string()), bc));
        info!(stream = %self.stream.name, call_id = %call_id, "SIP panel claimed exclusive two-way audio");
        true
    }

    /// Unconditionally transfer exclusive talk ownership to `call_id`.
    pub async fn force_claim(&self, call_id: &str) {
        let _guard = self.inner.lock().await;
        let bc = self.ensure_backchannel().await;
        let prev = self.state_tx.send_replace((Some(call_id.to_string()), bc)).0;
        if prev.as_deref() != Some(call_id) {
            info!(
                stream = %self.stream.name,
                call_id = %call_id,
                previous_owner = ?prev,
                "SIP panel took over exclusive two-way audio"
            );
        }
    }

    /// Release ownership and stop camera backchannel if `call_id` is the current owner.
    pub async fn release_if_owner(&self, call_id: &str) {
        let _guard = self.inner.lock().await;
        if self.state_tx.borrow().0.as_deref() != Some(call_id) {
            return;
        }
        self.state_tx.send_replace((None, None));
        self.stream.stop_backchannel().await;
        info!(stream = %self.stream.name, call_id = %call_id, "SIP panel released exclusive two-way audio");
    }

    /// Release ownership unconditionally (e.g. when hanging up all calls on an account).
    pub async fn release_all(&self) {
        let _guard = self.inner.lock().await;
        if self.state_tx.borrow().0.is_none() && self.state_tx.borrow().1.is_none() {
            return;
        }
        self.state_tx.send_replace((None, None));
        self.stream.stop_backchannel().await;
        info!(stream = %self.stream.name, "Released all SIP two-way audio ownership");
    }
}

/// Classify an inbound RTP audio frame as `(is_non_silent, is_digital_silence)`.
///
/// `is_non_silent` triggers on live microphone signal / room tone (peak linear
/// amplitude > 96); `is_digital_silence` triggers on software-muted zero frames
/// (peak <= 16, covering PCMA `0xD5`/`0x55` at +-8, PCMU `0xFF`/`0x7F` at 0, and
/// L16 zeros).
pub fn classify_audio_frame(codec: AudioCodecKind, pt: u8, payload: &[u8]) -> (bool, bool) {
    if payload.is_empty() {
        return (false, true);
    }
    let mut peak: u16 = 0;
    match codec {
        AudioCodecKind::L16_16k => {
            for chunk in payload.chunks_exact(2) {
                let s = i16::from_be_bytes([chunk[0], chunk[1]]).unsigned_abs();
                if s > peak {
                    peak = s;
                    if peak > 96 {
                        return (true, false);
                    }
                }
            }
        }
        AudioCodecKind::Pcma | AudioCodecKind::Pcmu => {
            let is_pcma = codec == AudioCodecKind::Pcma || pt == 8;
            for &b in payload {
                let s = if is_pcma {
                    crate::backchannel::pcm::alaw_to_s16(b).unsigned_abs()
                } else {
                    crate::backchannel::pcm::ulaw_to_s16(b).unsigned_abs()
                };
                if s > peak {
                    peak = s;
                    if peak > 96 {
                        return (true, false);
                    }
                }
            }
        }
    }
    (peak > 96, peak <= 16)
}

/// Active SIP Dialog information needed to terminate or control the call
#[derive(Debug, Clone)]
pub struct SipDialog {
    pub call_id: String,
    pub peer_addr: SocketAddr,
    pub request_uri: String,
    pub local_uri: String,
    pub remote_uri: String,
    pub local_tag: String,
    pub remote_tag: Option<String>,
}

/// Active SIP Media Bridge Session for a Call
pub struct SipCallSession {
    pub call_id: String,
    pub from: String,
    pub local_audio_port: u16,
    pub local_video_port: Option<u16>,
    pub audio_codec: AudioCodecKind,
    pub audio_pt: u8,
    pub video_codec: Option<(VideoCodecKind, u8)>,
    pub last_invite_cseq: Option<u32>,
    pub dialog: Option<SipDialog>,
    audio_targets_tx: watch::Sender<(SocketAddr, Option<SocketAddr>)>,
    video_targets_tx: Option<watch::Sender<(SocketAddr, Option<SocketAddr>)>>,
    explicit_muted: Arc<AtomicBool>,
    arbiter: Arc<TalkArbiter>,
    tasks: Vec<JoinHandle<()>>,
    transcode_child: Arc<Mutex<Option<Child>>>,
    stream: Arc<Stream>,
}

impl SipCallSession {
    /// Start bidirectional RTP audio/video bridge between SIP peer and Stream
    #[allow(clippy::too_many_arguments)]
    pub async fn start(
        call_id: String,
        from: String,
        stream: Arc<Stream>,
        arbiter: Arc<TalkArbiter>,
        rtsp_port: u16,
        ffmpeg: Arc<FfmpegManager>,
        local_bind_ip: &str,
        remote_audio_addr: SocketAddr,
        alt_audio_addr: Option<SocketAddr>,
        audio_codec_kind: AudioCodecKind,
        negotiated_audio_pt: u8,
        remote_video_addr: Option<SocketAddr>,
        alt_video_addr: Option<SocketAddr>,
        negotiated_video_codec: VideoCodecKind,
        negotiated_video_pt: u8,
        initial_explicit_muted: bool,
    ) -> Result<Self> {
        let audio_socket = UdpSocket::bind("0.0.0.0:0")
            .await
            .context("Failed to bind local audio RTP socket")?;
        let audio_socket = Arc::new(audio_socket);

        let video_socket = if remote_video_addr.is_some() {
            let v_sock = UdpSocket::bind("0.0.0.0:0")
                .await
                .context("Failed to bind local video RTP socket")?;
            Some(Arc::new(v_sock))
        } else {
            None
        };

        Self::start_with_sockets(
            call_id,
            from,
            stream,
            arbiter,
            rtsp_port,
            ffmpeg,
            local_bind_ip,
            audio_socket,
            video_socket,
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
    }

    /// Start bidirectional RTP audio/video bridge using pre-bound sockets (e.g. for outbound calls)
    #[allow(clippy::too_many_arguments)]
    pub async fn start_with_sockets(
        call_id: String,
        from: String,
        stream: Arc<Stream>,
        arbiter: Arc<TalkArbiter>,
        rtsp_port: u16,
        ffmpeg: Arc<FfmpegManager>,
        _local_bind_ip: &str,
        audio_socket: Arc<UdpSocket>,
        video_socket: Option<Arc<UdpSocket>>,
        remote_audio_addr: SocketAddr,
        alt_audio_addr: Option<SocketAddr>,
        audio_codec_kind: AudioCodecKind,
        negotiated_audio_pt: u8,
        remote_video_addr: Option<SocketAddr>,
        alt_video_addr: Option<SocketAddr>,
        negotiated_video_codec: VideoCodecKind,
        negotiated_video_pt: u8,
        initial_explicit_muted: bool,
    ) -> Result<Self> {
        let local_audio_port = audio_socket.local_addr()?.port();
        let stream_video = Arc::clone(&stream);

        info!(
            call_id = %call_id,
            stream = %stream.name,
            local_audio = local_audio_port,
            remote_audio = %remote_audio_addr,
            alt_audio = ?alt_audio_addr,
            audio_codec = ?audio_codec_kind,
            audio_pt = negotiated_audio_pt,
            remote_video = ?remote_video_addr,
            alt_video = ?alt_video_addr,
            video_pt = negotiated_video_pt,
            explicit_muted = initial_explicit_muted,
            "Starting SIP call media bridge"
        );

        let mut tasks = Vec::new();
        let (audio_targets_tx, audio_targets_rx) = watch::channel((remote_audio_addr, alt_audio_addr));
        let audio_targets_tx_clone = audio_targets_tx.clone();
        let explicit_muted = Arc::new(AtomicBool::new(initial_explicit_muted));

        // Ensure stream producer starts in the background without blocking 200 OK
        let stream_init = Arc::clone(&stream);
        let ffmpeg_init = Arc::clone(&ffmpeg);
        tasks.push(tokio::spawn(async move {
            if let Err(e) = stream_init.ensure_started(rtsp_port, &ffmpeg_init).await {
                warn!(stream = %stream_init.name, "Failed to start stream producer for SIP call: {}", e);
            }
        }));

        // 1. Task: Receive audio from ESPHome/SIP peer -> Arbitrate talk ownership & feed camera backchannel
        let rx_audio_sock = Arc::clone(&audio_socket);
        let call_id_clone = call_id.clone();
        let arbiter_rx_task = Arc::clone(&arbiter);
        let arbiter_watch_rx = arbiter.subscribe();
        let explicit_muted_rx = Arc::clone(&explicit_muted);
        tasks.push(tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            let mut locked_symmetric = false;
            let mut active_streak: u8 = 0;
            let mut digital_silence_streak: u16 = 0;
            loop {
                match rx_audio_sock.recv_from(&mut buf).await {
                    Ok((len, src_addr)) => {
                        let packet_bytes = Bytes::copy_from_slice(&buf[..len]);
                        if let Some(rtp) = RtpPacket::parse(packet_bytes) {
                            if !locked_symmetric {
                                let cur = *audio_targets_tx_clone.borrow();
                                if cur.0 != src_addr || cur.1.is_some() {
                                    info!(
                                        call_id = %call_id_clone,
                                        peer_rtp = %src_addr,
                                        "Symmetric RTP locked onto peer audio address"
                                    );
                                    let _ = audio_targets_tx_clone.send((src_addr, None));
                                }
                                locked_symmetric = true;
                            }

                            if rtp.payload_type != negotiated_audio_pt {
                                continue;
                            }

                            let payload = rtp.payload();
                            if !explicit_muted_rx.load(Ordering::Relaxed) {
                                let (is_non_silent, is_digital_silence) =
                                    classify_audio_frame(audio_codec_kind, rtp.payload_type, payload);
                                let (owner_is_none, owner_is_us) = {
                                    let st = arbiter_watch_rx.borrow();
                                    (
                                        st.0.is_none(),
                                        st.0.as_deref() == Some(call_id_clone.as_str()),
                                    )
                                };

                                if is_non_silent {
                                    active_streak = active_streak.saturating_add(1);
                                    digital_silence_streak = 0;
                                    if active_streak >= 3 && owner_is_none {
                                        arbiter_rx_task.try_claim(&call_id_clone).await;
                                    }
                                } else {
                                    active_streak = 0;
                                    if is_digital_silence && owner_is_us {
                                        digital_silence_streak = digital_silence_streak.saturating_add(1);
                                        if digital_silence_streak >= 50 {
                                            arbiter_rx_task.release_if_owner(&call_id_clone).await;
                                            digital_silence_streak = 0;
                                        }
                                    } else if !is_digital_silence {
                                        digital_silence_streak = 0;
                                    }
                                }
                            } else {
                                active_streak = 0;
                                digital_silence_streak = 0;
                            }

                            let bc_opt = {
                                let st = arbiter_watch_rx.borrow();
                                if st.0.as_deref() == Some(call_id_clone.as_str()) {
                                    st.1.clone()
                                } else {
                                    None
                                }
                            };
                            if let Some(bc_session) = bc_opt {
                                if audio_codec_kind == AudioCodecKind::L16_16k {
                                    let g711_bytes = l16_16k_to_g711_8k(payload, false);
                                    let _ = bc_session.send_audio(Bytes::from(g711_bytes), true).await;
                                } else {
                                    let is_pcmu = rtp.payload_type == 0;
                                    let payload_bytes = rtp.raw.slice(rtp.payload_offset..rtp.payload_offset + rtp.payload_len);
                                    let _ = bc_session.send_audio(payload_bytes, is_pcmu).await;
                                }
                            }
                        }
                    }
                    Err(e) => {
                        debug!(call_id = %call_id_clone, "Audio RTP receive loop ended: {}", e);
                        break;
                    }
                }
            }
        }));

        // 2. Task: Subscribe to camera audio track and buffer decoded/transcoded audio bytes
        let pcm_queue: Arc<Mutex<VecDeque<u8>>> = Arc::new(Mutex::new(VecDeque::with_capacity(8192)));
        let pcm_queue_prod = Arc::clone(&pcm_queue);
        let stream_tx = Arc::clone(&stream);
        let call_id_audio = call_id.clone();
        tasks.push(tokio::spawn(async move {
            let audio_track = stream_tx
                .wait_for_track(Duration::from_secs(8), |t| t.kind == MediaKind::Audio)
                .await;
            if let Some(audio_track) = audio_track {
                info!(
                    call_id = %call_id_audio,
                    stream = %stream_tx.name,
                    codec = %audio_track.codec.name,
                    pt = audio_track.codec.payload_type,
                    "Attached camera audio track to SIP call"
                );
                let track_is_pcma = audio_track.codec.payload_type == 8
                    || audio_track.codec.name.eq_ignore_ascii_case("PCMA");
                let mut audio_decoder = crate::audio::CameraAudioDecoder::new(&audio_track.codec).ok();

                let mut sub = audio_track.subscribe();
                while let Ok(packet) = sub.recv().await {
                    let payload = packet.payload();
                    if payload.is_empty() {
                        continue;
                    }
                    if audio_codec_kind == AudioCodecKind::L16_16k {
                        let l16_bytes = if let Some(decoder) = &mut audio_decoder {
                            decoder.decode_to_l16_16k(payload)
                        } else {
                            g711_8k_to_l16_16k(payload, track_is_pcma)
                        };
                        if !l16_bytes.is_empty() {
                            let mut q = pcm_queue_prod.lock().await;
                            if q.len() > 12800 {
                                let drop_len = q.len() - 6400;
                                q.drain(..drop_len);
                            }
                            q.extend(l16_bytes);
                        }
                    } else if let Some(decoder) = &mut audio_decoder {
                        let target_is_pcmu = negotiated_audio_pt == 0;
                        let g711_chunk = decoder.decode_to_g711(payload, target_is_pcmu);
                        if !g711_chunk.is_empty() {
                            let mut q = pcm_queue_prod.lock().await;
                            // Cap queue at ~400ms (3200 bytes) to keep latency low
                            if q.len() > 3200 {
                                let drop_len = q.len() - 1600;
                                q.drain(..drop_len);
                            }
                            q.extend(g711_chunk);
                        }
                    }
                }
            } else {
                warn!(
                    call_id = %call_id_audio,
                    stream = %stream_tx.name,
                    "No audio track found on stream after 8s; sending comfort silence"
                );
            }
        }));

        // 2b. Task: Paced RTP transmitter to SIP peer (10ms for L16, 20ms for G.711)
        let tx_audio_sock = Arc::clone(&audio_socket);
        let arbiter_tx_rx = arbiter.subscribe();
        let call_id_audio_tx = call_id.clone();
        tasks.push(tokio::spawn(async move {
            let (frame_size, step, ptime_ms) = if audio_codec_kind == AudioCodecKind::L16_16k {
                (320usize, 160u32, 10u64)
            } else {
                (160usize, 160u32, 20u64)
            };
            let mut repacker = G711Repacker::new_with_step(frame_size, step, negotiated_audio_pt, 0x52544301);
            let silence_byte = if audio_codec_kind == AudioCodecKind::L16_16k {
                0x00u8
            } else if negotiated_audio_pt == 8 {
                0xd5u8
            } else {
                0xffu8
            };
            let mut frame_buf = vec![silence_byte; frame_size];
            let mut ticker = tokio::time::interval(Duration::from_millis(ptime_ms));
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

            loop {
                ticker.tick().await;

                let allow_audio = {
                    let st = arbiter_tx_rx.borrow();
                    match st.0.as_deref() {
                        None => true,
                        Some(owner) => owner == call_id_audio_tx.as_str(),
                    }
                };

                let has_audio = if allow_audio {
                    let mut q = pcm_queue.lock().await;
                    if q.len() >= frame_size {
                        let (s1, s2) = q.as_slices();
                        let n1 = s1.len().min(frame_size);
                        frame_buf[..n1].copy_from_slice(&s1[..n1]);
                        if n1 < frame_size {
                            let rem = frame_size - n1;
                            frame_buf[n1..].copy_from_slice(&s2[..rem]);
                        }
                        q.drain(..frame_size);
                        true
                    } else {
                        false
                    }
                } else {
                    let mut q = pcm_queue.lock().await;
                    if !q.is_empty() {
                        q.clear();
                    }
                    false
                };
                if !has_audio {
                    frame_buf.fill(silence_byte);
                }

                let packets = repacker.push_payload(&frame_buf);
                let (primary, alt) = *audio_targets_rx.borrow();
                for pkt in packets {
                    if let Err(e) = tx_audio_sock.send_to(&pkt, primary).await {
                        debug!("Error forwarding audio to primary SIP peer {}: {}", primary, e);
                    }
                    if let Some(alt_addr) = alt
                        && alt_addr != primary {
                            let _ = tx_audio_sock.send_to(&pkt, alt_addr).await;
                        }
                }
            }
        }));

        // 3. Task: Send doorbell camera video (H.264 or RFC 2435 JPEG) -> ESPHome / HA Softphone
        let mut local_video_port = None;
        let mut video_codec_out = None;
        let mut video_targets_tx_opt = None;
        let transcode_child: Arc<Mutex<Option<Child>>> = Arc::new(Mutex::new(None));
        if let (Some(remote_video), Some(video_socket)) = (remote_video_addr, video_socket) {
            let v_port = video_socket.local_addr()?.port();
            local_video_port = Some(v_port);
            video_codec_out = Some((negotiated_video_codec, negotiated_video_pt));

            info!(
                call_id = %call_id,
                stream = %stream.name,
                local_video_port = v_port,
                remote_video = %remote_video,
                alt_video = ?alt_video_addr,
                codec = ?negotiated_video_codec,
                video_pt = negotiated_video_pt,
                "Initializing SIP video forwarder"
            );

            let stream_video = Arc::clone(&stream_video);
            let call_id_video = call_id.clone();
            let (video_targets_tx, video_targets_rx) = watch::channel((remote_video, alt_video_addr));
            video_targets_tx_opt = Some(video_targets_tx.clone());

            // Listen for peer RTCP / video packets on video_socket to lock symmetric RTP
            let rx_video_sock = Arc::clone(&video_socket);
            let call_id_vrx = call_id.clone();
            tasks.push(tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let mut locked_symmetric = false;
                loop {
                    match rx_video_sock.recv_from(&mut buf).await {
                        Ok((_, src_addr)) => {
                            if !locked_symmetric {
                                let cur = *video_targets_tx.borrow();
                                if cur.0 != src_addr || cur.1.is_some() {
                                    info!(
                                        call_id = %call_id_vrx,
                                        peer_video_rtp = %src_addr,
                                        "Symmetric RTP locked onto peer video address"
                                    );
                                    let _ = video_targets_tx.send((src_addr, None));
                                }
                                locked_symmetric = true;
                            }
                        }
                        Err(_) => break,
                    }
                }
            }));

            match negotiated_video_codec {
                VideoCodecKind::H264 => {
                    let ffmpeg_video = Arc::clone(&ffmpeg);
                    let transcode_child_clone = Arc::clone(&transcode_child);
                    let tx_v_targets_fallback = video_targets_rx.clone();
                    let tx_v_targets = video_targets_rx;
                    let tx_video_sock = Arc::clone(&video_socket);

                    tasks.push(tokio::spawn(async move {
                        let any_video = stream_video
                            .wait_for_track(Duration::from_secs(3), |t| t.kind == MediaKind::Video)
                            .await;
                        let video_track = any_video.filter(|t| t.codec.name.eq_ignore_ascii_case("H264"));
                        if let Some(video_track) = video_track {
                            info!(
                                call_id = %call_id_video,
                                stream = %stream_video.name,
                                codec = %video_track.codec.name,
                                source_pt = video_track.codec.payload_type,
                                negotiated_pt = negotiated_video_pt,
                                remote_video = %remote_video,
                                "Attached camera video track (H.264) to SIP call - streaming RTP"
                            );

                            let mut param_set_payload = video_track
                                .codec
                                .fmtp
                                .as_ref()
                                .and_then(|f| crate::webrtc::extract_h264_sps_pps(f))
                                .map(|(sps, pps)| crate::webrtc::build_h264_stap_a(&sps, &pps))
                                .or_else(|| {
                                    let (sps, pps) = video_track.get_h264_sps_pps();
                                    match (sps, pps) {
                                        (Some(sps), Some(pps)) => Some(crate::webrtc::build_h264_stap_a(&sps, &pps)),
                                        _ => None,
                                    }
                                });

                            let mut sub = video_track.subscribe();
                            while sub.try_recv().is_ok() {}
                            let mut initial_packets = std::collections::VecDeque::from(video_track.get_keyframe_packets());
                            let mut pkt_count = 0u64;
                            let out_ssrc = 0x52544302u32;
                            let mut out_seq: u16 = (uuid::Uuid::new_v4().as_u128() & 0xFFFF) as u16;
                            let mut sent_first_keyframe = false;
                            let mut last_was_param_set = false;

                            loop {
                                let packet = if let Some(p) = initial_packets.pop_front() {
                                    p
                                } else {
                                    match sub.recv().await {
                                        Ok(p) => p,
                                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                            debug!("Video forwarder lagged by {} packets - resuming", n);
                                            continue;
                                        }
                                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                            break;
                                        }
                                    }
                                };

                                let payload_slice = if packet.payload_offset + packet.payload_len <= packet.raw.len() {
                                    &packet.raw[packet.payload_offset..packet.payload_offset + packet.payload_len]
                                } else {
                                    continue;
                                };

                                let (is_keyframe, is_param_set) = crate::webrtc::is_keyframe_or_param_set(false, payload_slice);

                                // Dynamically cache STAP-A parameter sets if seen in stream
                                if is_param_set && !payload_slice.is_empty() && (payload_slice[0] & 0x1F) == 24 {
                                    param_set_payload = Some(payload_slice.to_vec());
                                }

                                // Do not forward P-frames before we have sent the initial keyframe / SPS/PPS
                                if !sent_first_keyframe {
                                    if !is_keyframe && !is_param_set {
                                        continue;
                                    }
                                    sent_first_keyframe = true;
                                }

                                // Before keyframes, inject the parameter sets packet (STAP-A) if not immediately preceded by parameter sets
                                if is_keyframe && !last_was_param_set
                                    && let Some(ref ps_bytes) = param_set_payload {
                                        let mut stap_rtp = Vec::with_capacity(12 + ps_bytes.len());
                                        stap_rtp.push(0x80); // V=2
                                        stap_rtp.push(negotiated_video_pt & 0x7F); // M=0 (parameter sets packet)
                                        stap_rtp.extend_from_slice(&out_seq.to_be_bytes());
                                        out_seq = out_seq.wrapping_add(1);
                                        stap_rtp.extend_from_slice(&packet.timestamp.to_be_bytes());
                                        stap_rtp.extend_from_slice(&out_ssrc.to_be_bytes());
                                        stap_rtp.extend_from_slice(ps_bytes);

                                        let (primary, alt) = *tx_v_targets.borrow();
                                        let _ = video_socket.send_to(&stap_rtp, primary).await;
                                        if let Some(alt_addr) = alt
                                            && alt_addr != primary {
                                                let _ = video_socket.send_to(&stap_rtp, alt_addr).await;
                                            }
                                        pkt_count += 1;
                                        info!(call_id = %call_id_video, "Injected H.264 SPS/PPS STAP-A packet before keyframe into SIP video stream");
                                    }

                                last_was_param_set = is_param_set;

                                let raw_len = packet.raw.len();
                                let mut send_buf = [0u8; 2048];
                                let mut heap_fallback;
                                let to_send: &[u8] = if raw_len <= send_buf.len() {
                                    send_buf[..raw_len].copy_from_slice(&packet.raw);
                                    if raw_len >= 12 {
                                        if negotiated_video_pt != 0 {
                                            send_buf[1] = (send_buf[1] & 0x80) | (negotiated_video_pt & 0x7F);
                                        }
                                        send_buf[2..4].copy_from_slice(&out_seq.to_be_bytes());
                                        out_seq = out_seq.wrapping_add(1);
                                        send_buf[8..12].copy_from_slice(&out_ssrc.to_be_bytes());
                                    }
                                    &send_buf[..raw_len]
                                } else {
                                    heap_fallback = packet.raw.to_vec();
                                    if heap_fallback.len() >= 12 {
                                        if negotiated_video_pt != 0 {
                                            heap_fallback[1] = (heap_fallback[1] & 0x80) | (negotiated_video_pt & 0x7F);
                                        }
                                        heap_fallback[2..4].copy_from_slice(&out_seq.to_be_bytes());
                                        out_seq = out_seq.wrapping_add(1);
                                        heap_fallback[8..12].copy_from_slice(&out_ssrc.to_be_bytes());
                                    }
                                    &heap_fallback
                                };

                                let (primary, alt) = *tx_v_targets.borrow();
                                if let Err(e) = video_socket.send_to(to_send, primary).await {
                                    debug!("Error forwarding video to SIP peer: {}", e);
                                    break;
                                }
                                if let Some(alt_addr) = alt
                                    && alt_addr != primary {
                                        let _ = video_socket.send_to(to_send, alt_addr).await;
                                    }
                                pkt_count += 1;
                                if pkt_count == 1 || pkt_count.is_multiple_of(300) {
                                    info!(
                                        call_id = %call_id_video,
                                        packets_sent = pkt_count,
                                        target = %primary,
                                        "Actively streaming video RTP to SIP peer"
                                    );
                                }
                            }
                        } else {
                            let (primary_target, _) = *tx_v_targets_fallback.borrow();
                            info!(
                                call_id = %call_id_video,
                                stream = %stream_video.name,
                                target = %primary_target,
                                "No native H.264 track found; starting FFmpeg H.264 transcode for SIP video"
                            );

                            let internal_sock = match UdpSocket::bind("127.0.0.1:0").await {
                                Ok(s) => s,
                                Err(e) => {
                                    warn!(call_id = %call_id_video, "Failed to bind loopback socket for FFmpeg RTP transcode: {}", e);
                                    return;
                                }
                            };
                            let internal_port = match internal_sock.local_addr() {
                                Ok(a) => a.port(),
                                Err(e) => {
                                    warn!(call_id = %call_id_video, "Failed to get loopback port: {}", e);
                                    return;
                                }
                            };

                            let rtsp_url = format!("rtsp://127.0.0.1:{}/{}", rtsp_port, stream_video.name);
                            let h264_args = ffmpeg_video.sip_h264_encoder_args();
                            let mut transcode_args = vec![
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
                                rtsp_url,
                                "-an".to_string(),
                            ];
                            transcode_args.extend(h264_args);
                            transcode_args.extend([
                                "-payload_type".to_string(),
                                negotiated_video_pt.to_string(),
                                "-ssrc".to_string(),
                                "1381254914".to_string(),
                                "-f".to_string(),
                                "rtp".to_string(),
                                format!("rtp://127.0.0.1:{}", internal_port),
                            ]);

                            match ffmpeg_video.spawn_stdout_process(&transcode_args) {
                                Ok(c) => {
                                    *transcode_child_clone.lock().await = Some(c);
                                    info!(call_id = %call_id_video, "FFmpeg H.264 transcode process started for SIP call");
                                }
                                Err(e) => {
                                    warn!(call_id = %call_id_video, "Failed to spawn FFmpeg H.264 transcode: {}", e);
                                    return;
                                }
                            }

                            let mut buf = [0u8; 2048];
                            let mut pkt_count = 0u64;
                            loop {
                                match internal_sock.recv_from(&mut buf).await {
                                    Ok((len, _)) => {
                                        let (primary, alt) = *tx_v_targets_fallback.borrow();
                                        let packet = &buf[..len];
                                        if let Err(e) = tx_video_sock.send_to(packet, primary).await {
                                            debug!("Error forwarding transcoded H.264 video to SIP peer: {}", e);
                                            break;
                                        }
                                        if let Some(alt_addr) = alt
                                            && alt_addr != primary {
                                                let _ = tx_video_sock.send_to(packet, alt_addr).await;
                                            }
                                        pkt_count += 1;
                                        if pkt_count == 1 || pkt_count.is_multiple_of(300) {
                                            info!(
                                                call_id = %call_id_video,
                                                packets_sent = pkt_count,
                                                target = %primary,
                                                "Transcoded H.264 video RTP actively streaming to SIP peer"
                                            );
                                        }
                                    }
                                    Err(_) => break,
                                }
                            }
                        }
                    }));
                }
                VideoCodecKind::Jpeg => {
                    let ffmpeg_video = Arc::clone(&ffmpeg);
                    let tx_v_targets = video_targets_rx;

                    tasks.push(tokio::spawn(async move {
                        let video_track = stream_video
                            .wait_for_track(Duration::from_secs(8), |t| t.kind == MediaKind::Video)
                            .await;

                        if video_track.is_none() {
                            warn!(
                                call_id = %call_id_video,
                                stream = %stream_video.name,
                                "No video track found on stream after 8s for SIP JPEG transcode"
                            );
                            return;
                        }

                        let Some((broadcaster, mut jpeg_rx)) =
                            stream_video.get_or_create_sip_jpeg_broadcaster(rtsp_port, &ffmpeg_video)
                        else {
                            warn!(
                                call_id = %call_id_video,
                                stream = %stream_video.name,
                                "Failed to start/attach shared SIP JPEG broadcaster"
                            );
                            return;
                        };

                        info!(
                            call_id = %call_id_video,
                            stream = %stream_video.name,
                            remote_video = %remote_video,
                            "Attached to shared baseline MJPEG broadcaster for RFC 2435 SIP video"
                        );

                        let mut rtp_bufs: Vec<Vec<u8>> = Vec::with_capacity(32);
                        let mut pkt_count = 0u64;
                        let mut out_seq: u16 = (uuid::Uuid::new_v4().as_u128() & 0xFFFF) as u16;
                        let out_ssrc = 0x52544302u32;
                        let base_timestamp: u32 = (uuid::Uuid::new_v4().as_u128() & 0xFFFFFFFF) as u32;
                        let start_time = tokio::time::Instant::now();

                        // Send most recent cached JPEG immediately so newly joined panels display video right away
                        let cached_first = broadcaster.last_frame.read().unwrap().clone();
                        if let Some(jpeg_frame) = cached_first {
                            let timestamp = base_timestamp.wrapping_add((start_time.elapsed().as_micros() * 9 / 100) as u32);
                            if let Some(frame_pkts) = crate::sip::rfc2435::packetize_jpeg_rtp_into(
                                &jpeg_frame,
                                &mut out_seq,
                                timestamp,
                                out_ssrc,
                                1200,
                                &mut rtp_bufs,
                            ) {
                                let (primary, alt) = *tx_v_targets.borrow();
                                for pkt in &rtp_bufs[..frame_pkts] {
                                    if video_socket.send_to(pkt, primary).await.is_err() {
                                        break;
                                    }
                                    if let Some(alt_addr) = alt
                                        && alt_addr != primary {
                                            let _ = video_socket.send_to(pkt, alt_addr).await;
                                        }
                                    pkt_count += 1;
                                }
                            }
                        }

                        loop {
                            let jpeg_frame = match jpeg_rx.recv().await {
                                Ok(frame) => frame,
                                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                    debug!(call_id = %call_id_video, dropped = n, "SIP JPEG receiver lagged; skipping to latest live frame");
                                    continue;
                                }
                                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
                            };

                            let timestamp = base_timestamp.wrapping_add((start_time.elapsed().as_micros() * 9 / 100) as u32);
                            if let Some(frame_pkts) = crate::sip::rfc2435::packetize_jpeg_rtp_into(
                                &jpeg_frame,
                                &mut out_seq,
                                timestamp,
                                out_ssrc,
                                1200,
                                &mut rtp_bufs,
                            ) {
                                let (primary, alt) = *tx_v_targets.borrow();
                                let mut send_err = false;
                                for pkt in &rtp_bufs[..frame_pkts] {
                                    if let Err(e) = video_socket.send_to(pkt, primary).await {
                                        debug!("Error forwarding RFC 2435 JPEG RTP: {}", e);
                                        send_err = true;
                                        break;
                                    }
                                    if let Some(alt_addr) = alt
                                        && alt_addr != primary {
                                            let _ = video_socket.send_to(pkt, alt_addr).await;
                                        }
                                    pkt_count += 1;
                                }
                                if send_err {
                                    break;
                                }
                                if pkt_count == 1 || pkt_count.is_multiple_of(300) {
                                    info!(
                                        call_id = %call_id_video,
                                        packets_sent = pkt_count,
                                        target = %primary,
                                        "Actively streaming RFC 2435 JPEG RTP to SIP peer"
                                    );
                                }
                            }
                        }
                    }));
                }
            }
        } else {
            info!(
                call_id = %call_id,
                stream = %stream.name,
                "No remote video port negotiated - audio-only SIP call"
            );
        }

        Ok(Self {
            call_id,
            from,
            local_audio_port,
            local_video_port,
            audio_codec: audio_codec_kind,
            audio_pt: negotiated_audio_pt,
            video_codec: video_codec_out,
            last_invite_cseq: None,
            dialog: None,
            audio_targets_tx,
            video_targets_tx: video_targets_tx_opt,
            explicit_muted,
            arbiter,
            tasks,
            transcode_child,
            stream,
        })
    }

    /// Set dialog metadata for outbound BYE signaling
    pub fn set_dialog(&mut self, dialog: SipDialog) {
        self.dialog = Some(dialog);
    }

    /// Update remote RTP targets (e.g. after an in-dialog re-INVITE)
    pub fn update_remote_targets(
        &self,
        audio: (SocketAddr, Option<SocketAddr>),
        video: Option<(SocketAddr, Option<SocketAddr>)>,
    ) {
        let _ = self.audio_targets_tx.send(audio);
        if let (Some(tx), Some(v_targets)) = (&self.video_targets_tx, video) {
            let _ = tx.send(v_targets);
        }
    }

    /// Update whether the peer explicitly muted its upstream audio via SDP direction
    pub fn set_explicit_muted(&self, muted: bool) {
        self.explicit_muted.store(muted, Ordering::Relaxed);
    }

    /// Stop the call session and release talk ownership if this session holds it
    pub async fn stop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        let mut child = self.transcode_child.lock().await;
        if let Some(mut c) = child.take() {
            let _ = c.kill().await;
        }
        self.arbiter.release_if_owner(&self.call_id).await;
        info!(call_id = %self.call_id, "SIP call media bridge stopped");
    }
}

impl Drop for SipCallSession {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        if let Ok(mut child) = self.transcode_child.try_lock()
            && let Some(mut c) = child.take() {
                let _ = c.start_kill();
            }
    }
}

#[allow(dead_code)]
fn find_marker(buf: &[u8], marker: &[u8; 2]) -> Option<usize> {
    memchr::memmem::find(buf, marker)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_classify_audio_frame_silence_and_active() {
        // Software-muted G.711 A-law (0xD5) and Mu-law (0xFF) and L16 (0x0000)
        assert_eq!(classify_audio_frame(AudioCodecKind::Pcma, 8, &[0xD5; 160]), (false, true));
        assert_eq!(classify_audio_frame(AudioCodecKind::Pcmu, 0, &[0xFF; 160]), (false, true));
        assert_eq!(classify_audio_frame(AudioCodecKind::L16_16k, 96, &[0x00; 320]), (false, true));

        // Active speech / mic sample well above threshold (>96)
        let active_pcma_byte = crate::backchannel::pcm::s16_to_alaw(1200);
        assert_eq!(classify_audio_frame(AudioCodecKind::Pcma, 8, &[active_pcma_byte; 160]), (true, false));

        let active_pcmu_byte = crate::backchannel::pcm::s16_to_ulaw(-1200);
        assert_eq!(classify_audio_frame(AudioCodecKind::Pcmu, 0, &[active_pcmu_byte; 160]), (true, false));

        let mut l16_active = [0u8; 320];
        l16_active[10..12].copy_from_slice(&800i16.to_be_bytes());
        assert_eq!(classify_audio_frame(AudioCodecKind::L16_16k, 96, &l16_active), (true, false));
    }

    #[tokio::test]
    async fn test_talk_arbiter_claim_takeover_and_release() {
        let stream = Arc::new(Stream::new(
            "doorbell_test".to_string(),
            vec!["rtsp://127.0.0.1:8554/doorbell_test".to_string()],
        ));
        let arbiter = TalkArbiter::new(stream);
        assert_eq!(arbiter.current_owner(), None);

        // Panel A claims talk; Panel B try_claim fails without stealing
        assert!(arbiter.try_claim("call-panel-a").await);
        assert_eq!(arbiter.current_owner().as_deref(), Some("call-panel-a"));
        assert!(!arbiter.try_claim("call-panel-b").await);
        assert_eq!(arbiter.current_owner().as_deref(), Some("call-panel-a"));

        // Non-owner releasing does not disturb Panel A
        arbiter.release_if_owner("call-panel-b").await;
        assert_eq!(arbiter.current_owner().as_deref(), Some("call-panel-a"));

        // Panel B explicitly takes over via force_claim
        arbiter.force_claim("call-panel-b").await;
        assert_eq!(arbiter.current_owner().as_deref(), Some("call-panel-b"));

        // Releasing Panel A is now a no-op; releasing Panel B clears owner
        arbiter.release_if_owner("call-panel-a").await;
        assert_eq!(arbiter.current_owner().as_deref(), Some("call-panel-b"));
        arbiter.release_if_owner("call-panel-b").await;
        assert_eq!(arbiter.current_owner(), None);
    }
}
