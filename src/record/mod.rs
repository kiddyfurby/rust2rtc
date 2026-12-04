#![allow(dead_code)]

use crate::core::MediaKind;
use crate::ffmpeg::FfmpegManager;
use crate::mp4::{
    parse_h264_sps_dimensions, parse_h265_sps, write_standalone_mp4, AudioCodecConfig,
    AudioSample, H264RtpDepacketizer, H265RtpDepacketizer, VideoCodecConfig, VideoSample,
};
use crate::streams::Stream;
use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::watch;
use tracing::{error, info, warn};

struct SegmentRecorder {
    pub stream_name: String,
    pub stream: Arc<Stream>,
    pub output_dir: PathBuf,
    pub segment_duration: u32,
    pub rtsp_port: u16,
    pub ffmpeg: Arc<FfmpegManager>,
    /// Shared sender to the single global writer task (see `spawn_segment_writer`).
    seg_tx: tokio::sync::mpsc::Sender<SegmentJob>,
}

struct ActiveSegment {
    start_utc: chrono::DateTime<chrono::Utc>,
    start_instant: tokio::time::Instant,
    last_rtp_ts: u32,
    samples: Vec<VideoSample>,
}

struct SegmentJob {
    stream_name: String,
    output_dir: PathBuf,
    start_utc: chrono::DateTime<chrono::Utc>,
    elapsed: std::time::Duration,
    codec_config: VideoCodecConfig,
    samples: Vec<VideoSample>,
    audio: Option<(AudioCodecConfig, Vec<AudioSample>)>,
}

/// Capacity of the single global segment-writer queue.
///
/// This bounds queued segments across ALL recorders (~5 MB each at 4 Mbps /
/// 10 s), not per-recorder: when the disk falls behind, whichever recorder
/// hits the full queue first blocks there (see `SEGMENT_QUEUE_BLOCK_WARN`).
const SEGMENT_QUEUE_CAPACITY: usize = 16;

/// Warn when queueing a finished segment blocks longer than this.
///
/// Backpressure blocks the recorder loop at `send`, which stops consuming the
/// video broadcast until the queue drains — packets lag and recording gaps
/// appear (see the `Lagged` branch below). Without this warning that failure
/// mode is silent.
const SEGMENT_QUEUE_BLOCK_WARN: std::time::Duration = std::time::Duration::from_secs(5);

/// Spawn the single writer task shared by ALL recorders and return a sender.
///
/// Every recorder queues finished segments here, so disk access is serialized
/// globally: one segment file is written at a time instead of N recorders
/// interleaving writes on the same device. The returned sender is a spare
/// kept alive by the caller (`RecordManager`) so the channel never closes
/// while the manager lives — recorders come and go via `start`/`stop` and
/// the writer idles on an empty queue in between.
fn spawn_segment_writer() -> tokio::sync::mpsc::Sender<SegmentJob> {
    let (seg_tx, mut seg_rx) = tokio::sync::mpsc::channel::<SegmentJob>(SEGMENT_QUEUE_CAPACITY);
    tokio::spawn(async move {
        while let Some(job) = seg_rx.recv().await {
            tokio::task::spawn_blocking(move || {
                use std::io::Write;
                let date_str = job.start_utc.format("%Y%m%d%H%M%S+0000").to_string();
                let target_file = job.output_dir.join(format!("{}@{}.mp4", job.stream_name, date_str));
                let tmp_file = job.output_dir.join(format!(".{}@{}.mp4.tmp", job.stream_name, date_str));
                let write_res = std::fs::File::create(&tmp_file).and_then(|file| {
                    let mut writer = std::io::BufWriter::with_capacity(262144, file);
                    let bytes = write_standalone_mp4(
                        &mut writer,
                        &job.codec_config,
                        &job.samples,
                        job.audio
                            .as_ref()
                            .map(|(c, s)| (c, s.as_slice())),
                    )?;
                    writer.flush()?;
                    Ok(bytes)
                });
                let written_bytes = match write_res {
                    Ok(b) => b,
                    Err(e) => {
                        error!(stream = %job.stream_name, error = %e, "Failed to write MP4 segment tmp file");
                        return;
                    }
                };
                if let Err(e) = std::fs::rename(&tmp_file, &target_file) {
                    error!(stream = %job.stream_name, error = %e, "Failed to atomically rename MP4 segment");
                } else {
                    info!(
                        stream = %job.stream_name,
                        path = %target_file.display(),
                        bytes = written_bytes,
                        samples = job.samples.len(),
                        duration = ?job.elapsed,
                        "Saved MP4 segment for Frigate cache"
                    );
                }
            })
            .await
            .ok();
        }
    });
    seg_tx
}

impl SegmentRecorder {
    fn new(
        stream_name: String,
        stream: Arc<Stream>,
        output_dir: PathBuf,
        segment_duration: u32,
        rtsp_port: u16,
        ffmpeg: Arc<FfmpegManager>,
        seg_tx: tokio::sync::mpsc::Sender<SegmentJob>,
    ) -> Self {
        Self {
            stream_name,
            stream,
            output_dir,
            segment_duration,
            rtsp_port,
            ffmpeg,
            seg_tx,
        }
    }

    async fn run(self: Arc<Self>, mut stop_rx: Option<watch::Receiver<bool>>) {
        info!(
            stream = %self.stream_name,
            dir = %self.output_dir.display(),
            duration = self.segment_duration,
            "Starting in-process MP4 segment recorder"
        );

        let _ = tokio::fs::create_dir_all(&self.output_dir).await;

        // Finished segments are queued to the single global writer task shared
        // by all recorders, so disk writes are serialized across streams
        // instead of interleaved. The manager keeps the channel alive.
        let seg_tx = self.seg_tx.clone();

        loop {
            if let Some(ref rx) = stop_rx
                && *rx.borrow() {
                    info!(stream = %self.stream_name, "Stop signal active; terminating recorder");
                    return;
                }

            // 1. Ensure producer is running
            if let Err(e) = self.stream.ensure_started(self.rtsp_port, &self.ffmpeg).await {
                warn!(stream = %self.stream_name, error = %e, "Failed to start stream producer; retrying in 3s");
                tokio::time::sleep(tokio::time::Duration::from_secs(3)).await;
                continue;
            }

            // 2. Discover video track
            let video_track = self
                .stream
                .wait_for_track(tokio::time::Duration::from_secs(15), |t| t.kind == MediaKind::Video)
                .await;

            let video_track = match video_track {
                Some(t) => t,
                None => {
                    warn!(stream = %self.stream_name, "No video track available; retrying in 5s");
                    tokio::time::sleep(tokio::time::Duration::from_secs(5)).await;
                    continue;
                }
            };

            let is_hevc = video_track.codec.name.eq_ignore_ascii_case("H265")
                || video_track.codec.name.eq_ignore_ascii_case("HEVC");

            info!(
                stream = %self.stream_name,
                codec = %video_track.codec.name,
                "Recorder subscribed to video track"
            );

            let mut rx = video_track.subscribe();
            let mut h264_depack = (!is_hevc).then(H264RtpDepacketizer::new);
            let mut h265_depack = is_hevc.then(H265RtpDepacketizer::new);

            // Pre-seed parameter sets if already cached in track
            let initial_params = video_track.get_param_sets_data();
            if let Some(ref mut depack) = h265_depack {
                if let Some(ref vps) = initial_params.h265_vps {
                    depack.vps = Some(vps.clone());
                }
                if let Some(ref sps) = initial_params.h265_sps {
                    depack.sps = Some(sps.clone());
                }
                if let Some(ref pps) = initial_params.h265_pps {
                    depack.pps = Some(pps.clone());
                }
            }
            if let Some(ref mut depack) = h264_depack {
                if let Some(ref sps) = initial_params.h264_sps {
                    depack.sps = Some(sps.clone());
                }
                if let Some(ref pps) = initial_params.h264_pps {
                    depack.pps = Some(pps.clone());
                }
            }

            struct CachedH265Cfg {
                vps: Vec<u8>,
                sps: Vec<u8>,
                pps: Vec<u8>,
                cfg: VideoCodecConfig,
            }
            let mut current_segment: Option<ActiveSegment> = None;
            let mut cached_h264_cfg: Option<(Vec<u8>, Vec<u8>, VideoCodecConfig)> = None;
            let mut cached_h265_cfg: Option<CachedH265Cfg> = None;

            // Audio capture: subscribe to the audio track (if any) and accumulate
            // AudioSamples in a shared buffer that we drain at segment cut time.
            let audio_capture: Option<Arc<tokio::sync::Mutex<AudioCaptureBuf>>> = {
                let audio_track = self
                    .stream
                    .get_tracks()
                    .await
                    .into_iter()
                    .find(|t| t.kind == MediaKind::Audio);
                if let Some(at) = audio_track {
                    let buf = Arc::new(tokio::sync::Mutex::new(AudioCaptureBuf::new(at.codec.clone())));
                    let buf_clone = Arc::clone(&buf);
                    let stream_name = self.stream_name.clone();
                    tokio::spawn(async move {
                        run_audio_capture(stream_name, at, buf_clone).await;
                    });
                    Some(buf)
                } else {
                    None
                }
            };

            loop {
                let packet = tokio::select! {
                    stop_signal = async {
                        if let Some(ref mut rx) = stop_rx {
                            while rx.changed().await.is_ok() {
                                if *rx.borrow() {
                                    return true;
                                }
                            }
                        }
                        std::future::pending().await
                    } => {
                        if stop_signal {
                            info!(stream = %self.stream_name, "Stop signal received; exiting recorder");
                            return;
                        }
                        continue;
                    }
                    res = rx.recv() => {
                        match res {
                            Ok(p) => p,
                            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                                warn!(stream = %self.stream_name, skipped = n, "Recorder subscriber lagged; resetting depacketizer");
                                if let Some(ref mut d) = h265_depack {
                                    d.reset();
                                }
                                if let Some(ref mut d) = h264_depack {
                                    d.reset();
                                }
                                current_segment = None;
                                continue;
                            }
                            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                                warn!(stream = %self.stream_name, "Track channel closed; reconnecting");
                                break;
                            }
                        }
                    }
                };

                let mut frame_opt = if let Some(ref mut d) = h265_depack {
                    d.feed_packet(&packet)
                } else if let Some(ref mut d) = h264_depack {
                    d.feed_packet(&packet)
                } else {
                    None
                };

                while let Some((is_keyframe, rtp_ts, nalus)) = frame_opt {

                // A segment MUST always start with a keyframe
                if current_segment.is_none() {
                    if !is_keyframe {
                        frame_opt = if let Some(ref mut d) = h265_depack {
                            d.pop_frame()
                        } else if let Some(ref mut d) = h264_depack {
                            d.pop_frame()
                        } else {
                            None
                        };
                        continue;
                    }
                    current_segment = Some(ActiveSegment {
                        start_utc: chrono::Utc::now(),
                        start_instant: tokio::time::Instant::now(),
                        last_rtp_ts: rtp_ts,
                        samples: vec![VideoSample {
                            is_keyframe: true,
                            duration: 6000,
                            nalus,
                        }],
                    });
                    frame_opt = if let Some(ref mut d) = h265_depack {
                        d.pop_frame()
                    } else if let Some(ref mut d) = h264_depack {
                        d.pop_frame()
                    } else {
                        None
                    };
                    continue;
                }

                let seg = current_segment.as_mut().unwrap();

                // Compute exact delta from RTP timestamp
                let ts_delta = rtp_ts.wrapping_sub(seg.last_rtp_ts);
                seg.last_rtp_ts = rtp_ts;
                let sample_duration = if ts_delta > 0 && ts_delta < 90000 {
                    ts_delta
                } else {
                    6000
                };

                // Fix up previous sample's duration with the true delta
                if let Some(last_sample) = seg.samples.last_mut() {
                    last_sample.duration = sample_duration;
                }

                let elapsed = seg.start_instant.elapsed();
                let should_cut = elapsed >= tokio::time::Duration::from_secs(self.segment_duration as u64)
                    && is_keyframe;

                if should_cut {
                    let finished_seg = current_segment.take().unwrap();

                    // Drain any audio accumulated during this segment window.
                    let audio_opt = if let Some(ref cap) = audio_capture {
                        let mut cap_buf = cap.lock().await;
                        let drained = cap_buf.drain();
                        if !drained.is_empty() {
                            let cfg = cap_buf.config.clone();
                            if let Some(cfg) = cfg {
                                Some((cfg, drained))
                            } else {
                                None
                            }
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    // Resolve codec config (reusing cached dimensions when SPS/PPS/VPS unchanged)
                    let codec_config_opt = if let Some(ref d) = h265_depack {
                        let (vps, sps, pps) = if d.vps.is_some() && d.sps.is_some() && d.pps.is_some() {
                            (d.vps.clone(), d.sps.clone(), d.pps.clone())
                        } else {
                            let (tv, ts, tp) = video_track.get_h265_vps_sps_pps();
                            (
                                d.vps.clone().or(tv),
                                d.sps.clone().or(ts),
                                d.pps.clone().or(tp),
                            )
                        };

                        if let (Some(vps), Some(sps), Some(pps)) = (vps, sps, pps) {
                            let cfg = match cached_h265_cfg.as_ref() {
                                Some(cached) if cached.vps == vps && cached.sps == sps && cached.pps == pps => cached.cfg.clone(),
                                _ => {
                                    let (w, h, _) = parse_h265_sps(&sps);
                                    let c = VideoCodecConfig::H265 {
                                        vps: vps.clone(),
                                        sps: sps.clone(),
                                        pps: pps.clone(),
                                        width: w,
                                        height: h,
                                    };
                                    cached_h265_cfg = Some(CachedH265Cfg {
                                        vps,
                                        sps,
                                        pps,
                                        cfg: c.clone(),
                                    });
                                    c
                                }
                            };
                            Some(cfg)
                        } else {
                            None
                        }
                    } else if let Some(ref d) = h264_depack {
                        let (sps, pps) = if d.sps.is_some() && d.pps.is_some() {
                            (d.sps.clone(), d.pps.clone())
                        } else {
                            let (ts, tp) = video_track.get_h264_sps_pps();
                            (d.sps.clone().or(ts), d.pps.clone().or(tp))
                        };

                        if let (Some(sps), Some(pps)) = (sps, pps) {
                            let cfg = match cached_h264_cfg.as_ref() {
                                Some((cs, cp, c)) if *cs == sps && *cp == pps => c.clone(),
                                _ => {
                                    let (w, h) = parse_h264_sps_dimensions(&sps);
                                    let c = VideoCodecConfig::H264 {
                                        sps: sps.clone(),
                                        pps: pps.clone(),
                                        width: w,
                                        height: h,
                                    };
                                    cached_h264_cfg = Some((sps, pps, c.clone()));
                                    c
                                }
                            };
                            Some(cfg)
                        } else {
                            None
                        }
                    } else {
                        None
                    };

                    if let Some(codec_config) = codec_config_opt {
                        let job = SegmentJob {
                            stream_name: self.stream_name.clone(),
                            output_dir: self.output_dir.clone(),
                            start_utc: finished_seg.start_utc,
                            elapsed,
                            codec_config,
                            samples: finished_seg.samples,
                            audio: audio_opt,
                        };
                        // Backpressure from a slow disk can block here (global
                        // writer queue full). While blocked, this recorder stops
                        // consuming the broadcast, so packets lag and the
                        // segment gets a gap. Warn once per block episode and
                        // log the stall duration once it drains.
                        let block_started = tokio::time::Instant::now();
                        let mut block_warned = false;
                        let permit = loop {
                            match tokio::time::timeout(SEGMENT_QUEUE_BLOCK_WARN, seg_tx.reserve()).await {
                                Ok(Ok(permit)) => break Some(permit),
                                Ok(Err(_closed)) => {
                                    error!(stream = %self.stream_name, "Segment writer queue closed; dropping segment");
                                    break None;
                                }
                                Err(_elapsed) => {
                                    if !block_warned {
                                        block_warned = true;
                                        warn!(
                                            stream = %self.stream_name,
                                            threshold_s = SEGMENT_QUEUE_BLOCK_WARN.as_secs(),
                                            "Blocked queueing MP4 segment: writer queue full for >={}s — disk is falling behind, recorder no longer consuming video and recording gaps are likely",
                                            SEGMENT_QUEUE_BLOCK_WARN.as_secs()
                                        );
                                    }
                                }
                            }
                        };
                        if let Some(permit) = permit {
                            permit.send(job);
                            if block_warned {
                                info!(
                                    stream = %self.stream_name,
                                    waited_ms = block_started.elapsed().as_millis(),
                                    "Segment writer queue drained; recorder resumed consuming video"
                                );
                            }
                        }
                    } else {
                        warn!(stream = %self.stream_name, "Skipping segment write: missing parameter sets (VPS/SPS/PPS)");
                    }

                    // Start new segment with the current keyframe
                    current_segment = Some(ActiveSegment {
                        start_utc: chrono::Utc::now(),
                        start_instant: tokio::time::Instant::now(),
                        last_rtp_ts: rtp_ts,
                        samples: vec![VideoSample {
                            is_keyframe: true,
                            duration: sample_duration,
                            nalus,
                        }],
                    });
                } else {
                    seg.samples.push(VideoSample {
                        is_keyframe,
                        duration: sample_duration,
                        nalus,
                    });
                }

                frame_opt = if let Some(ref mut d) = h265_depack {
                    d.pop_frame()
                } else if let Some(ref mut d) = h264_depack {
                    d.pop_frame()
                } else {
                    None
                };
            }
            }

            tokio::time::sleep(tokio::time::Duration::from_secs(1)).await;
        }
    }
}

/// Shared audio sample buffer for the recorder: the audio capture worker pushes
/// `AudioSample`s here; the video recorder drains them at segment cut time.
pub struct AudioCaptureBuf {
    pub config: Option<AudioCodecConfig>,
    samples: Vec<AudioSample>,
    clock_rate: u32,
    last_rtp_ts: Option<u32>,
    /// G.711 (PCMA/PCMU) -> AAC-LC transcoder for the recording track. `None`
    /// when the camera already sends AAC (frames are remuxed unchanged).
    aac_transcoder: Option<crate::audio::G711ToAacEncoder>,
    is_aac: bool,
}

impl AudioCaptureBuf {
    fn new(codec: crate::core::Codec) -> Self {
        let name = codec.name.to_uppercase();
        let is_aac = name.contains("AAC") || name.contains("MP4A") || name.contains("MPEG4-GENERIC");
        let (config, aac_transcoder) = if is_aac {
            // Camera already sends AAC: remux the access units unchanged.
            let asc = crate::mp4::parse_aac_config(
                codec.fmtp.as_deref(),
                codec.clock_rate,
                codec.channels.unwrap_or(1) as usize,
            );
            (
                Some(AudioCodecConfig::Aac {
                    channels: codec.channels.unwrap_or(1) as u16,
                    sample_rate: codec.clock_rate,
                    config: asc,
                }),
                None,
            )
        } else {
            // G.711 (PCMA/PCMU): transcode to AAC-LC. Frigate plays recordings
            // via nginx-vod HLS (MPEG-TS), which cannot carry Opus; AAC is the
            // codec standard Frigate records with (`preset-record-generic-audio-aac`).
            let enc = crate::audio::G711ToAacEncoder::new(&codec);
            let cfg = AudioCodecConfig::Aac {
                channels: enc.channels(),
                sample_rate: enc.sample_rate(),
                config: enc.asc().to_vec(),
            };
            (Some(cfg), Some(enc))
        };
        Self {
            config,
            samples: Vec::with_capacity(128),
            clock_rate: codec.clock_rate.max(1),
            last_rtp_ts: None,
            aac_transcoder,
            is_aac,
        }
    }

    fn push(&mut self, packet: &crate::core::RtpPacket) {
        if let Some(tc) = self.aac_transcoder.as_mut() {
            tc.process_packet_into(packet, &mut self.samples);
        } else if self.is_aac {
            let frame = crate::mp4::extract_aac_frame(packet.payload());
            if frame.is_empty() {
                return;
            }
            let dur = if let Some(last) = self.last_rtp_ts {
                let d = packet.timestamp.wrapping_sub(last);
                if d > 0 && d < self.clock_rate * 2 { d } else { 1024 }
            } else {
                1024
            };
            self.last_rtp_ts = Some(packet.timestamp);
            self.samples.push(AudioSample {
                duration: dur,
                data: frame.to_vec(),
            });
        }
    }

    fn drain(&mut self) -> Vec<AudioSample> {
        std::mem::take(&mut self.samples)
    }
}

async fn run_audio_capture(
    stream_name: String,
    atrack: Arc<crate::core::Track>,
    buf: Arc<tokio::sync::Mutex<AudioCaptureBuf>>,
) {
    let mut rx = atrack.subscribe();
    loop {
        match rx.recv().await {
            Ok(packet) => {
                let mut guard = buf.lock().await;
                guard.push(&packet);
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                warn!(stream = %stream_name, lagged = n, "Recorder audio capture lagged");
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
        }
    }
    info!(stream = %stream_name, "Recorder audio capture worker terminated");
}

pub struct RecordManager {
    pub stream_manager: Arc<crate::streams::StreamManager>,
    pub rtsp_port: u16,
    pub ffmpeg: Arc<FfmpegManager>,
    pub dir: PathBuf,
    pub segment_duration: u32,
    pub enabled: bool,
    configured_streams: RwLock<HashSet<String>>,
    active_recorders: tokio::sync::Mutex<HashMap<String, watch::Sender<bool>>>,
    /// Spare sender keeping the global writer queue alive for the manager's
    /// lifetime, even while no recorders are active.
    seg_tx: tokio::sync::mpsc::Sender<SegmentJob>,
}

impl RecordManager {
    pub fn new(
        record_config: Option<crate::config::RecordConfig>,
        stream_manager: Arc<crate::streams::StreamManager>,
        rtsp_port: u16,
        ffmpeg: Arc<FfmpegManager>,
    ) -> Arc<Self> {
        let (enabled, dir, duration, streams) = if let Some(cfg) = record_config {
            (
                cfg.enabled,
                PathBuf::from(cfg.dir),
                cfg.segment_duration,
                cfg.streams.into_iter().collect::<HashSet<_>>(),
            )
        } else {
            (true, PathBuf::from("/tmp/cache"), 10, HashSet::new())
        };

        let mgr = Arc::new(Self {
            stream_manager,
            rtsp_port,
            ffmpeg,
            dir,
            segment_duration: duration,
            enabled,
            configured_streams: RwLock::new(streams),
            active_recorders: tokio::sync::Mutex::new(HashMap::new()),
            seg_tx: spawn_segment_writer(),
        });

        // Auto-start any streams configured in YAML
        let configured = mgr.configured_streams.read().unwrap().clone();
        for stream_name in configured {
            let m = Arc::clone(&mgr);
            tokio::spawn(async move {
                let _ = m.start(&stream_name).await;
            });
        }

        mgr
    }

    pub fn is_configured(&self, stream: &str) -> bool {
        if !self.enabled {
            return false;
        }
        let configured = self.configured_streams.read().unwrap();
        // When streams list is empty, all streams are handled in-process
        configured.is_empty() || configured.contains(stream)
    }

    pub async fn is_active(&self, stream: &str) -> bool {
        self.active_recorders.lock().await.contains_key(stream)
    }

    pub async fn start(self: &Arc<Self>, stream_name: &str) -> Result<(), String> {
        if !self.is_configured(stream_name) {
            return Err(format!("Stream '{}' not configured for in-process recording", stream_name));
        }

        let mut recorders = self.active_recorders.lock().await;
        if recorders.contains_key(stream_name) {
            info!(stream = %stream_name, "In-process recorder already active for stream");
            return Ok(());
        }

        let (tx, rx) = watch::channel(false);
        recorders.insert(stream_name.to_string(), tx);

        let this = Arc::clone(self);
        let s_name = stream_name.to_string();

        tokio::spawn(async move {
            let mut stream = None;
            for _ in 0..30 {
                if let Some(s) = this.stream_manager.get(&s_name).await {
                    stream = Some(s);
                    break;
                }
                tokio::time::sleep(tokio::time::Duration::from_millis(500)).await;
            }

            let stream = match stream {
                Some(s) => s,
                None => {
                    error!(stream = %s_name, "Recording stream not found in StreamManager");
                    this.active_recorders.lock().await.remove(&s_name);
                    return;
                }
            };

            let recorder = Arc::new(SegmentRecorder::new(
                s_name.clone(),
                stream,
                this.dir.clone(),
                this.segment_duration,
                this.rtsp_port,
                Arc::clone(&this.ffmpeg),
                this.seg_tx.clone(),
            ));

            recorder.run(Some(rx)).await;
            this.active_recorders.lock().await.remove(&s_name);
        });

        Ok(())
    }

    pub async fn stop(&self, stream_name: &str) -> Result<(), String> {
        let mut recorders = self.active_recorders.lock().await;
        if let Some(tx) = recorders.remove(stream_name) {
            let _ = tx.send(true);
            info!(stream = %stream_name, "Stopped in-process recorder for stream");
        }
        Ok(())
    }
}

pub fn run_ffmpeg_shim(args: Vec<String>) -> ! {
    let real_ffmpeg = std::env::var("REAL_FFMPEG")
        .unwrap_or_else(|_| "/usr/lib/ffmpeg/6.0/bin/ffmpeg".to_string());

    // 1. Detect if this is a segment recording command
    let is_segment = args.windows(2).any(|w| w[0] == "-f" && w[1] == "segment")
        || args.iter().any(|a| a == "-f segment" || a.starts_with("-segment_format"));

    if !is_segment {
        exec_real_ffmpeg(&real_ffmpeg, &args);
    }

    // 2. Identify camera / stream name from segment output pattern (e.g. /tmp/cache/<camera>@%Y%m%d%H%M%S%z.mp4)
    let mut camera_name = None;
    for arg in &args {
        if arg.contains('@') && (arg.contains("/cache/") || arg.ends_with(".mp4") || arg.contains("%Y%m%d"))
            && let Some(filename) = std::path::Path::new(arg).file_name().and_then(|f| f.to_str())
                && let Some((cam, _)) = filename.split_once('@') {
                    camera_name = Some(cam.to_string());
                    break;
                }
    }

    let camera = match camera_name {
        Some(c) => c,
        None => {
            exec_real_ffmpeg(&real_ffmpeg, &args);
        }
    };

    // 3. Ask rust2rtc if this stream should be recorded in-process
    let handled = call_rust2rtc_record_api(&camera, "start");
    if !handled {
        exec_real_ffmpeg(&real_ffmpeg, &args);
    }

    eprintln!(
        "[rust2rtc ffmpeg-shim] Stream '{}' recording handled in-process by rust2rtc. Shim standing by.",
        camera
    );

    // 4. Supervise the recorder until SIGINT, SIGTERM, or SIGHUP
    run_recorder_supervisor(&camera);
}

fn exec_real_ffmpeg(real_ffmpeg: &str, args: &[String]) -> ! {
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        let err = std::process::Command::new(real_ffmpeg).args(args).exec();
        eprintln!("[rust2rtc ffmpeg-shim] Failed to exec {}: {}", real_ffmpeg, err);
        std::process::exit(1);
    }
    #[cfg(not(unix))]
    {
        std::process::exit(1);
    }
}

fn call_rust2rtc_record_api(stream: &str, action: &str) -> bool {
    use std::io::{BufRead, BufReader, Write};
    use std::net::TcpStream;
    use std::time::Duration;

    let api_port: u16 = std::env::var("GO2RTC_API_PORT")
        .ok()
        .and_then(|p| p.parse().ok())
        .unwrap_or(1984);

    let mut retries = 5;
    while retries > 0 {
        if let Ok(mut conn) = TcpStream::connect_timeout(
            &std::net::SocketAddr::from(([127, 0, 0, 1], api_port)),
            Duration::from_millis(500),
        ) {
            let req = format!(
                "GET /api/record?stream={}&action={} HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: close\r\n\r\n",
                stream, action, api_port
            );
            if conn.write_all(req.as_bytes()).is_ok() {
                let mut reader = BufReader::new(conn);
                let mut status_line = String::new();
                if reader.read_line(&mut status_line).is_ok() {
                    if status_line.contains(" 200 ") {
                        return true;
                    } else if status_line.contains(" 404 ") {
                        return false;
                    }
                }
            }
        }
        std::thread::sleep(Duration::from_millis(200));
        retries -= 1;
    }
    false
}

/// Set by the shim's signal handlers; checked by the supervisor loop.
static SHIM_SHUTDOWN: AtomicBool = AtomicBool::new(false);

extern "C" fn shim_on_signal(_: std::os::raw::c_int) {
    SHIM_SHUTDOWN.store(true, Ordering::SeqCst);
}

/// How often the supervisor re-checks the recorder status (seconds).
const RECORDER_POLL_SECS: usize = 10;

/// Keep the in-process recorder alive across rust2rtc restarts.
///
/// The shim is spawned by Frigate and outlives rust2rtc: config reloads,
/// redeploys, or crashes drop the in-process recorders while the shim keeps
/// standing by, silently stopping all recordings (Frigate's watchdog only
/// reacts to process death, and the shim never dies). Poll the record API and
/// re-request recording whenever the recorder is gone, until SIGINT, SIGTERM,
/// or SIGHUP arrives.
fn run_recorder_supervisor(camera: &str) -> ! {
    #[cfg(unix)]
    unsafe {
        // Install handlers without SA_RESTART so poll() returns immediately with EINTR on signal
        let mut sa: libc::sigaction = std::mem::zeroed();
        sa.sa_sigaction = shim_on_signal as *const () as usize;
        sa.sa_flags = 0;
        libc::sigemptyset(&mut sa.sa_mask);
        libc::sigaction(libc::SIGINT, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGTERM, &sa, std::ptr::null_mut());
        libc::sigaction(libc::SIGHUP, &sa, std::ptr::null_mut());
    }

    let mut status_client = KeepAliveStatusClient::new();

    while !SHIM_SHUTDOWN.load(Ordering::SeqCst) {
        // Recorder gone (e.g. rust2rtc restarted)? Ask for it again.
        if matches!(status_client.query_active(camera), Some(false)) {
            let _ = call_rust2rtc_record_api(camera, "start");
        }

        if SHIM_SHUTDOWN.load(Ordering::SeqCst) {
            break;
        }
        #[cfg(unix)]
        unsafe {
            libc::poll(
                std::ptr::null_mut(),
                0,
                (RECORDER_POLL_SECS * 1000) as libc::c_int,
            );
        }
        #[cfg(not(unix))]
        std::thread::sleep(std::time::Duration::from_secs(RECORDER_POLL_SECS as u64));
    }

    eprintln!("[rust2rtc ffmpeg-shim] Stopping in-process recording for '{}'", camera);
    let _ = call_rust2rtc_record_api(camera, "stop");
    std::process::exit(0);
}

struct KeepAliveStatusClient {
    api_port: u16,
    conn: Option<std::net::TcpStream>,
    buf: Vec<u8>,
}

impl KeepAliveStatusClient {
    fn new() -> Self {
        let api_port = std::env::var("GO2RTC_API_PORT")
            .ok()
            .and_then(|p| p.parse().ok())
            .unwrap_or(1984);
        Self {
            api_port,
            conn: None,
            buf: Vec::with_capacity(1024),
        }
    }

    fn query_active(&mut self, stream: &str) -> Option<bool> {
        for _attempt in 0..2 {
            if let Some(res) = self.query_once(stream) {
                return res;
            }
            self.conn = None;
        }
        None
    }

    /// Returns `Some(parsed)` when the HTTP exchange completed cleanly (even if
    /// status was non-200), or `None` when the socket dropped and should be reconnected.
    fn query_once(&mut self, stream: &str) -> Option<Option<bool>> {
        use std::io::{Read, Write};
        use std::net::TcpStream;
        use std::time::Duration;

        if self.conn.is_none() {
            let conn = TcpStream::connect_timeout(
                &std::net::SocketAddr::from(([127, 0, 0, 1], self.api_port)),
                Duration::from_millis(500),
            )
            .ok()?;
            let _ = conn.set_read_timeout(Some(Duration::from_millis(1000)));
            let _ = conn.set_write_timeout(Some(Duration::from_millis(500)));
            self.conn = Some(conn);
        }

        let conn = self.conn.as_mut()?;
        let req = format!(
            "GET /api/record?stream={}&action=status HTTP/1.1\r\nHost: 127.0.0.1:{}\r\nConnection: keep-alive\r\n\r\n",
            stream, self.api_port
        );
        if conn.write_all(req.as_bytes()).is_err() {
            return None;
        }

        self.buf.clear();
        let mut chunk = [0u8; 512];
        let header_end = loop {
            if let Some(pos) = memchr::memmem::find(&self.buf, b"\r\n\r\n") {
                break pos;
            }
            match conn.read(&mut chunk) {
                Ok(0) | Err(_) => return None,
                Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
            }
        };

        let header_str = std::str::from_utf8(&self.buf[..header_end]).ok()?;
        let mut lines = header_str.lines();
        let status_line = lines.next()?;
        if !status_line.contains(" 200 ") {
            self.conn = None;
            return Some(None);
        }

        let mut content_len: Option<usize> = None;
        let mut close_conn = false;
        for line in lines {
            if let Some((k, v)) = line.split_once(':') {
                if k.trim().eq_ignore_ascii_case("content-length") {
                    content_len = v.trim().parse::<usize>().ok();
                } else if k.trim().eq_ignore_ascii_case("connection")
                    && v.trim().eq_ignore_ascii_case("close")
                {
                    close_conn = true;
                }
            }
        }

        let body_start = header_end + 4;
        let parsed = if let Some(cl) = content_len {
            while self.buf.len() < body_start + cl {
                match conn.read(&mut chunk) {
                    Ok(0) | Err(_) => return None,
                    Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                }
            }
            let body = std::str::from_utf8(&self.buf[body_start..body_start + cl]).ok()?;
            status_reports_active(body)
        } else {
            loop {
                match conn.read(&mut chunk) {
                    Ok(0) => break,
                    Ok(n) => self.buf.extend_from_slice(&chunk[..n]),
                    Err(_) => break,
                }
            }
            self.conn = None;
            let body = std::str::from_utf8(&self.buf[body_start..]).ok()?;
            status_reports_active(body)
        };

        if close_conn {
            self.conn = None;
        }
        Some(parsed)
    }
}

/// Parse the `active` flag from a `/api/record` status response body.
fn status_reports_active(body: &str) -> Option<bool> {
    if body.contains("\"active\":true") {
        Some(true)
    } else if body.contains("\"active\":false") {
        Some(false)
    } else {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_audio_capture_buf_pcma_produces_aac() {
        // PCMA 8kHz mono track -> AAC-LC transcoding path. Frigate plays
        // recordings via nginx-vod HLS (MPEG-TS), which cannot carry Opus, so
        // the recording track is AAC (matching `preset-record-generic-audio-aac`).
        let codec = crate::core::Codec::new_pcma();
        let mut buf = AudioCaptureBuf::new(codec);
        assert!(matches!(buf.config, Some(AudioCodecConfig::Aac { .. })));

        // Streaming AAC emits frames two frames (2048 samples) behind the input,
        // so push ~600ms of 20ms PCMA packets to get access units out.
        for seq in 0..30u16 {
            let pkt = crate::core::RtpPacket::create(8, seq, seq as u32 * 160, 1234, true, &[0xD5; 160]);
            buf.push(&pkt);
        }
        let drained = buf.drain();
        assert!(!drained.is_empty(), "PCMA push must yield AAC samples");
        assert!(drained.iter().all(|s| s.duration == 1024));
        // Buffer is empty after drain.
        assert!(buf.drain().is_empty());
    }

    #[test]
    fn test_audio_capture_buf_aac_remux() {
        // AAC 16kHz mono track -> remux path (no transcoder).
        let codec = crate::core::Codec::new_aac();
        let mut buf = AudioCaptureBuf::new(codec);
        assert!(matches!(buf.config, Some(AudioCodecConfig::Aac { .. })));

        // RFC 3640 AAC-hbr payload: AU-headers-length(2 bytes) + AU-header(2 bytes) + AU data.
        // au_headers_len = 16 bits => 2 bytes; AU size = 4 bytes (header>>3).
        let au_data = [0x21u8, 0x00, 0x49, 0x90];
        let au_size = au_data.len() as u16;
        let au_header: u16 = (au_size << 3) | 0x7; // size + index
        let mut payload = Vec::with_capacity(4 + au_data.len());
        payload.extend_from_slice(&16u16.to_be_bytes()); // AU-headers-length in bits
        payload.extend_from_slice(&au_header.to_be_bytes());
        payload.extend_from_slice(&au_data);

        let pkt = crate::core::RtpPacket::create(96, 1, 0, 1234, true, &payload);
        buf.push(&pkt);
        let drained = buf.drain();
        assert_eq!(drained.len(), 1, "one AAC access unit expected");
        assert_eq!(drained[0].data, au_data.to_vec());
        assert_eq!(drained[0].duration, 1024); // first packet default
    }

    #[test]
    fn test_status_reports_active() {
        assert_eq!(
            status_reports_active("{\"stream\":\"doorbell\",\"configured\":true,\"active\":true}"),
            Some(true)
        );
        assert_eq!(
            status_reports_active("{\"stream\":\"doorbell\",\"configured\":true,\"active\":false}"),
            Some(false)
        );
        assert_eq!(status_reports_active("not json at all"), None);
        assert_eq!(status_reports_active(""), None);
    }

    #[tokio::test]
    async fn test_record_manager_is_configured_defaults() {
        let stream_mgr = Arc::new(crate::streams::StreamManager::new());
        let ffmpeg_mgr = Arc::new(FfmpegManager::new("ffmpeg".into(), "".into(), None, HashMap::new()));

        // 1. When record config is None -> default is enabled for ALL streams
        let mgr_default = RecordManager::new(None, stream_mgr.clone(), 8554, ffmpeg_mgr.clone());
        assert!(mgr_default.is_configured("any_camera"));
        assert!(mgr_default.is_configured("doorbell"));

        // 2. When record config has empty streams list -> enabled for ALL streams
        let mgr_empty_streams = RecordManager::new(
            Some(crate::config::RecordConfig {
                enabled: true,
                dir: "/tmp/cache".into(),
                segment_duration: 10,
                streams: vec![],
            }),
            stream_mgr.clone(),
            8554,
            ffmpeg_mgr.clone(),
        );
        assert!(mgr_empty_streams.is_configured("plato"));
        assert!(mgr_empty_streams.is_configured("kitchen"));

        // 3. When record config has specific streams -> only those return true
        let mgr_whitelist = RecordManager::new(
            Some(crate::config::RecordConfig {
                enabled: true,
                dir: "/tmp/cache".into(),
                segment_duration: 10,
                streams: vec!["plato".into()],
            }),
            stream_mgr.clone(),
            8554,
            ffmpeg_mgr.clone(),
        );
        assert!(mgr_whitelist.is_configured("plato"));
        assert!(!mgr_whitelist.is_configured("kitchen"));

        // 4. When record is disabled -> returns false for all
        let mgr_disabled = RecordManager::new(
            Some(crate::config::RecordConfig {
                enabled: false,
                dir: "/tmp/cache".into(),
                segment_duration: 10,
                streams: vec![],
            }),
            stream_mgr,
            8554,
            ffmpeg_mgr,
        );
        assert!(!mgr_disabled.is_configured("plato"));
    }
}
