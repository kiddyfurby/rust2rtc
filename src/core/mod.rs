#![allow(dead_code)]

use base64::Engine;
use bytes::{Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use tokio::sync::broadcast;

pub type H265ParamSetsTuple = (Option<Vec<u8>>, Option<Vec<u8>>, Option<Vec<u8>>);

static NEXT_ID: AtomicU32 = AtomicU32::new(1);

pub fn generate_id() -> u32 {
    NEXT_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum MediaKind {
    Video,
    Audio,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Direction {
    SendOnly,
    RecvOnly,
    SendRecv,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Codec {
    pub name: String,
    pub clock_rate: u32,
    pub channels: Option<u8>,
    pub payload_type: u8,
    pub fmtp: Option<String>,
}

impl Codec {
    pub fn new_h264() -> Self {
        Self {
            name: "H264".to_string(),
            clock_rate: 90000,
            channels: None,
            payload_type: 96,
            fmtp: Some("packetization-mode=1;profile-level-id=42e01f".to_string()),
        }
    }

    pub fn new_h265() -> Self {
        Self {
            name: "H265".to_string(),
            clock_rate: 90000,
            channels: None,
            payload_type: 97,
            fmtp: None,
        }
    }

    pub fn new_opus() -> Self {
        Self {
            name: "OPUS".to_string(),
            clock_rate: 48000,
            channels: Some(2),
            payload_type: 111,
            fmtp: Some("minptime=10;useinbandfec=1".to_string()),
        }
    }

    pub fn new_pcmu() -> Self {
        Self {
            name: "PCMU".to_string(),
            clock_rate: 8000,
            channels: Some(1),
            payload_type: 0,
            fmtp: None,
        }
    }

    pub fn new_pcma() -> Self {
        Self {
            name: "PCMA".to_string(),
            clock_rate: 8000,
            channels: Some(1),
            payload_type: 8,
            fmtp: None,
        }
    }

    pub fn new_aac() -> Self {
        Self {
            name: "MPEG4-GENERIC".to_string(),
            clock_rate: 16000,
            channels: Some(1),
            payload_type: 98,
            fmtp: Some("streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config=1408".to_string()),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Media {
    pub kind: MediaKind,
    pub direction: Direction,
    pub codecs: Vec<Codec>,
    pub control: String,
}

/// Lightweight, zero-copy ref-counted RTP packet
#[derive(Debug, Clone)]
pub struct RtpPacket {
    pub payload_type: u8,
    pub sequence_number: u16,
    pub timestamp: u32,
    pub ssrc: u32,
    pub marker: bool,
    pub raw: Bytes,
    pub payload_offset: usize,
    pub payload_len: usize,
}

impl RtpPacket {
    /// Parse an RTP packet from raw bytes
    pub fn parse(raw: Bytes) -> Option<Self> {
        if raw.len() < 12 {
            return None;
        }

        let first = raw[0];
        let version = (first >> 6) & 0x03;
        if version != 2 {
            return None;
        }

        let has_padding = (first & 0x20) != 0;
        let has_extension = (first & 0x10) != 0;
        let csrc_count = (first & 0x0f) as usize;

        let second = raw[1];
        let marker = (second & 0x80) != 0;
        let payload_type = second & 0x7f;

        let sequence_number = u16::from_be_bytes([raw[2], raw[3]]);
        let timestamp = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let ssrc = u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);

        let mut offset = 12 + csrc_count * 4;
        if raw.len() < offset {
            return None;
        }

        if has_extension {
            if raw.len() < offset + 4 {
                return None;
            }
            let ext_len = u16::from_be_bytes([raw[offset + 2], raw[offset + 3]]) as usize * 4;
            offset += 4 + ext_len;
            if raw.len() < offset {
                return None;
            }
        }

        let mut payload_len = raw.len() - offset;
        if has_padding && payload_len > 0 {
            let padding_len = raw[raw.len() - 1] as usize;
            if padding_len <= payload_len {
                payload_len -= padding_len;
            }
        }

        Some(Self {
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
            marker,
            raw,
            payload_offset: offset,
            payload_len,
        })
    }

    pub fn payload(&self) -> &[u8] {
        &self.raw[self.payload_offset..self.payload_offset + self.payload_len]
    }

    /// Construct a valid RFC 3550 RTP packet
    pub fn create(payload_type: u8, sequence_number: u16, timestamp: u32, ssrc: u32, marker: bool, payload: &[u8]) -> Self {
        let mut raw = Vec::with_capacity(12 + payload.len());
        // Byte 0: V=2, P=0, X=0, CC=0
        raw.push(0x80);
        // Byte 1: Marker bit + 7-bit payload type
        raw.push(if marker { 0x80 | (payload_type & 0x7f) } else { payload_type & 0x7f });
        // Bytes 2..4: Sequence number
        raw.extend_from_slice(&sequence_number.to_be_bytes());
        // Bytes 4..8: Timestamp
        raw.extend_from_slice(&timestamp.to_be_bytes());
        // Bytes 8..12: SSRC
        raw.extend_from_slice(&ssrc.to_be_bytes());
        // Payload
        raw.extend_from_slice(payload);

        let raw_bytes = Bytes::from(raw);
        Self {
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
            marker,
            raw: raw_bytes,
            payload_offset: 12,
            payload_len: payload.len(),
        }
    }
}

/// Cached parameter sets for video tracks (SPS, PPS, VPS)
#[derive(Debug, Default, Clone)]
pub struct ParamSets {
    pub h264_sps: Option<Vec<u8>>,
    pub h264_pps: Option<Vec<u8>>,
    pub h265_vps: Option<Vec<u8>>,
    pub h265_sps: Option<Vec<u8>>,
    pub h265_pps: Option<Vec<u8>>,
    pub rtp_packets: Vec<RtpPacket>,
}

#[derive(Debug, Default, Clone)]
struct GopCache {
    packets: Vec<RtpPacket>,
    bytes: usize,
    keyframe_end: usize,
    keyframe_ts: Option<u32>,
}

/// Track broadcaster holding a multi-consumer channel
#[derive(Debug)]
pub struct Track {
    pub codec: Codec,
    pub kind: MediaKind,
    pub is_hevc: bool,
    pub gop_enabled: bool,
    tx: broadcast::Sender<RtpPacket>,
    pub packets_total: Arc<AtomicU64>,
    pub bytes_total: Arc<AtomicU64>,
    param_sets: RwLock<ParamSets>,
    gop_cache: RwLock<GopCache>,
    gop_full: AtomicBool,
}

impl Track {
    pub const DEFAULT_VIDEO_CAPACITY: usize = 512;
    pub const DEFAULT_AUDIO_CAPACITY: usize = 256;
    pub const MAX_GOP_BYTES: usize = 2 * 1024 * 1024; // 2 MB byte-bound
    pub const MAX_GOP_PACKETS: usize = 512;

    pub fn new(codec: Codec, kind: MediaKind, capacity: usize) -> Self {
        Self::new_with_gop(codec, kind, capacity, true)
    }

    pub fn new_with_gop(codec: Codec, kind: MediaKind, capacity: usize, gop_enabled: bool) -> Self {
        let (tx, _) = broadcast::channel(capacity);
        let mut param_sets = ParamSets::default();
        let is_hevc = kind == MediaKind::Video
            && (codec.name.eq_ignore_ascii_case("H265") || codec.name.eq_ignore_ascii_case("HEVC"));

        if kind == MediaKind::Video {
            if let Some(ref fmtp) = codec.fmtp {
                if !is_hevc {
                    if let Some((sps, pps)) = extract_h264_sps_pps(fmtp) {
                        let stap_a = build_h264_stap_a(&sps, &pps);
                        let rtp = RtpPacket::create(codec.payload_type, 1, 0, 0x12345678, false, &stap_a);
                        param_sets.h264_sps = Some(sps);
                        param_sets.h264_pps = Some(pps);
                        param_sets.rtp_packets = vec![rtp];
                    }
                } else if let Some((vps, sps, pps)) = extract_h265_vps_sps_pps(fmtp) {
                    let p1 = RtpPacket::create(codec.payload_type, 1, 0, 0x12345678, false, &vps);
                    let p2 = RtpPacket::create(codec.payload_type, 2, 0, 0x12345678, false, &sps);
                    let p3 = RtpPacket::create(codec.payload_type, 3, 0, 0x12345678, false, &pps);
                    param_sets.h265_vps = Some(vps);
                    param_sets.h265_sps = Some(sps);
                    param_sets.h265_pps = Some(pps);
                    param_sets.rtp_packets = vec![p1, p2, p3];
                }
            }
        }

        Self {
            codec,
            kind,
            is_hevc,
            tx,
            packets_total: Arc::new(AtomicU64::new(0)),
            bytes_total: Arc::new(AtomicU64::new(0)),
            param_sets: RwLock::new(param_sets),
            gop_cache: RwLock::new(GopCache::default()),
            gop_full: AtomicBool::new(false),
            gop_enabled,
        }
    }

    pub fn send(&self, packet: RtpPacket) {
        self.packets_total.fetch_add(1, Ordering::Relaxed);
        self.bytes_total.fetch_add(packet.raw.len() as u64, Ordering::Relaxed);

        if self.kind == MediaKind::Video {
            let payload = packet.payload();
            let (is_keyframe, is_param_set) = is_keyframe_or_param_set(self.is_hevc, payload);

            if is_param_set {
                self.inspect_and_cache_params(&packet);
            }

            if self.gop_enabled {
                let pkt_len = packet.raw.len();
                if is_keyframe {
                    let mut gop = self.gop_cache.write().unwrap();
                    // A keyframe may be split across multiple RTP packets (multi-slice
                    // IDR, each slice as its own type-5 NAL, or FU-A fragments). All
                    // packets of the same access unit share an RTP timestamp, so only
                    // clear the cache on the first keyframe packet of a new access
                    // unit — otherwise each subsequent slice would wipe the earlier
                    // slices and the cached GOP replay would only contain the last
                    // slice, leaving the rest of the frame green for new consumers.
                    let is_new_access_unit = gop.keyframe_ts != Some(packet.timestamp);
                    if is_new_access_unit {
                        gop.packets.clear();
                        gop.bytes = 0;
                        self.gop_full.store(false, Ordering::Relaxed);
                        let ps = self.param_sets.read().unwrap();
                        for (i, ps_pkt) in ps.rtp_packets.iter().enumerate() {
                            // Align the param-set RTP timestamp with the keyframe. The cached
                            // STAP-A keeps the timestamp from whenever the SPS/PPS first arrived
                            // (possibly minutes ago); replaying it unchanged in front of a current
                            // keyframe makes consumers see a huge RTP timestamp jump, which
                            // ffmpeg-based consumers "fix" by duplicating frames to fill the gap.
                            // The sequence numbers are re-based relative to the keyframe so the
                            // replayed stream is contiguous; a sequence gap between the cached
                            // param sets and the keyframe fragments makes consumers discard the
                            // first keyframe and wait for the next GOP.
                            let seq = packet.sequence_number.wrapping_sub(
                                (ps.rtp_packets.len() - i) as u16,
                            );
                            let pkt = align_param_set(ps_pkt, packet.timestamp, seq);
                            gop.bytes += pkt.raw.len();
                            gop.packets.push(pkt);
                        }
                        gop.keyframe_ts = Some(packet.timestamp);
                    }
                    gop.bytes += pkt_len;
                    gop.packets.push(packet.clone());
                    gop.keyframe_end = gop.packets.len();
                } else if !self.gop_full.load(Ordering::Relaxed) {
                    let mut gop = self.gop_cache.write().unwrap();
                    if !gop.packets.is_empty() {
                        if gop.packets.len() < Self::MAX_GOP_PACKETS && gop.bytes + pkt_len <= Self::MAX_GOP_BYTES {
                            let in_keyframe = gop.keyframe_ts == Some(packet.timestamp)
                                && gop.keyframe_end == gop.packets.len();
                            gop.bytes += pkt_len;
                            gop.packets.push(packet.clone());
                            if in_keyframe {
                                gop.keyframe_end = gop.packets.len();
                            }
                        } else {
                            self.gop_full.store(true, Ordering::Relaxed);
                        }
                    }
                }
            }
        }

        let _ = self.tx.send(packet);
    }

    pub fn subscribe(&self) -> broadcast::Receiver<RtpPacket> {
        self.tx.subscribe()
    }

    pub fn consumer_count(&self) -> usize {
        self.tx.receiver_count()
    }

    pub fn get_param_sets(&self) -> Vec<RtpPacket> {
        self.param_sets.read().unwrap().rtp_packets.clone()
    }

    /// Param-set RTP packets with timestamps aligned to `timestamp`.
    ///
    /// The cached STAP-A carries the RTP timestamp from when the SPS/PPS were
    /// first seen, which can be arbitrarily old. Callers that prepend these
    /// packets before a current keyframe must align the timestamp, otherwise
    /// consumers observe a large forward jump in the RTP timeline. `seq` is
    /// the sequence number of the anchor (keyframe) packet; the returned
    /// packets are numbered `seq-1`, `seq-2`, ... so they are contiguous with
    /// the anchor when prepended.
    pub fn get_param_sets_aligned(&self, timestamp: u32, seq: u16) -> Vec<RtpPacket> {
        let ps = self.param_sets.read().unwrap();
        ps.rtp_packets
            .iter()
            .enumerate()
            .map(|(i, p)| {
                let s = seq.wrapping_sub((ps.rtp_packets.len() - i) as u16);
                align_param_set(p, timestamp, s)
            })
            .collect()
    }

    pub fn get_gop_packets(&self) -> Vec<RtpPacket> {
        if !self.gop_enabled { return Vec::new(); }
        self.gop_cache.read().unwrap().packets.clone()
    }

    pub fn get_keyframe_packets(&self) -> Vec<RtpPacket> {
        let gop = self.gop_cache.read().unwrap();
        if gop.packets.is_empty() {
            return self.get_param_sets();
        }
        let end = gop.keyframe_end.min(gop.packets.len());
        if end > 0 {
            gop.packets[..end].to_vec()
        } else {
            gop.packets.clone()
        }
    }

    pub fn clear_gop_cache(&self) {
        self.gop_full.store(false, Ordering::Relaxed);
        let mut gop = self.gop_cache.write().unwrap();
        gop.packets.clear();
        gop.packets.shrink_to_fit();
        gop.bytes = 0;
        gop.keyframe_end = 0;
        gop.keyframe_ts = None;
    }

    pub fn get_param_sets_data(&self) -> ParamSets {
        self.param_sets.read().unwrap().clone()
    }

    pub fn get_h264_sps_pps(&self) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let ps = self.param_sets.read().unwrap();
        (ps.h264_sps.clone(), ps.h264_pps.clone())
    }

    pub fn get_h265_vps_sps_pps(&self) -> H265ParamSetsTuple {
        let ps = self.param_sets.read().unwrap();
        (ps.h265_vps.clone(), ps.h265_sps.clone(), ps.h265_pps.clone())
    }

    pub fn get_sprop(&self) -> Option<String> {
        let ps = self.param_sets.read().unwrap();
        if let (Some(sps), Some(pps)) = (&ps.h264_sps, &ps.h264_pps) {
            let sps_b64 = base64::engine::general_purpose::STANDARD.encode(sps);
            let pps_b64 = base64::engine::general_purpose::STANDARD.encode(pps);
            Some(format!("sprop-parameter-sets={},{}", sps_b64, pps_b64))
        } else if let (Some(vps), Some(sps), Some(pps)) = (&ps.h265_vps, &ps.h265_sps, &ps.h265_pps) {
            let vps_b64 = base64::engine::general_purpose::STANDARD.encode(vps);
            let sps_b64 = base64::engine::general_purpose::STANDARD.encode(sps);
            let pps_b64 = base64::engine::general_purpose::STANDARD.encode(pps);
            Some(format!("sprop-vps={};sprop-sps={};sprop-pps={}", vps_b64, sps_b64, pps_b64))
        } else {
            None
        }
    }

    fn inspect_and_cache_params(&self, packet: &RtpPacket) {
        let payload = packet.payload();
        if payload.is_empty() {
            return;
        }

        // Fast-path read lock: skip allocation and RTP packet rebuild if parameter set is unchanged
        {
            let ps = self.param_sets.read().unwrap();
            if !ps.rtp_packets.is_empty() {
                if !self.is_hevc {
                    let nalu_type = payload[0] & 0x1F;
                    if (nalu_type == 7 && ps.h264_sps.as_deref() == Some(payload))
                        || (nalu_type == 8 && ps.h264_pps.as_deref() == Some(payload))
                    {
                        return;
                    }
                    if nalu_type == 24 {
                        let all_match = iter_h264_stap_a(payload).all(|nal| {
                            if nal.is_empty() {
                                return true;
                            }
                            match nal[0] & 0x1F {
                                7 => ps.h264_sps.as_deref() == Some(nal),
                                8 => ps.h264_pps.as_deref() == Some(nal),
                                _ => true,
                            }
                        });
                        if all_match {
                            return;
                        }
                    }
                } else {
                    let nalu_type = (payload[0] >> 1) & 0x3F;
                    if (nalu_type == 32 && ps.h265_vps.as_deref() == Some(payload))
                        || (nalu_type == 33 && ps.h265_sps.as_deref() == Some(payload))
                        || (nalu_type == 34 && ps.h265_pps.as_deref() == Some(payload))
                    {
                        return;
                    }
                    if nalu_type == 48 {
                        let all_match = iter_h265_ap(payload).all(|nal| {
                            if nal.is_empty() {
                                return true;
                            }
                            match (nal[0] >> 1) & 0x3F {
                                32 => ps.h265_vps.as_deref() == Some(nal),
                                33 => ps.h265_sps.as_deref() == Some(nal),
                                34 => ps.h265_pps.as_deref() == Some(nal),
                                _ => true,
                            }
                        });
                        if all_match {
                            return;
                        }
                    }
                }
            }
        }

        let mut ps = self.param_sets.write().unwrap();
        let mut changed = false;
        if !self.is_hevc {
            let nalu_type = payload[0] & 0x1F;
            if nalu_type == 7 {
                if ps.h264_sps.as_deref() != Some(payload) {
                    ps.h264_sps = Some(payload.to_vec());
                    changed = true;
                }
            } else if nalu_type == 8 {
                if ps.h264_pps.as_deref() != Some(payload) {
                    ps.h264_pps = Some(payload.to_vec());
                    changed = true;
                }
            } else if nalu_type == 24 {
                for nal in iter_h264_stap_a(payload) {
                    if !nal.is_empty() {
                        let sub_type = nal[0] & 0x1F;
                        if sub_type == 7 && ps.h264_sps.as_deref() != Some(nal) {
                            ps.h264_sps = Some(nal.to_vec());
                            changed = true;
                        } else if sub_type == 8 && ps.h264_pps.as_deref() != Some(nal) {
                            ps.h264_pps = Some(nal.to_vec());
                            changed = true;
                        }
                    }
                }
            }
            if (changed || ps.rtp_packets.is_empty())
                && let (Some(sps), Some(pps)) = (&ps.h264_sps, &ps.h264_pps)
            {
                let stap_a = build_h264_stap_a(sps, pps);
                let rtp = RtpPacket::create(packet.payload_type, packet.sequence_number, packet.timestamp, packet.ssrc, false, &stap_a);
                ps.rtp_packets = vec![rtp];
            }
        } else {
            let nalu_type = (payload[0] >> 1) & 0x3F;
            if nalu_type == 32 {
                if ps.h265_vps.as_deref() != Some(payload) {
                    ps.h265_vps = Some(payload.to_vec());
                    changed = true;
                }
            } else if nalu_type == 33 {
                if ps.h265_sps.as_deref() != Some(payload) {
                    ps.h265_sps = Some(payload.to_vec());
                    changed = true;
                }
            } else if nalu_type == 34 {
                if ps.h265_pps.as_deref() != Some(payload) {
                    ps.h265_pps = Some(payload.to_vec());
                    changed = true;
                }
            } else if nalu_type == 48 {
                for nal in iter_h265_ap(payload) {
                    if !nal.is_empty() {
                        let sub_type = (nal[0] >> 1) & 0x3F;
                        if sub_type == 32 && ps.h265_vps.as_deref() != Some(nal) {
                            ps.h265_vps = Some(nal.to_vec());
                            changed = true;
                        } else if sub_type == 33 && ps.h265_sps.as_deref() != Some(nal) {
                            ps.h265_sps = Some(nal.to_vec());
                            changed = true;
                        } else if sub_type == 34 && ps.h265_pps.as_deref() != Some(nal) {
                            ps.h265_pps = Some(nal.to_vec());
                            changed = true;
                        }
                    }
                }
            }
            if changed || ps.rtp_packets.is_empty() {
                let mut rtp_pkts = Vec::new();
                if let Some(ref vps) = ps.h265_vps {
                    rtp_pkts.push(RtpPacket::create(packet.payload_type, packet.sequence_number, packet.timestamp, packet.ssrc, false, vps));
                }
                if let Some(ref sps) = ps.h265_sps {
                    rtp_pkts.push(RtpPacket::create(packet.payload_type, packet.sequence_number.wrapping_add(1), packet.timestamp, packet.ssrc, false, sps));
                }
                if let Some(ref pps) = ps.h265_pps {
                    rtp_pkts.push(RtpPacket::create(packet.payload_type, packet.sequence_number.wrapping_add(2), packet.timestamp, packet.ssrc, false, pps));
                }
                if !rtp_pkts.is_empty() {
                    ps.rtp_packets = rtp_pkts;
                }
            }
        }
    }
}

/// Zero-allocation iterator over NAL slices inside an H.264 STAP-A payload.
pub fn iter_h264_stap_a(payload: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut idx = if payload.len() >= 3 && (payload[0] & 0x1F) == 24 {
        1
    } else {
        payload.len()
    };
    std::iter::from_fn(move || {
        if idx + 2 > payload.len() {
            return None;
        }
        let nlen = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
        idx += 2;
        if nlen > 0 && idx + nlen <= payload.len() {
            let nal = &payload[idx..idx + nlen];
            idx += nlen;
            Some(nal)
        } else {
            idx = payload.len();
            None
        }
    })
}

pub fn unpack_h264_stap_a(payload: &[u8]) -> Vec<Vec<u8>> {
    iter_h264_stap_a(payload).map(|s| s.to_vec()).collect()
}

pub fn extract_h264_sps_pps(fmtp: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    if let Some(pos) = fmtp.find("sprop-parameter-sets=") {
        let after = &fmtp[pos + "sprop-parameter-sets=".len()..];
        let val = after.split(';').next()?.trim();
        let (sps_b64, pps_b64) = val.split_once(',')?;
        let sps = base64::engine::general_purpose::STANDARD
            .decode(sps_b64.trim())
            .ok()?;
        let pps = base64::engine::general_purpose::STANDARD
            .decode(pps_b64.trim())
            .ok()?;
        return Some((sps, pps));
    }
    None
}

pub fn extract_h265_vps_sps_pps(fmtp: &str) -> Option<(Vec<u8>, Vec<u8>, Vec<u8>)> {
    let mut vps = None;
    let mut sps = None;
    let mut pps = None;

    for part in fmtp.split(';') {
        let part = part.trim();
        if let Some((k, v)) = part.split_once('=') {
            match k.trim() {
                "sprop-vps" => {
                    vps = base64::engine::general_purpose::STANDARD
                        .decode(v.trim())
                        .ok();
                }
                "sprop-sps" => {
                    sps = base64::engine::general_purpose::STANDARD
                        .decode(v.trim())
                        .ok();
                }
                "sprop-pps" => {
                    pps = base64::engine::general_purpose::STANDARD
                        .decode(v.trim())
                        .ok();
                }
                _ => {}
            }
        }
    }

    if let (Some(v), Some(s), Some(p)) = (vps, sps, pps) {
        Some((v, s, p))
    } else {
        None
    }
}

pub fn build_h264_stap_a(sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(1 + 2 + sps.len() + 2 + pps.len());
    payload.push(0x78); // STAP-A header: F=0, NRI=3, Type=24
    payload.extend_from_slice(&(sps.len() as u16).to_be_bytes());
    payload.extend_from_slice(sps);
    payload.extend_from_slice(&(pps.len() as u16).to_be_bytes());
    payload.extend_from_slice(pps);
    payload
}

pub fn build_h265_ap(vps: &[u8], sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mut payload = Vec::with_capacity(2 + 2 + vps.len() + 2 + sps.len() + 2 + pps.len());
    payload.push(0x60); // AP header byte 1: Type=48 << 1
    payload.push(0x01); // AP header byte 2: LayerId=0, TID=1
    payload.extend_from_slice(&(vps.len() as u16).to_be_bytes());
    payload.extend_from_slice(vps);
    payload.extend_from_slice(&(sps.len() as u16).to_be_bytes());
    payload.extend_from_slice(sps);
    payload.extend_from_slice(&(pps.len() as u16).to_be_bytes());
    payload.extend_from_slice(pps);
    payload
}

/// Zero-allocation iterator over NAL slices inside an H.265 Aggregation Packet (AP).
pub fn iter_h265_ap(payload: &[u8]) -> impl Iterator<Item = &[u8]> {
    let mut idx = if payload.len() >= 4 && ((payload[0] >> 1) & 0x3F) == 48 {
        2
    } else {
        payload.len()
    };
    std::iter::from_fn(move || {
        if idx + 2 > payload.len() {
            return None;
        }
        let nlen = u16::from_be_bytes([payload[idx], payload[idx + 1]]) as usize;
        idx += 2;
        if nlen > 0 && idx + nlen <= payload.len() {
            let nal = &payload[idx..idx + nlen];
            idx += nlen;
            Some(nal)
        } else {
            idx = payload.len();
            None
        }
    })
}

pub fn unpack_h265_ap(payload: &[u8]) -> Vec<Vec<u8>> {
    iter_h265_ap(payload).map(|s| s.to_vec()).collect()
}

/// Return `ps_pkt` with its RTP timestamp rewritten to `timestamp`.
///
/// The cached STAP-A holds the timestamp of the packet that first delivered the
/// SPS/PPS, which can be minutes old. Consumers prepend it before a current
/// keyframe, so the timestamp must be aligned to keep the RTP timeline
/// monotonic across the replay.
/// Param-set RTP packets with timestamps aligned to `timestamp`.
///
/// The cached STAP-A carries the RTP timestamp from when the SPS/PPS were
/// first seen, which can be arbitrarily old. Callers that prepend these
/// packets before a current keyframe must align the timestamp, otherwise
/// consumers observe a large forward jump in the RTP timeline.
fn align_param_set_timestamp(ps_pkt: &RtpPacket, timestamp: u32) -> RtpPacket {
    align_param_set(ps_pkt, timestamp, ps_pkt.sequence_number)
}

/// Param-set RTP packets aligned to an anchor packet: the timestamp matches
/// the anchor's timestamp and the sequence number is `seq` (callers pass
/// `anchor.seq - 1` so the replayed stream is contiguous with the keyframe
/// packets that follow — a stale high/low sequence gap here makes consumers
/// treat the following keyframe fragments as losses and skip to the next
/// GOP, adding a full keyframe interval of startup latency).
fn align_param_set(ps_pkt: &RtpPacket, timestamp: u32, seq: u16) -> RtpPacket {
    if ps_pkt.timestamp == timestamp && ps_pkt.sequence_number == seq {
        return ps_pkt.clone();
    }
    if ps_pkt.raw.len() >= 12 {
        let mut buf = BytesMut::from(&ps_pkt.raw[..]);
        buf[2..4].copy_from_slice(&seq.to_be_bytes());
        buf[4..8].copy_from_slice(&timestamp.to_be_bytes());
        return RtpPacket {
            sequence_number: seq,
            timestamp,
            raw: buf.freeze(),
            ..ps_pkt.clone()
        };
    }
    RtpPacket::create(
        ps_pkt.payload_type,
        seq,
        timestamp,
        ps_pkt.ssrc,
        ps_pkt.marker,
        ps_pkt.payload(),
    )
}

pub fn is_keyframe_or_param_set(is_hevc: bool, payload: &[u8]) -> (bool, bool) {
    if payload.is_empty() {
        return (false, false);
    }
    if is_hevc {
        let nalu_type = (payload[0] >> 1) & 0x3F;
        if nalu_type == 32 || nalu_type == 33 || nalu_type == 34 || nalu_type == 48 {
            return (false, true); // VPS, SPS, PPS, or AP
        }
        if (19..=21).contains(&nalu_type) {
            return (true, false); // IDR / CRA
        }
        if nalu_type == 49 && payload.len() >= 3 {
            let start = (payload[2] & 0x80) != 0;
            let fu_type = payload[2] & 0x3F;
            if (19..=21).contains(&fu_type) {
                return (start, false);
            }
        }
    } else {
        let nalu_type = payload[0] & 0x1F;
        if nalu_type == 7 || nalu_type == 8 || nalu_type == 24 {
            return (false, true); // SPS, PPS, or STAP-A
        }
        if nalu_type == 5 {
            return (true, false); // IDR slice
        }
        if nalu_type == 28 && payload.len() >= 2 {
            let start = (payload[1] & 0x80) != 0;
            let fu_type = payload[1] & 0x1F;
            if fu_type == 5 {
                return (start, false);
            }
        }
    }
    (false, false)
}

pub fn rtp_packets_to_annex_b(is_hevc: bool, packets: &[RtpPacket]) -> Vec<u8> {
    let est_cap: usize = packets.iter().map(|p| p.payload_len + 4).sum();
    let mut annex_b = Vec::with_capacity(est_cap);
    let mut fu_start_offset: Option<usize> = None;

    for pkt in packets {
        let payload = pkt.payload();
        if payload.is_empty() {
            continue;
        }

        if !is_hevc {
            let nal_type = payload[0] & 0x1F;
            if (1..=23).contains(&nal_type) {
                if let Some(pos) = fu_start_offset.take() {
                    annex_b.truncate(pos);
                }
                annex_b.extend_from_slice(&[0, 0, 0, 1]);
                annex_b.extend_from_slice(payload);
            } else if nal_type == 24 {
                if let Some(pos) = fu_start_offset.take() {
                    annex_b.truncate(pos);
                }
                for nal in iter_h264_stap_a(payload) {
                    if !nal.is_empty() {
                        annex_b.extend_from_slice(&[0, 0, 0, 1]);
                        annex_b.extend_from_slice(nal);
                    }
                }
            } else if nal_type == 28 && payload.len() >= 2 {
                let s_bit = (payload[1] & 0x80) != 0;
                let e_bit = (payload[1] & 0x40) != 0;
                let inner_type = payload[1] & 0x1F;

                if s_bit {
                    if let Some(pos) = fu_start_offset.take() {
                        annex_b.truncate(pos);
                    }
                    let start = annex_b.len();
                    annex_b.extend_from_slice(&[0, 0, 0, 1]);
                    annex_b.push((payload[0] & 0xE0) | inner_type);
                    annex_b.extend_from_slice(&payload[2..]);
                    if !e_bit {
                        fu_start_offset = Some(start);
                    }
                } else if fu_start_offset.is_some() {
                    annex_b.extend_from_slice(&payload[2..]);
                    if e_bit {
                        fu_start_offset = None;
                    }
                }
            }
        } else {
            let nal_type = (payload[0] >> 1) & 0x3F;
            if nal_type < 48 {
                if let Some(pos) = fu_start_offset.take() {
                    annex_b.truncate(pos);
                }
                annex_b.extend_from_slice(&[0, 0, 0, 1]);
                annex_b.extend_from_slice(payload);
            } else if nal_type == 48 {
                if let Some(pos) = fu_start_offset.take() {
                    annex_b.truncate(pos);
                }
                for nal in iter_h265_ap(payload) {
                    if !nal.is_empty() {
                        annex_b.extend_from_slice(&[0, 0, 0, 1]);
                        annex_b.extend_from_slice(nal);
                    }
                }
            } else if nal_type == 49 && payload.len() >= 3 {
                let s_bit = (payload[2] & 0x80) != 0;
                let e_bit = (payload[2] & 0x40) != 0;
                let inner_type = payload[2] & 0x3F;

                if s_bit {
                    if let Some(pos) = fu_start_offset.take() {
                        annex_b.truncate(pos);
                    }
                    let start = annex_b.len();
                    annex_b.extend_from_slice(&[0, 0, 0, 1]);
                    annex_b.push((payload[0] & 0x81) | (inner_type << 1));
                    annex_b.push(payload[1]);
                    annex_b.extend_from_slice(&payload[3..]);
                    if !e_bit {
                        fu_start_offset = Some(start);
                    }
                } else if fu_start_offset.is_some() {
                    annex_b.extend_from_slice(&payload[3..]);
                    if e_bit {
                        fu_start_offset = None;
                    }
                }
            }
        }
    }

    if let Some(pos) = fu_start_offset {
        annex_b.truncate(pos);
    }
    annex_b
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_track_h264_sps_pps_caching() {
        let codec = Codec::new_h264();
        let track = Track::new(codec, MediaKind::Video, 100);

        // Initially no parameter sets
        assert!(track.get_param_sets().is_empty());
        assert!(track.get_sprop().is_none());

        // Send SPS (NAL type 7)
        let sps_payload = vec![0x67, 0x42, 0x00, 0x1f, 0x96, 0x54, 0x05, 0x01, 0xed];
        let sps_pkt = RtpPacket::create(96, 1, 1000, 0x1234, false, &sps_payload);
        track.send(sps_pkt);

        // Send PPS (NAL type 8)
        let pps_payload = vec![0x68, 0xce, 0x38, 0x80];
        let pps_pkt = RtpPacket::create(96, 2, 1000, 0x1234, false, &pps_payload);
        track.send(pps_pkt);

        // Track should now have cached STAP-A packet and sprop string
        let ps = track.get_param_sets();
        assert_eq!(ps.len(), 1);
        let stap_payload = ps[0].payload();
        assert_eq!(stap_payload[0] & 0x1F, 24); // STAP-A

        let sprop = track.get_sprop().expect("sprop should be generated");
        assert!(sprop.starts_with("sprop-parameter-sets="));
        assert!(sprop.contains(","));
    }

    #[test]
    fn test_track_fmtp_init() {
        let mut codec = Codec::new_h264();
        codec.fmtp = Some("packetization-mode=1;sprop-parameter-sets=Z0IAKeNQDwBE/LgLcBAQFA==,aM48gA==".to_string());
        let track = Track::new(codec, MediaKind::Video, 100);

        let ps = track.get_param_sets();
        assert_eq!(ps.len(), 1);
        let stap_payload = ps[0].payload();
        assert_eq!(stap_payload[0] & 0x1F, 24);

        let sprop = track.get_sprop().expect("sprop should exist from fmtp");
        assert!(sprop.contains("Z0IAKeNQDwBE/LgLcBAQFA=="));
    }

    #[test]
    fn test_track_gop_caching_and_replay() {
        let codec = Codec::new_h264();
        let track = Track::new(codec, MediaKind::Video, 100);

        // Pre-cache SPS / PPS
        let sps_payload = vec![0x67, 0x42, 0x00, 0x1f, 0x96, 0x54, 0x05, 0x01, 0xed];
        track.send(RtpPacket::create(96, 1, 1000, 0x1234, false, &sps_payload));
        let pps_payload = vec![0x68, 0xce, 0x38, 0x80];
        track.send(RtpPacket::create(96, 2, 1000, 0x1234, false, &pps_payload));

        // Send Keyframe (IDR slice: NAL type 5)
        let idr_payload = vec![0x65, 0x88, 0x84, 0x00, 0x10];
        track.send(RtpPacket::create(96, 3, 3000, 0x1234, true, &idr_payload));

        // Send P-frame (NAL type 1)
        let p1_payload = vec![0x41, 0x9a, 0x12, 0x34];
        track.send(RtpPacket::create(96, 4, 6000, 0x1234, true, &p1_payload));

        // Send second P-frame
        let p2_payload = vec![0x41, 0x9a, 0x56, 0x78];
        track.send(RtpPacket::create(96, 5, 9000, 0x1234, true, &p2_payload));

        let gop = track.get_gop_packets();
        assert_eq!(gop.len(), 4); // STAP-A parameter set + IDR + P1 + P2
        // The cached STAP-A must carry the keyframe's timestamp, not the
        // timestamp from when the SPS/PPS were first seen (1000).
        assert_eq!(gop[0].timestamp, 3000);
        // ...and a sequence number contiguous with the keyframe packets:
        // STAP-A at keyframe_seq - 1, so consumers that replay the cache see
        // an uninterrupted sequence (a gap here makes them skip the keyframe).
        assert_eq!(gop[0].sequence_number, 2);
        assert_eq!(gop[1].sequence_number, 3);
        assert_eq!(gop[2].sequence_number, 4);
        assert_eq!(gop[3].sequence_number, 5);

        let kf = track.get_keyframe_packets();
        assert_eq!(kf.len(), 2); // STAP-A parameter set + IDR
        assert_eq!(kf[1].timestamp, 3000);

        // Send next Keyframe at timestamp 12000
        let idr2_payload = vec![0x65, 0x88, 0x84, 0x00, 0x20];
        track.send(RtpPacket::create(96, 6, 12000, 0x1234, true, &idr2_payload));

        let gop2 = track.get_gop_packets();
        assert_eq!(gop2.len(), 2); // STAP-A + new IDR
        assert_eq!(gop2[0].timestamp, 12000);
        assert_eq!(gop2[1].timestamp, 12000);
        // New keyframe rebases the cached STAP-A's sequence number again.
        assert_eq!(gop2[0].sequence_number, 5);
        assert_eq!(gop2[1].sequence_number, 6);

        // Aligned param sets follow the requested timestamp and rebase the
        // sequence number relative to the anchor packet (contiguous replay).
        let aligned = track.get_param_sets_aligned(12000, 42);
        assert_eq!(aligned.len(), 1);
        assert_eq!(aligned[0].timestamp, 12000);
        assert_eq!(aligned[0].sequence_number, 41);
        // The rewritten bytes must parse back to the same header fields.
        assert!(RtpPacket::parse(aligned[0].raw.clone()).is_some());
        let parsed = RtpPacket::parse(aligned[0].raw.clone()).unwrap();
        assert_eq!(parsed.sequence_number, 41);
        assert_eq!(parsed.timestamp, 12000);
    }

    #[test]
    fn test_track_gop_multi_slice_keyframe_keeps_all_slices() {
        // Regression: cameras that encode a keyframe as multiple IDR slices
        // (each slice a separate type-5 NAL with the same RTP timestamp) must
        // keep *all* slices in the GOP cache. The old logic cleared the cache
        // on every type-5 packet, leaving only the last slice — new WebRTC
        // consumers replayed a truncated keyframe and saw green macroblocks.
        let codec = Codec::new_h264();
        let track = Track::new(codec, MediaKind::Video, 100);

        // Pre-cache SPS / PPS
        let sps_payload = vec![0x67, 0x42, 0x00, 0x1f, 0x96, 0x54, 0x05, 0x01, 0xed];
        track.send(RtpPacket::create(96, 1, 1000, 0x1234, false, &sps_payload));
        let pps_payload = vec![0x68, 0xce, 0x38, 0x80];
        track.send(RtpPacket::create(96, 2, 1000, 0x1234, false, &pps_payload));

        // Multi-slice IDR: three type-5 NALs, all timestamp 5000,
        // marker only on the last slice.
        let slice1 = vec![0x65, 0x88, 0x84, 0x00, 0x01];
        let slice2 = vec![0x65, 0x88, 0x84, 0x00, 0x02];
        let slice3 = vec![0x65, 0x88, 0x84, 0x00, 0x03];
        track.send(RtpPacket::create(96, 3, 5000, 0x1234, false, &slice1));
        track.send(RtpPacket::create(96, 4, 5000, 0x1234, false, &slice2));
        track.send(RtpPacket::create(96, 5, 5000, 0x1234, true, &slice3));

        // A trailing P-frame in the same access unit's GOP
        let p1 = vec![0x41, 0x9a, 0x12, 0x34];
        track.send(RtpPacket::create(96, 6, 8000, 0x1234, true, &p1));

        let gop = track.get_gop_packets();
        // STAP-A + 3 IDR slices + P1 = 5 packets
        assert_eq!(gop.len(), 5, "all IDR slices must survive in the GOP cache");
        // First packet is the aligned STAP-A
        assert_eq!(gop[0].timestamp, 5000);
        // The three slices follow, in order
        assert_eq!(gop[1].payload()[4], 0x01);
        assert_eq!(gop[2].payload()[4], 0x02);
        assert_eq!(gop[3].payload()[4], 0x03);
        // P-frame last
        assert_eq!(gop[4].payload()[0] & 0x1F, 1);

        // keyframe_packets must return only the keyframe portion (STAP-A + 3 slices)
        let kf = track.get_keyframe_packets();
        assert_eq!(kf.len(), 4);
        assert_eq!(kf[3].payload()[4], 0x03);

        // A new keyframe at a different timestamp must reset the cache
        let idr2 = vec![0x65, 0x88, 0x84, 0x00, 0xFF];
        track.send(RtpPacket::create(96, 7, 12000, 0x1234, true, &idr2));
        let gop2 = track.get_gop_packets();
        assert_eq!(gop2.len(), 2, "new access unit clears the old GOP");
        assert_eq!(gop2[0].timestamp, 12000);
        assert_eq!(gop2[1].payload()[4], 0xFF);
    }

    #[test]
    fn test_rtp_packets_to_annex_b_conversion() {
        let sps = vec![0x67, 0x42, 0x00, 0x1f];
        let pps = vec![0x68, 0xce, 0x38, 0x80];
        let stap_a = build_h264_stap_a(&sps, &pps);
        let stap_pkt = RtpPacket::create(96, 1, 1000, 0x1234, false, &stap_a);

        // Single NAL IDR packet
        let idr = vec![0x65, 0x88, 0x84, 0x00, 0x10];
        let idr_pkt = RtpPacket::create(96, 2, 1000, 0x1234, true, &idr);

        let annex_b = rtp_packets_to_annex_b(false, &[stap_pkt, idr_pkt]);
        // Expect [0, 0, 0, 1] + SPS + [0, 0, 0, 1] + PPS + [0, 0, 0, 1] + IDR
        assert!(annex_b.starts_with(&[0, 0, 0, 1, 0x67]));
        assert!(annex_b.contains(&0x68));
        assert!(annex_b.contains(&0x65));
    }

    #[test]
    fn test_track_gop_cache_byte_bound() {
        let codec = Codec::new_h264();
        let track = Track::new(codec, MediaKind::Video, 100);

        // IDR Keyframe
        let idr = vec![0x65; 1000];
        track.send(RtpPacket::create(96, 1, 1000, 0x1234, true, &idr));
        assert_eq!(track.get_gop_packets().len(), 1);

        // Push large P-frames up to 2MB limit
        // Each packet is ~500KB
        let huge_p = vec![0x41; 500_000];
        track.send(RtpPacket::create(96, 2, 2000, 0x1234, true, &huge_p)); // ~500KB
        track.send(RtpPacket::create(96, 3, 3000, 0x1234, true, &huge_p)); // ~1MB
        track.send(RtpPacket::create(96, 4, 4000, 0x1234, true, &huge_p)); // ~1.5MB
        track.send(RtpPacket::create(96, 5, 5000, 0x1234, true, &huge_p)); // ~2MB
        assert_eq!(track.get_gop_packets().len(), 5);

        // Next 500KB packet would exceed 2MB bound (MAX_GOP_BYTES) -> rejected from cache
        track.send(RtpPacket::create(96, 6, 6000, 0x1234, true, &huge_p));
        assert_eq!(track.get_gop_packets().len(), 5);
    }

    #[test]
    fn test_iter_stap_a_and_ap() {
        let sps = vec![0x67, 0x42, 0x00, 0x1f];
        let pps = vec![0x68, 0xce, 0x38, 0x80];
        let stap = build_h264_stap_a(&sps, &pps);
        let slices: Vec<&[u8]> = iter_h264_stap_a(&stap).collect();
        assert_eq!(slices, vec![sps.as_slice(), pps.as_slice()]);
        assert_eq!(unpack_h264_stap_a(&stap), vec![sps.clone(), pps.clone()]);

        let vps = vec![0x40, 0x01, 0x0c, 0x01];
        let h265_sps = vec![0x42, 0x01, 0x01, 0x01];
        let h265_pps = vec![0x44, 0x01, 0xc0, 0x73];
        let ap = build_h265_ap(&vps, &h265_sps, &h265_pps);
        let ap_slices: Vec<&[u8]> = iter_h265_ap(&ap).collect();
        assert_eq!(ap_slices, vec![vps.as_slice(), h265_sps.as_slice(), h265_pps.as_slice()]);
        assert_eq!(unpack_h265_ap(&ap), vec![vps, h265_sps, h265_pps]);
    }

    #[test]
    fn test_rtp_packets_to_annex_b_fua_and_incomplete_rollback() {
        // Complete FU-A IDR (S=1 then E=1) followed by an incomplete trailing FU-A (S=1 only)
        let fu_start = RtpPacket::create(96, 1, 1000, 1, false, &[0x7C, 0x85, 0x11, 0x22]);
        let fu_end = RtpPacket::create(96, 2, 1000, 1, true, &[0x7C, 0x45, 0x33, 0x44]);
        let fu_dangling = RtpPacket::create(96, 3, 2000, 1, false, &[0x7C, 0x81, 0x99, 0x88]);

        let annex_b = rtp_packets_to_annex_b(false, &[fu_start, fu_end, fu_dangling]);
        assert_eq!(annex_b, vec![0, 0, 0, 1, 0x65, 0x11, 0x22, 0x33, 0x44]);
    }

    #[test]
    fn test_track_gop_disabled_still_caches_param_sets() {
        let track = Track::new_with_gop(Codec::new_h264(), MediaKind::Video, 100, false);

        let sps = vec![0x67, 0x42, 0x00, 0x1f];
        let pps = vec![0x68, 0xce, 0x38, 0x80];
        let idr = vec![0x65; 128];

        track.send(RtpPacket::create(96, 1, 1000, 0x1234, false, &sps));
        track.send(RtpPacket::create(96, 2, 1000, 0x1234, false, &pps));
        track.send(RtpPacket::create(96, 3, 1000, 0x1234, true, &idr));

        let cached_ps = track.get_param_sets();
        assert!(!cached_ps.is_empty(), "SPS/PPS must still cache when gop_cache is off");
        assert!(track.get_gop_packets().is_empty(), "GOP frames must not be cached when gop_cache is off");
    }
}
