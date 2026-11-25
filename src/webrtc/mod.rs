pub mod rustrtc_backend;
pub mod sps_vui;

use crate::core::MediaKind;
use crate::streams::Stream;
use anyhow::Result;

use bytes::{BufMut, Bytes, BytesMut};
use std::net::IpAddr;
use std::sync::Arc;
use tracing::debug;

#[derive(Clone)]
pub enum ActivePeerConnection {
    RustRtc(Arc<rustrtc_backend::RustRtcSession>),
}

impl ActivePeerConnection {
    pub async fn add_ice_candidate(&self, cand_str: &str) -> Result<()> {
        match self {
            ActivePeerConnection::RustRtc(session) => {
                let clean_cand = cand_str.trim().trim_start_matches("a=");
                let parsed = rustrtc::transports::ice::IceCandidate::from_sdp(clean_cand)
                    .map_err(|e| anyhow::anyhow!("Failed to parse ICE candidate: {:?}", e))?;
                session.add_ice_candidate(parsed)?;
            }
        }
        Ok(())
    }

    pub async fn close(&self) {
        match self {
            ActivePeerConnection::RustRtc(session) => {
                session.pc.close();
            }
        }
    }
}

#[derive(Clone)]
pub struct WebRtcManager {
    #[allow(dead_code)]
    pub engine: String,
    candidates: Vec<String>,
    /// Local addresses the WebRTC media sockets bind on (one socket each).
    bind_ips: Vec<IpAddr>,
    #[allow(dead_code)]
    pub rtsp_port: u16,
    #[allow(dead_code)]
    pub ffmpeg_bin: String,
    pub max_payload_size: usize,
    pub sessions: Arc<tokio::sync::RwLock<std::collections::HashMap<String, ActivePeerConnection>>>,
}

impl WebRtcManager {
    pub fn candidates(&self) -> &[String] {
        &self.candidates
    }

    pub fn bind_ips(&self) -> &[IpAddr] {
        &self.bind_ips
    }
    #[allow(dead_code)]
    pub fn new(candidates: Vec<String>, rtsp_port: u16, ffmpeg_bin: String, engine: String) -> Self {
        Self::with_max_payload_size(candidates, Vec::new(), rtsp_port, ffmpeg_bin, engine, 1200)
    }

    pub fn with_max_payload_size(
        candidates: Vec<String>,
        bind_ips: Vec<IpAddr>,
        rtsp_port: u16,
        ffmpeg_bin: String,
        engine: String,
        max_payload_size: usize,
    ) -> Self {
        Self {
            engine,
            candidates,
            bind_ips,
            rtsp_port,
            ffmpeg_bin,
            max_payload_size,
            sessions: Arc::new(tokio::sync::RwLock::new(std::collections::HashMap::new())),
        }
    }

    pub async fn handle_whep(
        &self,
        stream: Arc<Stream>,
        offer_sdp: &str,
    ) -> Result<(String, ActivePeerConnection)> {
        let tracks = stream.get_tracks().await;
        let is_stream_hevc = tracks.iter().any(|t| {
            t.kind == MediaKind::Video
                && (t.codec.name.to_uppercase().contains("265")
                    || t.codec.name.to_uppercase().contains("HEVC"))
        });

        let offer_upper = offer_sdp.to_uppercase();
        let offer_has_hevc = offer_upper.contains("H265") || offer_upper.contains("HEVC");

        if is_stream_hevc && !offer_has_hevc {
            anyhow::bail!(
                "Camera stream is H.265 (HEVC), but this browser does not support WebRTC H.265. Please view the H.264 sub-stream ({}_sub) or use a browser with HEVC WebRTC enabled (e.g. Safari).",
                stream.name
            );
        }

        let (rustrtc_session, answer_sdp) = rustrtc_backend::RustRtcSession::create(
            Arc::clone(&stream),
            offer_sdp,
            &self.candidates,
            &self.bind_ips,
            self.max_payload_size,
        )
        .await?;
        rustrtc_session.start_forwarding(Arc::clone(&stream), is_stream_hevc, &answer_sdp, self.max_payload_size);
        let session_id = rustrtc_session.session_id.clone();
        let mut keeper_rx = rustrtc_session.close_tx.subscribe();
        let session_arc = Arc::new(rustrtc_session);
        let active_pc = ActivePeerConnection::RustRtc(Arc::clone(&session_arc));
        {
            let mut guard = self.sessions.write().await;
            guard.insert(session_id.clone(), active_pc.clone());
        }
        let sessions_clone = Arc::clone(&self.sessions);
        let sid = session_id;
        let pc_holder = active_pc.clone();
        tokio::spawn(async move {
            let _ = keeper_rx.recv().await;
            debug!(session = %sid, "WebRTC session closed, removing from active sessions");
            {
                let mut guard = sessions_clone.write().await;
                guard.remove(&sid);
            }
            pc_holder.close().await;
        });
        Ok((answer_sdp, active_pc))
    }
}

pub(crate) fn find_negotiated_video_pt(sdp: &str, is_hevc: bool, is_high: bool, default_pt: u8) -> u8 {
    let mut rtpmap: Vec<(u8, String)> = Vec::new();
    let mut fmtp: Vec<(u8, String)> = Vec::new();

    for line in sdp.lines() {
        let line = line.trim();
        if let Some(r) = line.strip_prefix("a=rtpmap:") {
            if let Some((pt_str, rest)) = r.split_once(' ')
                && let Ok(pt) = pt_str.parse::<u8>()
            {
                rtpmap.push((pt, rest.to_uppercase()));
            }
        } else if let Some(f) = line.strip_prefix("a=fmtp:")
            && let Some((pt_str, rest)) = f.split_once(' ')
            && let Ok(pt) = pt_str.parse::<u8>()
        {
            fmtp.push((pt, rest.to_string()));
        }
    }

    if is_hevc {
        // Prefer Main Profile (profile-id=1) when multiple H.265 payload types are offered
        for (pt, name) in &rtpmap {
            if name.contains("H265") || name.contains("HEVC") {
                let is_profile_1 = fmtp
                    .iter()
                    .find(|(fpt, _)| fpt == pt)
                    .is_none_or(|(_, params)| {
                        params.contains("profile-id=1") || !params.contains("profile-id=")
                    });
                if is_profile_1 {
                    return *pt;
                }
            }
        }
        for (pt, name) in &rtpmap {
            if name.contains("H265") || name.contains("HEVC") {
                return *pt;
            }
        }
        return default_pt;
    }

    if is_high {
        for (pt, params) in &fmtp {
            if params.contains("6400") {
                return *pt;
            }
        }
    } else {
        for (pt, params) in &fmtp {
            if params.contains("42") {
                return *pt;
            }
        }
    }

    for (pt, name) in &rtpmap {
        if name.contains("H264") {
            return *pt;
        }
    }

    default_pt
}

pub(crate) fn find_negotiated_audio_pt(sdp: &str, default_pt: u8) -> u8 {
    for line in sdp.lines() {
        let line = line.trim();
        if let Some(r) = line.strip_prefix("a=rtpmap:")
            && let Some((pt_str, rest)) = r.split_once(' ')
            && let Ok(pt) = pt_str.parse::<u8>()
        {
            let upper = rest.to_uppercase();
            if default_pt == 111 && upper.contains("OPUS") {
                return pt;
            } else if default_pt == 8 && upper.contains("PCMA") {
                return pt;
            } else if default_pt == 0 && upper.contains("PCMU") {
                return pt;
            }
        }
    }
    default_pt
}

pub(crate) fn is_audio_active(sdp: &str) -> bool {
    for line in sdp.lines() {
        let line = line.trim();
        if let Some(r) = line.strip_prefix("m=audio ")
            && let Some((port_str, _)) = r.split_once(' ')
            && port_str != "0"
        {
            return true;
        }
    }
    false
}

#[allow(unused_imports)]
pub use crate::core::{
    build_h264_stap_a, build_h265_ap, extract_h264_sps_pps, extract_h265_vps_sps_pps,
    is_keyframe_or_param_set, unpack_h265_ap,
};

/// Forward WebRTC video payload directly into a sink closure without allocating intermediate vectors.
/// Passes through with zero-copy `raw.slice(..)` when the payload fits within `max_chunk` (default 1200),
/// preventing unnecessary SRTP packet doubling and avoiding heap allocations on live streams.
pub fn forward_webrtc_payload<F: FnMut(Bytes, bool) -> bool>(
    is_hevc: bool,
    raw_packet: &Bytes,
    payload_offset: usize,
    payload_len: usize,
    marker: bool,
    max_chunk: usize,
    mut emit: F,
) -> bool {
    forward_webrtc_payload_inner(
        is_hevc,
        raw_packet,
        payload_offset,
        payload_len,
        marker,
        max_chunk,
        &mut emit,
    )
}

fn forward_webrtc_payload_inner(
    is_hevc: bool,
    raw_packet: &Bytes,
    payload_offset: usize,
    payload_len: usize,
    marker: bool,
    max_chunk: usize,
    emit: &mut dyn FnMut(Bytes, bool) -> bool,
) -> bool {
    if payload_len == 0 || payload_offset + payload_len > raw_packet.len() {
        return true;
    }
    let payload = &raw_packet[payload_offset..payload_offset + payload_len];

    // For H.265, unpack Aggregation Packets (NAL 48) into individual Single NAL Unit packets
    // so SRST WebRTC receivers (Chromium/Safari) decode VPS/SPS/PPS reliably, and ensure marker=false on parameter sets.
    if is_hevc {
        let nalu_type = (payload[0] >> 1) & 0x3F;
        if nalu_type == 48 {
            let mut offset = 2;
            let mut stack_nals = [(0usize, 0usize); 16];
            let mut stack_len = 0usize;
            let mut overflow_nals: Option<Vec<(usize, usize)>> = None;
            while offset + 2 <= payload_len {
                let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                if size > 0 && offset + size <= payload_len {
                    let entry = (payload_offset + offset, size);
                    if let Some(ref mut vec) = overflow_nals {
                        vec.push(entry);
                    } else if stack_len < stack_nals.len() {
                        stack_nals[stack_len] = entry;
                        stack_len += 1;
                    } else {
                        let mut vec = Vec::with_capacity(24);
                        vec.extend_from_slice(&stack_nals);
                        vec.push(entry);
                        overflow_nals = Some(vec);
                    }
                    offset += size;
                } else {
                    break;
                }
            }
            let sub_slice: &[(usize, usize)] = overflow_nals
                .as_deref()
                .unwrap_or(&stack_nals[..stack_len]);
            let total = sub_slice.len();
            for (i, &(sub_off, sub_len)) in sub_slice.iter().enumerate() {
                let sub_payload = &raw_packet[sub_off..sub_off + sub_len];
                let sub_type = (sub_payload[0] >> 1) & 0x3F;
                let is_ps_or_sei = matches!(sub_type, 32 | 33 | 34 | 39 | 40);
                let sub_marker = if is_ps_or_sei { false } else { marker && i == total - 1 };
                if !forward_webrtc_payload_inner(true, raw_packet, sub_off, sub_len, sub_marker, max_chunk, emit) {
                    return false;
                }
            }
            return true;
        } else if matches!(nalu_type, 32 | 33 | 34 | 39 | 40) && payload_len <= max_chunk {
            return emit(raw_packet.slice(payload_offset..payload_offset + payload_len), false);
        }
    }

    // For H.264, repair junk SPS VUI colour signalling (matrix_coefficients=0
    // "identity"/GBR, transfer_characteristics=0 "reserved") that Chrome's
    // WebRTC receive path honours literally, rendering the stream green-tinted.
    // The MSE path ignores H.264 VUI colour info and already looks correct, so
    // only SPS NALs forwarded over WebRTC are rewritten (see sps_vui docs).
    if !is_hevc {
        let nal_type = payload[0] & 0x1F;
        if nal_type == 7 {
            // Single NAL Unit packet carrying an SPS
            if let Some(rewritten) = sps_vui::rewrite_sps_color_if_junk(payload) {
                return emit(Bytes::from(rewritten), marker);
            }
        } else if nal_type == 24 && payload_len > 3 {
            // STAP-A: may aggregate an SPS sub-NAL. If one needs a rewrite,
            // repacketize the whole STAP-A into single NAL unit packets.
            let mut offset = 1;
            let mut stack_nals = [(0usize, 0usize); 16];
            let mut stack_len = 0usize;
            let mut overflow_nals: Option<Vec<(usize, usize)>> = None;
            while offset + 2 <= payload_len {
                let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                if size > 0 && offset + size <= payload_len {
                    let entry = (payload_offset + offset, size);
                    if let Some(ref mut vec) = overflow_nals {
                        vec.push(entry);
                    } else if stack_len < stack_nals.len() {
                        stack_nals[stack_len] = entry;
                        stack_len += 1;
                    } else {
                        let mut vec = Vec::with_capacity(24);
                        vec.extend_from_slice(&stack_nals);
                        vec.push(entry);
                        overflow_nals = Some(vec);
                    }
                    offset += size;
                } else {
                    break;
                }
            }
            let sub_slice: &[(usize, usize)] = overflow_nals
                .as_deref()
                .unwrap_or(&stack_nals[..stack_len]);
            let mut stack_rewrites: [Option<Vec<u8>>; 16] = Default::default();
            let mut overflow_rewrites: Option<Vec<Option<Vec<u8>>>> = None;
            let mut needs_rewrite = false;
            for (i, &(off, len)) in sub_slice.iter().enumerate() {
                let rw = if (raw_packet[off] & 0x1F) == 7 {
                    let r = sps_vui::rewrite_sps_color_if_junk(&raw_packet[off..off + len]);
                    if r.is_some() {
                        needs_rewrite = true;
                    }
                    r
                } else {
                    None
                };
                if overflow_nals.is_some() {
                    let vec = overflow_rewrites.get_or_insert_with(|| Vec::with_capacity(sub_slice.len()));
                    vec.push(rw);
                } else {
                    stack_rewrites[i] = rw;
                }
            }
            if needs_rewrite {
                let total = sub_slice.len();
                for (i, &(sub_off, sub_len)) in sub_slice.iter().enumerate() {
                    let sub_marker = marker && i == total - 1;
                    let rw_opt = if let Some(ref mut vec) = overflow_rewrites {
                        vec[i].take()
                    } else {
                        stack_rewrites[i].take()
                    };
                    if let Some(rewritten) = rw_opt {
                        if !emit(Bytes::from(rewritten), sub_marker) {
                            return false;
                        }
                    } else if !emit(raw_packet.slice(sub_off..sub_off + sub_len), sub_marker) {
                        return false;
                    }
                }
                return true;
            }
        }
    }

    // Zero-copy passthrough when payload fits within max_chunk
    if payload_len <= max_chunk {
        return emit(raw_packet.slice(payload_offset..payload_offset + payload_len), marker);
    }

    // Re-fragment oversized video payloads only when they exceed max_chunk
    if !is_hevc {
        // H.264 (RFC 6184)
        let nalu_type = payload[0] & 0x1F;
        if nalu_type == 28 && payload_len >= 2 {
            // FU-A packet
            let indicator = payload[0];
            let fu_header = payload[1];
            let s_bit = (fu_header & 0x80) != 0;
            let e_bit = (fu_header & 0x40) != 0;
            let r_and_type = fu_header & 0x3F;

            let data = &payload[2..];
            let chunk_size = max_chunk.saturating_sub(2).max(1);
            let total = data.len().div_ceil(chunk_size);
            let mut out_buf = BytesMut::with_capacity(total * 2 + data.len());

            for (idx, chunk) in data.chunks(chunk_size).enumerate() {
                let is_first = idx == 0;
                let is_last = idx == total - 1;
                let chunk_s = if is_first { s_bit } else { false };
                let chunk_e = if is_last { e_bit } else { false };
                let new_fu = (if chunk_s { 0x80 } else { 0 })
                    | (if chunk_e { 0x40 } else { 0 })
                    | r_and_type;

                out_buf.put_u8(indicator);
                out_buf.put_u8(new_fu);
                out_buf.extend_from_slice(chunk);
                if !emit(out_buf.split().freeze(), is_last && marker) {
                    return false;
                }
            }
        } else if nalu_type < 24 && payload_len > 1 {
            // Single NAL unit needing fragmentation into FU-A
            let nal_header = payload[0];
            let indicator = (nal_header & 0xE0) | 28;
            let nal_type = nal_header & 0x1F;

            let data = &payload[1..];
            let chunk_size = max_chunk.saturating_sub(2).max(1);
            let total = data.len().div_ceil(chunk_size);
            let mut out_buf = BytesMut::with_capacity(total * 2 + data.len());

            for (idx, chunk) in data.chunks(chunk_size).enumerate() {
                let is_first = idx == 0;
                let is_last = idx == total - 1;
                let new_fu = (if is_first { 0x80 } else { 0 })
                    | (if is_last { 0x40 } else { 0 })
                    | nal_type;

                out_buf.put_u8(indicator);
                out_buf.put_u8(new_fu);
                out_buf.extend_from_slice(chunk);
                if !emit(out_buf.split().freeze(), is_last && marker) {
                    return false;
                }
            }
        } else {
            return emit(raw_packet.slice(payload_offset..payload_offset + payload_len), marker);
        }
    } else {
        // H.265 (HEVC RFC 7798)
        let nalu_type = (payload[0] >> 1) & 0x3F;
        if nalu_type == 49 && payload_len >= 3 {
            // Fragmentation Unit (FU)
            let h0 = payload[0];
            let h1 = payload[1];
            let fu_header = payload[2];
            let s_bit = (fu_header & 0x80) != 0;
            let e_bit = (fu_header & 0x40) != 0;
            let fu_type = fu_header & 0x3F;

            let data = &payload[3..];
            let chunk_size = max_chunk.saturating_sub(3).max(1);
            let total = data.len().div_ceil(chunk_size);
            let mut out_buf = BytesMut::with_capacity(total * 3 + data.len());

            for (idx, chunk) in data.chunks(chunk_size).enumerate() {
                let is_first = idx == 0;
                let is_last = idx == total - 1;
                let chunk_s = if is_first { s_bit } else { false };
                let chunk_e = if is_last { e_bit } else { false };
                let new_fu = (if chunk_s { 0x80 } else { 0 })
                    | (if chunk_e { 0x40 } else { 0 })
                    | fu_type;

                out_buf.put_u8(h0);
                out_buf.put_u8(h1);
                out_buf.put_u8(new_fu);
                out_buf.extend_from_slice(chunk);
                if !emit(out_buf.split().freeze(), is_last && marker) {
                    return false;
                }
            }
        } else if nalu_type < 48 && payload_len > 2 {
            // Single NAL unit needing fragmentation into FU
            let h0 = payload[0];
            let h1 = payload[1];
            let fu_h0 = (h0 & 0x81) | (49 << 1);
            let fu_h1 = h1;
            let nal_type = (h0 >> 1) & 0x3F;

            let data = &payload[2..];
            let chunk_size = max_chunk.saturating_sub(3).max(1);
            let total = data.len().div_ceil(chunk_size);
            let mut out_buf = BytesMut::with_capacity(total * 3 + data.len());

            for (idx, chunk) in data.chunks(chunk_size).enumerate() {
                let is_first = idx == 0;
                let is_last = idx == total - 1;
                let new_fu = (if is_first { 0x80 } else { 0 })
                    | (if is_last { 0x40 } else { 0 })
                    | nal_type;

                out_buf.put_u8(fu_h0);
                out_buf.put_u8(fu_h1);
                out_buf.put_u8(new_fu);
                out_buf.extend_from_slice(chunk);
                if !emit(out_buf.split().freeze(), is_last && marker) {
                    return false;
                }
            }
        } else {
            return emit(raw_packet.slice(payload_offset..payload_offset + payload_len), marker);
        }
    }
    true
}

/// Convenience wrapper for backwards compatibility and tests
#[allow(dead_code)]
pub fn fragment_payload_for_webrtc(
    is_hevc: bool,
    payload: &[u8],
    marker: bool,
) -> Vec<(Bytes, bool)> {
    let raw = Bytes::copy_from_slice(payload);
    let mut out = Vec::new();
    forward_webrtc_payload(is_hevc, &raw, 0, raw.len(), marker, 1170, |chunk, m| {
        out.push((chunk, m));
        true
    });
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_fragment_payload_h264_fua() {
        // Create an oversized FU-A packet (e.g. 1460 bytes) with S=1, E=0, type=5 (IDR)
        let mut raw = vec![0x7c, 0x85]; // Indicator: 28, FU header: S=1, type=5
        raw.extend(vec![0xAA; 1458]);

        let chunks = fragment_payload_for_webrtc(false, &raw, false);
        assert_eq!(chunks.len(), 2);

        // Chunk 0: <= 1170 bytes, S=1, E=0
        assert!(chunks[0].0.len() <= 1170);
        assert_eq!(chunks[0].0[0], 0x7c);
        assert_eq!(chunks[0].0[1], 0x85); // S=1, E=0, type=5
        assert!(!chunks[0].1);

        // Chunk 1: <= 1170 bytes, S=0, E=0
        assert!(chunks[1].0.len() <= 1170);
        assert_eq!(chunks[1].0[0], 0x7c);
        assert_eq!(chunks[1].0[1], 0x05); // S=0, E=0, type=5
        assert!(!chunks[1].1);

        // Reassembled payload length must match original
        let total_data = (chunks[0].0.len() - 2) + (chunks[1].0.len() - 2);
        assert_eq!(total_data, 1458);
    }

    #[test]
    fn test_fragment_payload_h264_single_nal() {
        // Single NAL unit of 2000 bytes (NAL type 1: non-IDR slice)
        let mut raw = vec![0x61]; // NRI=3, Type=1
        raw.extend(vec![0xBB; 1999]);

        let chunks = fragment_payload_for_webrtc(false, &raw, true);
        assert_eq!(chunks.len(), 2);

        // Chunk 0: S=1, E=0
        assert_eq!(chunks[0].0[0] & 0x1F, 28); // FU-A
        assert_eq!(chunks[0].0[1], 0x81); // S=1, type=1
        assert!(!chunks[0].1); // marker false on non-final chunk

        // Chunk 1: S=0, E=1, marker true
        assert_eq!(chunks[1].0[0] & 0x1F, 28);
        assert_eq!(chunks[1].0[1], 0x41); // E=1, type=1
        assert!(chunks[1].1); // marker true on final chunk
    }

    #[test]
    fn test_unpack_h265_ap_and_fragment() {
        let vps = vec![0x40, 0x01, 0x0c, 0x01]; // type 32
        let sps = vec![0x42, 0x01, 0x01, 0x01]; // type 33
        let pps = vec![0x44, 0x01, 0xc0, 0x73]; // type 34
        let ap = build_h265_ap(&vps, &sps, &pps);

        let unpacked = unpack_h265_ap(&ap);
        assert_eq!(unpacked, vec![vps.clone(), sps.clone(), pps.clone()]);

        let chunks = fragment_payload_for_webrtc(true, &ap, true);
        assert_eq!(chunks.len(), 3);
        assert_eq!(&chunks[0].0[..], &vps[..]);
        assert!(!chunks[0].1); // marker must be false on VPS
        assert_eq!(&chunks[1].0[..], &sps[..]);
        assert!(!chunks[1].1); // marker must be false on SPS
        assert_eq!(&chunks[2].0[..], &pps[..]);
        assert!(!chunks[2].1); // marker must be false on PPS
    }

    #[test]
    fn test_find_negotiated_video_pt_hevc_profile1() {
        let sdp = "m=video 9 UDP/TLS/RTP/SAVPF 49 51\r\n\
                   a=rtpmap:51 H265/90000\r\n\
                   a=fmtp:51 level-id=180;profile-id=2;tier-flag=0;tx-mode=SRST\r\n\
                   a=rtpmap:49 H265/90000\r\n\
                   a=fmtp:49 level-id=180;profile-id=1;tier-flag=0;tx-mode=SRST\r\n";
        for _ in 0..20 {
            assert_eq!(find_negotiated_video_pt(sdp, true, true, 100), 49);
        }
    }

    #[tokio::test]
    async fn test_webrtc_manager_rustrtc_engine_selection() {
        let stream = Arc::new(Stream::new("test_cam".to_string(), vec![]));
        let offer_sdp = "\
v=0\r\n\
o=- 1495799811084970 1 IN IP4 127.0.0.1\r\n\
s=-\r\n\
t=0 0\r\n\
a=msid-semantic: WMS\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
c=IN IP4 0.0.0.0\r\n\
a=rtcp:9 IN IP4 0.0.0.0\r\n\
a=ice-ufrag:testufrag\r\n\
a=ice-pwd:testpassword0123456789abcdef\r\n\
a=fingerprint:sha-256 00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF:00:11:22:33:44:55:66:77:88:99:AA:BB:CC:DD:EE:FF\r\n\
a=setup:actpass\r\n\
a=mid:0\r\n\
a=sendrecv\r\n\
a=rtcp-mux\r\n\
a=rtpmap:96 H264/90000\r\n\
a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n";

        let manager = WebRtcManager::new(
            vec!["127.0.0.1".to_string()],
            8554,
            "ffmpeg".to_string(),
            "rustrtc".to_string(),
        );
        let (answer_sdp, active_pc) = manager.handle_whep(Arc::clone(&stream), offer_sdp).await.unwrap();
        assert!(answer_sdp.contains("v=0"));
        let ActivePeerConnection::RustRtc(session) = active_pc;
        assert!(!session.session_id.is_empty());
    }

    #[test]
    fn test_forward_webrtc_payload_passthrough_and_fragment() {
        // 1000-byte NAL packet with 1200 limit -> passthrough
        let mut raw = vec![0x61]; // NRI=3, Type=1
        raw.extend(vec![0xAA; 999]);
        let raw_bytes = Bytes::from(raw);

        let mut emitted = Vec::new();
        let ok = forward_webrtc_payload(false, &raw_bytes, 0, raw_bytes.len(), true, 1200, |chunk, marker| {
            emitted.push((chunk, marker));
            true
        });
        assert!(ok);
        assert_eq!(emitted.len(), 1);
        assert_eq!(emitted[0].0.len(), 1000);
        assert_eq!(emitted[0].1, true);
        // Verify underlying ptr slice
        assert_eq!(emitted[0].0.as_ptr(), raw_bytes.as_ptr());

        // 1400-byte packet with 1200 limit -> re-fragmented into 2 FU-A chunks
        let mut raw_1400 = vec![0x61];
        raw_1400.extend(vec![0xBB; 1399]);
        let raw_1400_bytes = Bytes::from(raw_1400);

        let mut emitted_1200 = Vec::new();
        forward_webrtc_payload(false, &raw_1400_bytes, 0, raw_1400_bytes.len(), true, 1200, |chunk, marker| {
            emitted_1200.push((chunk, marker));
            true
        });
        assert_eq!(emitted_1200.len(), 2);
        assert!(!emitted_1200[0].1);
        assert!(emitted_1200[1].1);

        // 1400-byte packet with 1400 limit -> passthrough!
        let mut emitted_1400 = Vec::new();
        forward_webrtc_payload(false, &raw_1400_bytes, 0, raw_1400_bytes.len(), true, 1400, |chunk, marker| {
            emitted_1400.push((chunk, marker));
            true
        });
        assert_eq!(emitted_1400.len(), 1);
        assert_eq!(emitted_1400[0].0.len(), 1400);
        assert_eq!(emitted_1400[0].1, true);
        assert_eq!(emitted_1400[0].0.as_ptr(), raw_1400_bytes.as_ptr());
    }

    #[test]
    fn test_forward_webrtc_payload_rewrites_junk_sps_vui() {
        // Living camera SPS: full_range=1, primaries=1, transfer=0, matrix=0
        let living_sps: Vec<u8> = vec![
            0x67, 0x4d, 0x00, 0x20, 0x96, 0x54, 0x01, 0x20, 0x05, 0x19, 0x37, 0x01, 0x00, 0x00,
            0x40, 0x00, 0x00, 0x7d, 0x00, 0x00, 0x13, 0x88, 0x21,
        ];

        // Single NAL SPS -> rewritten (transfer=1, matrix=5), marker preserved
        let raw = Bytes::from(living_sps.clone());
        let mut emitted = Vec::new();
        forward_webrtc_payload(false, &raw, 0, raw.len(), true, 1200, |chunk, marker| {
            emitted.push((chunk, marker));
            true
        });
        assert_eq!(emitted.len(), 1);
        assert!(emitted[0].1);
        assert_eq!(
            &emitted[0].0[..],
            &[
                0x67, 0x4d, 0x00, 0x20, 0x96, 0x54, 0x01, 0x20, 0x05, 0x19, 0x37, 0x01, 0x01,
                0x05, 0x40, 0x00, 0x00, 0x7d, 0x00, 0x00, 0x13, 0x88, 0x21,
            ][..]
        );
        assert_ne!(emitted[0].0.as_ptr(), raw.as_ptr()); // rewritten copy, not zero-copy

        // Sane SPS (no VUI): zero-copy passthrough
        let doorbell_sps: Vec<u8> =
            vec![0x67, 0x42, 0x00, 0x1f, 0x96, 0x54, 0x01, 0x20, 0x05, 0x19, 0x37];
        let raw_ok = Bytes::from(doorbell_sps.clone());
        let mut emitted_ok = Vec::new();
        forward_webrtc_payload(false, &raw_ok, 0, raw_ok.len(), false, 1200, |chunk, marker| {
            emitted_ok.push((chunk, marker));
            true
        });
        assert_eq!(emitted_ok.len(), 1);
        assert!(!emitted_ok[0].1);
        assert_eq!(emitted_ok[0].0.as_ptr(), raw_ok.as_ptr());

        // STAP-A aggregating the junk SPS + a slice NAL: repacketized into
        // single NALs, SPS rewritten, marker only on the last sub-NAL
        let slice_nal: Vec<u8> = vec![0x41, 0x9a, 0x11, 0x22, 0x33];
        let mut stap = vec![0x78]; // STAP-A NAL header (type 24, NRI 3)
        stap.extend_from_slice(&(living_sps.len() as u16).to_be_bytes());
        stap.extend_from_slice(&living_sps);
        stap.extend_from_slice(&(slice_nal.len() as u16).to_be_bytes());
        stap.extend_from_slice(&slice_nal);
        let raw_stap = Bytes::from(stap);
        let mut emitted_stap = Vec::new();
        forward_webrtc_payload(false, &raw_stap, 0, raw_stap.len(), true, 1200, |chunk, marker| {
            emitted_stap.push((chunk, marker));
            true
        });
        assert_eq!(emitted_stap.len(), 2);
        assert!(!emitted_stap[0].1);
        assert!(emitted_stap[1].1);
        assert_eq!(emitted_stap[0].0[0], 0x67); // SPS NAL header
        assert_eq!(emitted_stap[0].0[12], 0x01); // transfer rewritten
        assert_eq!(emitted_stap[0].0[13], 0x05); // matrix rewritten
        assert_eq!(&emitted_stap[1].0[..], &slice_nal[..]);

        // STAP-A with a sane SPS: untouched zero-copy passthrough
        let mut stap_ok = vec![0x78];
        stap_ok.extend_from_slice(&(doorbell_sps.len() as u16).to_be_bytes());
        stap_ok.extend_from_slice(&doorbell_sps);
        let raw_stap_ok = Bytes::from(stap_ok);
        let mut emitted_stap_ok = Vec::new();
        forward_webrtc_payload(false, &raw_stap_ok, 0, raw_stap_ok.len(), true, 1200, |chunk, marker| {
            emitted_stap_ok.push((chunk, marker));
            true
        });
        assert_eq!(emitted_stap_ok.len(), 1);
        assert_eq!(emitted_stap_ok[0].0.as_ptr(), raw_stap_ok.as_ptr());
    }
}
