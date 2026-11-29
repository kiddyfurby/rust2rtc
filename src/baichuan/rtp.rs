//! Convert Baichuan Annex-B video frames into RFC 6184 (H.264) / RFC 7798
//! (H.265) RTP packets and feed them into a rust2rtc [`Track`].

use crate::core::{RtpPacket, Track};

/// Maximum RTP payload size (safe under a 1500-byte MTU).
pub const MTU: usize = 1400;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoCodec {
    H264,
    H265,
}

impl VideoCodec {
    pub fn from_header(codec: &[u8]) -> Option<Self> {
        if codec.eq_ignore_ascii_case(b"h264") {
            Some(Self::H264)
        } else if codec.eq_ignore_ascii_case(b"h265") || codec.eq_ignore_ascii_case(b"hevc") {
            Some(Self::H265)
        } else {
            None
        }
    }

}

/// Locate the next Annex-B start code, returning `(prefix_start, nal_start)`.
///
/// `prefix_start` points at the first zero of the start-code prefix (so any
/// leading zero of a 4-byte `00 00 00 01` prefix is not left on the previous
/// NAL unit).
fn find_start_code(data: &[u8], from: usize) -> Option<(usize, usize)> {
    let mut i = from;
    while i + 3 <= data.len() {
        if data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 1 {
            let mut prefix = i;
            let mut stripped = 0;
            while prefix > 0 && data[prefix - 1] == 0 && stripped < 3 {
                prefix -= 1;
                stripped += 1;
            }
            return Some((prefix, i + 3));
        }
        i += 1;
    }
    None
}

/// Split an Annex-B byte stream into NAL units (without start codes).
pub fn split_annex_b(data: &[u8]) -> Vec<&[u8]> {
    let mut out = Vec::new();
    let mut search = 0;
    let mut current: Option<usize> = None;

    while let Some((prefix, nal_start)) = find_start_code(data, search) {
        if let Some(start) = current {
            let mut end = prefix;
            while end > start && data[end - 1] == 0 {
                end -= 1;
            }
            if end > start {
                out.push(&data[start..end]);
            }
        }
        current = Some(nal_start);
        search = nal_start;
    }

    if let Some(start) = current {
        let mut end = data.len();
        while end > start && data[end - 1] == 0 {
            end -= 1;
        }
        if end > start {
            out.push(&data[start..end]);
        }
    } else if !data.is_empty() {
        // No start code at all: treat the frame as one raw NAL unit. Some
        // cameras use a 4-byte length prefix instead of Annex-B.
        if data.len() > 4 {
            let declared = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
            if declared + 4 == data.len() {
                out.push(&data[4..]);
                return out;
            }
        }
        out.push(data);
    }

    out
}

/// Detect H.264 vs H.265 from the parameter sets at the start of a keyframe.
pub fn detect_codec(frame: &[u8]) -> Option<VideoCodec> {
    let mut search = 0;
    while let Some((_, nal_start)) = find_start_code(frame, search) {
        if nal_start >= frame.len() {
            break;
        }
        let b = frame[nal_start];
        if b & 0x80 == 0 {
            let h265_type = (b >> 1) & 0x3F;
            if h265_type == 32 || h265_type == 33 {
                return Some(VideoCodec::H265);
            }
            if b & 0x1F == 7 {
                return Some(VideoCodec::H264);
            }
        }
        search = nal_start + 1;
    }
    None
}

/// Per-stream RTP state: sequence numbers, 90 kHz timestamp and SSRC.
pub struct VideoPacketizer {
    codec: VideoCodec,
    payload_type: u8,
    ssrc: u32,
    seq: u16,
    timestamp: u32,
    last_us: Option<u32>,
}

impl VideoPacketizer {
    pub fn new(codec: VideoCodec, payload_type: u8, ssrc: u32) -> Self {
        Self {
            codec,
            payload_type,
            ssrc,
            seq: 0,
            timestamp: 0,
            last_us: None,
        }
    }

    pub fn codec(&self) -> VideoCodec {
        self.codec
    }

    /// Map the camera's 32-bit microsecond counter to a monotonic 90 kHz clock.
    ///
    /// `wrapping_sub` handles the ~71.6 minute µs wrap naturally. A jump larger
    /// than 10 s is treated as a stream discontinuity (timestamp reset).
    fn next_timestamp(&mut self, us: u32) -> u32 {
        let delta_us = match self.last_us {
            None => {
                self.last_us = Some(us);
                self.timestamp = (us as u64 * 9 / 100) as u32;
                return self.timestamp;
            }
            Some(last) => us.wrapping_sub(last),
        };
        self.last_us = Some(us);

        let delta_ticks = if delta_us > 10_000_000 {
            // ~1 frame at 30 fps keeps the timeline moving forward.
            3000
        } else {
            (delta_us as u64 * 9 / 100) as u32
        };
        self.timestamp = self.timestamp.wrapping_add(delta_ticks);
        self.timestamp
    }

    fn send(&mut self, payload: &[u8], ts: u32, marker: bool, track: &Track) {
        let packet = RtpPacket::create(self.payload_type, self.seq, ts, self.ssrc, marker, payload);
        self.seq = self.seq.wrapping_add(1);
        track.send(packet);
    }

    fn push_h264_nal(&mut self, nal: &[u8], ts: u32, marker: bool, track: &Track) {
        if nal.is_empty() {
            return;
        }
        if nal.len() <= MTU {
            self.send(nal, ts, marker, track);
            return;
        }

        // FU-A fragmentation.
        let indicator = (nal[0] & 0xE0) | 28;
        let nal_type = nal[0] & 0x1F;
        let data = &nal[1..];
        let chunks: Vec<&[u8]> = data.chunks(MTU - 2).collect();
        let count = chunks.len();
        for (i, chunk) in chunks.into_iter().enumerate() {
            let mut packet = Vec::with_capacity(2 + chunk.len());
            packet.push(indicator);
            let mut fu = nal_type;
            if i == 0 {
                fu |= 0x80;
            }
            if i + 1 == count {
                fu |= 0x40;
            }
            packet.push(fu);
            packet.extend_from_slice(chunk);
            self.send(&packet, ts, marker && i + 1 == count, track);
        }
    }

    fn push_h265_nal(&mut self, nal: &[u8], ts: u32, marker: bool, track: &Track) {
        if nal.is_empty() {
            return;
        }
        if nal.len() <= MTU {
            self.send(nal, ts, marker, track);
            return;
        }
        if nal.len() < 3 {
            self.send(nal, ts, marker, track);
            return;
        }

        // FU (type 49): 2-byte PayloadHdr + 1-byte FU header.
        let b0 = nal[0];
        let b1 = nal[1];
        let nal_type = (b0 >> 1) & 0x3F;
        let layer_id = (((b0 as u16) & 0x01) << 5) | (((b1 as u16) >> 3) & 0x1F);
        let tid = b1 & 0x07;
        let ph0 = (49u8 << 1) | ((layer_id >> 5) as u8 & 0x01);
        let ph1 = (((layer_id & 0x1F) as u8) << 3) | tid;

        let data = &nal[2..];
        let chunks: Vec<&[u8]> = data.chunks(MTU - 3).collect();
        let count = chunks.len();
        for (i, chunk) in chunks.into_iter().enumerate() {
            let mut packet = Vec::with_capacity(3 + chunk.len());
            packet.push(ph0);
            packet.push(ph1);
            let mut fu = nal_type;
            if i == 0 {
                fu |= 0x80;
            }
            if i + 1 == count {
                fu |= 0x40;
            }
            packet.push(fu);
            packet.extend_from_slice(chunk);
            self.send(&packet, ts, marker && i + 1 == count, track);
        }
    }

    /// Packetize one complete camera frame (Annex-B) and broadcast it.
    pub fn push_frame(&mut self, frame: &[u8], us: u32, track: &Track) {
        let ts = self.next_timestamp(us);
        let nals = split_annex_b(frame);
        if nals.is_empty() {
            return;
        }
        let last = nals.len() - 1;
        for (i, nal) in nals.iter().enumerate() {
            let marker = i == last;
            match self.codec {
                VideoCodec::H264 => self.push_h264_nal(nal, ts, marker, track),
                VideoCodec::H265 => self.push_h265_nal(nal, ts, marker, track),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_annex_b_handles_three_and_four_byte_prefixes() {
        let mut data = Vec::new();
        data.extend_from_slice(&[0, 0, 0, 1, 0x67, 0x42, 0x00, 0x1F]);
        data.extend_from_slice(&[0, 0, 1, 0x68, 0xCE, 0x3C]);
        data.extend_from_slice(&[0, 0, 0, 1, 0x65, 0x88]);
        let nals = split_annex_b(&data);
        assert_eq!(nals.len(), 3);
        assert_eq!(nals[0], &[0x67, 0x42, 0x00, 0x1F]);
        assert_eq!(nals[1], &[0x68, 0xCE, 0x3C]);
        assert_eq!(nals[2], &[0x65, 0x88]);
    }

    #[test]
    fn split_annex_b_falls_back_to_single_nal() {
        let nals = split_annex_b(&[0x65, 0x88, 0x84]);
        assert_eq!(nals.len(), 1);
        assert_eq!(nals[0], &[0x65, 0x88, 0x84]);
    }

    #[test]
    fn detects_h264_and_h265() {
        let h264 = [0, 0, 0, 1, 0x67, 0x42, 0x00, 0x1F, 0, 0, 0, 1, 0x68, 0xCE];
        assert_eq!(detect_codec(&h264), Some(VideoCodec::H264));

        let h265 = [0, 0, 0, 1, 0x40, 0x01, 0x0C, 0x01, 0, 0, 0, 1, 0x42, 0x01];
        assert_eq!(detect_codec(&h265), Some(VideoCodec::H265));
    }

    #[test]
    fn timestamp_wraps_without_going_backwards() {
        let mut p = VideoPacketizer::new(VideoCodec::H264, 96, 1);
        let a = p.next_timestamp(0xFFFF_FF00);
        let b = p.next_timestamp(0x0000_0100); // wrapped
        assert!(b > a);
        assert_eq!(b - a, (0x200u64 * 9 / 100) as u32);
    }

    #[test]
    fn timestamp_discontinuity_moves_forward() {
        let mut p = VideoPacketizer::new(VideoCodec::H264, 96, 1);
        let a = p.next_timestamp(1_000_000_000);
        let b = p.next_timestamp(0); // camera reset
        assert_eq!(b.wrapping_sub(a), 3000);
    }

    #[test]
    fn h264_fu_a_fragments_large_nal() {
        let track = Track::new(
            crate::core::Codec::new_h264(),
            crate::core::MediaKind::Video,
            16,
        );
        let mut p = VideoPacketizer::new(VideoCodec::H264, 96, 1);
        let mut nal = vec![0x65];
        nal.extend(std::iter::repeat_n(0xAB, MTU * 2));
        p.push_frame(&[0, 0, 0, 1].iter().chain(nal.iter()).copied().collect::<Vec<_>>(), 0, &track);

        let packets = track.get_gop_packets();
        assert!(packets.len() >= 3);
        let first = packets[0].payload();
        assert_eq!(first[0] & 0x1F, 28); // FU-A
        assert_eq!(first[1] & 0x80, 0x80); // start
        let last = packets.last().unwrap().payload();
        assert_eq!(last[1] & 0x40, 0x40); // end
    }
}
