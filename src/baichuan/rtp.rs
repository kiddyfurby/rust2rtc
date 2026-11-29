//! Convert Baichuan Annex-B video frames into RFC 6184 (H.264) / RFC 7798
//! (H.265) RTP packets and feed them into a rust2rtc [`Track`].

use crate::core::{RtpPacket, Track};

/// Maximum RTP payload size (safe under a 1500-byte MTU).
pub const MTU: usize = 1400;

/// Samples encoded in one AAC LC frame.
const AAC_SAMPLES_PER_FRAME: u32 = 1024;

/// ADTS sampling-frequency-index → Hz table (ISO 14496-3).
pub const AAC_SAMPLE_RATES: [u32; 16] = [
    96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000, 7350, 7350,
    0, 0,
];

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

/// ADTS frame header (ISO 14496-3 §1.7.3), as sent in BcMedia `05wb` audio items.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdtsInfo {
    /// Audio object type for the AudioSpecificConfig (e.g. 2 = AAC LC).
    pub audio_object_type: u8,
    pub sample_rate: u32,
    pub channels: u8,
    /// Total ADTS header length in bytes (7, or 9 with CRC).
    pub header_len: usize,
    /// Complete frame length including the ADTS header.
    pub frame_len: usize,
}

/// Parse the ADTS header at the start of `data`.
///
/// Returns `None` when the data does not start with an ADTS sync word — the
/// item may then be a raw AAC access unit already (no ADTS).
pub fn parse_adts(data: &[u8]) -> Option<AdtsInfo> {
    if data.len() < 7 {
        return None;
    }
    // Syncword = 12 bits of 1 (0xFFF); bits 12-15 are ID / layer /
    // protection_absent. Bits 16-17 are the profile and are NOT zero (01 =
    // AAC LC), so they must not be part of the sync check.
    if data[0] != 0xFF || (data[1] & 0xF0) != 0xF0 {
        return None;
    }
    let protection_absent = data[1] & 0x01 != 0;
    // profile: bits 16-17 (byte2 b7-b6); 01 = AAC LC (object type 2)
    let profile = (data[2] >> 6) & 0x03;
    // sampling_frequency_index: bits 18-21 (byte2 b5-b2)
    let freq_index = ((data[2] >> 2) & 0x0F) as usize;
    // channel_configuration: bits 23-25 (byte2 b0, byte3 b7-b6)
    let channel_config = (((data[2] & 0x01) as u8) << 2) | ((data[3] >> 6) & 0x03);
    // aac_frame_length: bits 30-42 (byte3 b1-b0, byte4, byte5 b7-b5)
    let frame_len = (((data[3] & 0x03) as usize) << 11)
        | ((data[4] as usize) << 3)
        | ((data[5] as usize) >> 5);

    let sample_rate = AAC_SAMPLE_RATES[freq_index.min(15)];
    if sample_rate == 0 {
        return None;
    }
    // Channel config 0 means an explicit PCE channel layout; force mono.
    let channels = channel_config.max(1) as u8;

    Some(AdtsInfo {
        audio_object_type: profile + 1, // ADTS profile 01 = LC = AOT 2
        sample_rate,
        channels,
        header_len: if protection_absent { 7 } else { 9 },
        frame_len,
    })
}

impl AdtsInfo {
    /// 2-byte AudioSpecificConfig (AOT, frequency index, channels).
    pub fn asc_config(&self) -> [u8; 2] {
        let freq_index = AAC_SAMPLE_RATES
            .iter()
            .position(|&r| r == self.sample_rate)
            .unwrap_or(8) as u8;
        let aot = self.audio_object_type & 0x1F;
        let ch = self.channels & 0x0F;
        let bits: u16 = ((aot as u16) << 11)
            | ((freq_index as u16) << 7)
            | ((ch as u16) << 3);
        [(bits >> 8) as u8, bits as u8]
    }

    /// SDP fmtp value for RFC 3640 AAC-hbr (`a=fmtp:98 ...`).
    pub fn fmtp(&self) -> String {
        format!(
            "streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3;config={:02x}{:02x}",
            self.asc_config()[0],
            self.asc_config()[1]
        )
    }
}

/// AAC over RTP (RFC 3640, mode=AAC-hbr): one raw AAC access unit per packet,
/// prefixed by the AU-headers section the in-tree AAC depacketizer
/// (`audio::decode_aac_payload_into`) and ffmpeg both expect:
/// `[u16 BE: AU-headers-length in bits][u16 BE: (AU size << 3)][AU]`.
pub struct AacPacketizer {
    payload_type: u8,
    ssrc: u32,
    seq: u16,
    timestamp: u32,
}

impl AacPacketizer {
    pub fn new(sample_rate: u32, payload_type: u8, ssrc: u32) -> Self {
        debug_assert!(sample_rate > 0);
        Self {
            payload_type,
            ssrc,
            seq: 0,
            timestamp: 0,
        }
    }

    /// Packetize one ADTS (or raw) AAC frame and broadcast it.
    pub fn push_frame(&mut self, frame: &[u8], track: &Track) {
        // Strip a leading ADTS header if present; raw AUs pass through.
        let au = match parse_adts(frame) {
            Some(info) if info.header_len <= frame.len() => &frame[info.header_len.min(frame.len())..],
            _ => frame,
        };
        if au.is_empty() {
            return;
        }

        let mut payload = Vec::with_capacity(au.len() + 4);
        // AU-headers-length: one 16-bit header = 16 bits.
        payload.extend_from_slice(&16u16.to_be_bytes());
        // AU header: 13-bit size + 3-bit index (0).
        payload.extend_from_slice(&((au.len() as u16) << 3).to_be_bytes());
        payload.extend_from_slice(au);

        let packet = RtpPacket::create(
            self.payload_type,
            self.seq,
            self.timestamp,
            self.ssrc,
            true,
            &payload,
        );
        self.seq = self.seq.wrapping_add(1);
        self.timestamp = self.timestamp.wrapping_add(AAC_SAMPLES_PER_FRAME);
        track.send(packet);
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

    #[test]
    fn parses_real_doorbell_adts_header() {
        // First 7 bytes of an actual "05wb" frame captured from the doorbell:
        // AAC LC, 16000 Hz, MONO, no CRC (7-byte header), frame length 253.
        let frame = [0xFF, 0xF9, 0x60, 0x40, 0x1F, 0xA1, 0xC4];
        let info = parse_adts(&frame).expect("valid ADTS");
        assert_eq!(info.audio_object_type, 2); // AAC LC
        assert_eq!(info.sample_rate, 16000);
        assert_eq!(info.channels, 1); // mono
        assert_eq!(info.header_len, 7);
        assert_eq!(info.frame_len, 253);
        // Profile bits (01) live in the top nibble of byte 2 and must not
        // break the sync check.
        assert!(parse_adts(&frame).is_some());

        // Invalid sync must not parse.
        assert!(parse_adts(&[0x00, 0xF9, 0x60, 0x40, 0x1F, 0xA1, 0xC4]).is_none());
        assert!(parse_adts(&[0xFF, 0x19, 0x60, 0x40, 0x1F, 0xA1, 0xC4]).is_none());
        assert!(parse_adts(&[0xFF, 0xF9]).is_none());
    }

    #[test]
    fn adts_channel_config_bit_layout() {
        // Stereo (channel_configuration = 2 = 010): byte2 b0=0, byte3 b7-b6=10.
        let stereo = [0xFF, 0xF9, 0x40 | 0x20, 0x80, 0x1F, 0xA1, 0xC4];
        let info = parse_adts(&stereo).expect("valid");
        assert_eq!(info.channels, 2);
        // Mono with channel bits split across the byte boundary (2 = 010).
        let mono = [0xFF, 0xF9, 0x60, 0x40, 0x1F, 0xA1, 0xC4];
        assert_eq!(parse_adts(&mono).unwrap().channels, 1);
    }

    #[test]
    fn aac_packetizer_emits_rfc3640_au_headers() {
        use crate::core::Codec;
        let track = Track::new(
            Codec {
                name: "MPEG4-GENERIC".to_string(),
                clock_rate: 16000,
                channels: Some(1),
                payload_type: 98,
                fmtp: None,
            },
            crate::core::MediaKind::Audio,
            16,
        );
        let mut p = AacPacketizer::new(16000, 98, 1);
        // Valid ADTS frame: AAC LC 16 kHz mono, 7-byte header, one 16-byte AU
        // (frame length 23 = 7 header + 16 payload).
        let mut frame = vec![0xFF, 0xF9, 0x60, 0x40, 0x02, 0xFF, 0xFC];
        frame.extend_from_slice(&[0xAB; 16]);
        assert_eq!(parse_adts(&frame).unwrap().frame_len, 23);
        // Subscribe before pushing: broadcast only delivers to live receivers.
        let mut rx = track.subscribe();
        p.push_frame(&frame, &track);
        p.push_frame(&frame, &track);

        let first = rx.blocking_recv().expect("packet 1");
        let payload = first.payload();
        // AU-headers-length = 16 bits (one AU header), size = 16 << 3.
        assert_eq!(payload[0], 0x00);
        assert_eq!(payload[1], 0x10);
        assert_eq!(u16::from_be_bytes([payload[2], payload[3]]), 16 << 3);
        // The 7-byte ADTS header is stripped; only the raw AU is carried.
        assert_eq!(&payload[4..], &[0xAB; 16][..]);
        assert_eq!(first.timestamp, 0);
        // Timestamps advance by one 1024-sample frame per packet.
        let second = rx.blocking_recv().expect("packet 2");
        assert_eq!(second.timestamp, 1024);
    }

    #[test]
    fn aac_fmtp_config_matches_asc() {
        let frame = [0xFF, 0xF9, 0x60, 0x40, 0x1F, 0xA1, 0xC4];
        let info = parse_adts(&frame).unwrap();
        let fmtp = info.fmtp();
        assert!(fmtp.contains("mode=AAC-hbr"));
        assert!(fmtp.contains(&format!("config={:02x}{:02x}", info.asc_config()[0], info.asc_config()[1])));
    }
}
