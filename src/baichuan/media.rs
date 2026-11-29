//! BcMedia stream decoder.
//!
//! The camera multiplexes a self-describing stream inside the Baichuan binary
//! payload. Items are 8-byte aligned and can be split across Baichuan messages,
//! so bytes are accumulated in a pending buffer until a complete item is
//! available.
//!
//! Layouts (little-endian):
//! - stream header: `"1001"`/`"1002"` + width u32 @8 + height u32 @12 (32 bytes)
//! - video: `"00dc"` (I) / `"01dc"` (P) + codec[4] @4 + frame_len u32 @8 +
//!   extra_header_len u32 @12 + timestamp_us u32 @16 + unknown u32 @20, then
//!   `extra_header_len` bytes, then `frame_len` bytes
//! - audio: `"05wb"` (AAC) / `"01wb"` (ADPCM) + frame_len u16 @4, data @8

use crate::baichuan::rtp::VideoCodec;

const STREAM_HEADER_LEN: usize = 32;
const VIDEO_HEADER_LEN: usize = 24;
const AUDIO_HEADER_LEN: usize = 8;

const MAGIC_STREAM_HEADER: [&[u8]; 2] = [b"1001", b"1002"];
const MAGIC_VIDEO: [&[u8]; 2] = [b"00dc", b"01dc"];
const MAGIC_AUDIO: [&[u8]; 2] = [b"05wb", b"01wb"];

#[derive(Debug)]
pub enum MediaEvent {
    StreamHeader { width: u32, height: u32 },
    Video {
        keyframe: bool,
        codec: Option<VideoCodec>,
        timestamp_us: u32,
        data: Vec<u8>,
    },
    Audio {
        codec: [u8; 4],
        data: Vec<u8>,
    },
}

#[derive(Default)]
pub struct MediaDecoder {
    pending: Vec<u8>,
    last_frame: Vec<u8>,
    duplicate_frames: u64,
    skipped_bytes: u64,
}

fn find_magic(data: &[u8]) -> Option<usize> {
    let mut best: Option<usize> = None;
    for magic in MAGIC_STREAM_HEADER
        .iter()
        .chain(MAGIC_VIDEO.iter())
        .chain(MAGIC_AUDIO.iter())
    {
        if let Some(pos) = data.windows(4).position(|w| w == *magic) {
            best = Some(best.map_or(pos, |b| b.min(pos)));
        }
    }
    best
}

impl MediaDecoder {
    pub fn new() -> Self {
        Self::default()
    }

    #[allow(dead_code)] // used by the standalone probe and tests
    pub fn duplicate_frames(&self) -> u64 {
        self.duplicate_frames
    }

    #[allow(dead_code)] // used by the standalone probe and tests
    pub fn skipped_bytes(&self) -> u64 {
        self.skipped_bytes
    }

    /// Append a chunk of BcMedia bytes and return every complete item.
    pub fn push(&mut self, chunk: &[u8]) -> Vec<MediaEvent> {
        if !chunk.is_empty() {
            self.pending.extend_from_slice(chunk);
        }
        let mut events = Vec::new();
        let mut idx = 0usize;

        while idx + 8 <= self.pending.len() {
            let magic = &self.pending[idx..idx + 4];

            if MAGIC_STREAM_HEADER.iter().any(|m| magic == *m) {
                if idx + STREAM_HEADER_LEN > self.pending.len() {
                    break;
                }
                let width = u32::from_le_bytes(self.pending[idx + 8..idx + 12].try_into().unwrap());
                let height =
                    u32::from_le_bytes(self.pending[idx + 12..idx + 16].try_into().unwrap());
                events.push(MediaEvent::StreamHeader { width, height });
                idx += STREAM_HEADER_LEN;
            } else if MAGIC_VIDEO.iter().any(|m| magic == *m) {
                if idx + VIDEO_HEADER_LEN > self.pending.len() {
                    break;
                }
                let keyframe = &self.pending[idx..idx + 4] == b"00dc";
                let codec = VideoCodec::from_header(&self.pending[idx + 4..idx + 8]);
                let frame_len =
                    u32::from_le_bytes(self.pending[idx + 8..idx + 12].try_into().unwrap()) as usize;
                let extra_len =
                    u32::from_le_bytes(self.pending[idx + 12..idx + 16].try_into().unwrap()) as usize;
                let timestamp_us =
                    u32::from_le_bytes(self.pending[idx + 16..idx + 20].try_into().unwrap());

                let start = idx + VIDEO_HEADER_LEN + extra_len;
                let end = start + frame_len;
                let next_idx = end + ((8 - (frame_len % 8)) % 8);
                if next_idx > self.pending.len() {
                    break;
                }
                if end > self.pending.len() {
                    // Malformed length; resync instead of panicking.
                    idx = self.resync(idx);
                    continue;
                }

                let frame = &self.pending[start..end];
                if !frame.is_empty() && frame == self.last_frame.as_slice() {
                    self.duplicate_frames += 1;
                    idx = next_idx;
                    continue;
                }
                self.last_frame.clear();
                self.last_frame.extend_from_slice(frame);
                events.push(MediaEvent::Video {
                    keyframe,
                    codec,
                    timestamp_us,
                    data: frame.to_vec(),
                });
                idx = next_idx;
            } else if MAGIC_AUDIO.iter().any(|m| magic == *m) {
                if idx + AUDIO_HEADER_LEN > self.pending.len() {
                    break;
                }
                let codec: [u8; 4] = self.pending[idx..idx + 4].try_into().unwrap();
                let frame_len =
                    u16::from_le_bytes(self.pending[idx + 4..idx + 6].try_into().unwrap()) as usize;
                let start = idx + AUDIO_HEADER_LEN;
                let end = start + frame_len;
                let next_idx = end + ((8 - (frame_len % 8)) % 8);
                if next_idx > self.pending.len() {
                    break;
                }
                if end > self.pending.len() {
                    idx = self.resync(idx);
                    continue;
                }
                events.push(MediaEvent::Audio {
                    codec,
                    data: self.pending[start..end].to_vec(),
                });
                idx = next_idx;
            } else {
                idx = self.resync(idx);
            }
        }

        if idx > 0 {
            self.pending.drain(..idx);
        }
        events
    }

    /// Skip unknown bytes, keeping the last 3 bytes in case a magic is split.
    fn resync(&mut self, idx: usize) -> usize {
        match find_magic(&self.pending[idx + 1..]) {
            Some(pos) => {
                let next = idx + 1 + pos;
                self.skipped_bytes += (next - idx) as u64;
                next
            }
            None => {
                let next = self.pending.len().saturating_sub(3);
                self.skipped_bytes += next.saturating_sub(idx) as u64;
                next.max(idx + 1)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video_item(keyframe: bool, us: u32, payload: &[u8]) -> Vec<u8> {
        let magic = if keyframe { b"00dc" } else { b"01dc" };
        let mut out = Vec::new();
        out.extend_from_slice(magic);
        out.extend_from_slice(b"h264");
        out.extend_from_slice(&(payload.len() as u32).to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // extra header len
        out.extend_from_slice(&us.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes()); // unknown
        out.extend_from_slice(payload);
        let pad = (8 - (payload.len() % 8)) % 8;
        out.extend(std::iter::repeat_n(0u8, pad));
        out
    }

    #[test]
    fn decodes_stream_header_and_video_frames() {
        let mut data = Vec::new();
        data.extend_from_slice(b"1001");
        data.extend_from_slice(&0u32.to_le_bytes()); // unknown
        data.extend_from_slice(&640u32.to_le_bytes());
        data.extend_from_slice(&360u32.to_le_bytes());
        data.extend(std::iter::repeat_n(0u8, STREAM_HEADER_LEN - 16));
        data.extend_from_slice(&video_item(true, 1000, &[0, 0, 0, 1, 0x65, 0x88]));

        let mut dec = MediaDecoder::new();
        let events = dec.push(&data);
        assert_eq!(events.len(), 2);
        assert!(matches!(
            events[0],
            MediaEvent::StreamHeader {
                width: 640,
                height: 360
            }
        ));
        match &events[1] {
            MediaEvent::Video {
                keyframe,
                codec,
                timestamp_us,
                data,
            } => {
                assert!(*keyframe);
                assert_eq!(*codec, Some(VideoCodec::H264));
                assert_eq!(*timestamp_us, 1000);
                assert_eq!(data, &[0, 0, 0, 1, 0x65, 0x88]);
            }
            _ => panic!("expected video"),
        }
    }

    #[test]
    fn reassembles_items_split_across_chunks() {
        let item = video_item(true, 42, &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let mut dec = MediaDecoder::new();
        assert!(dec.push(&item[..7]).is_empty());
        assert!(dec.push(&item[7..19]).is_empty());
        let events = dec.push(&item[19..]);
        assert_eq!(events.len(), 1);
    }

    #[test]
    fn skips_duplicate_frames() {
        let item = video_item(false, 10, &[0x41, 0x9A, 0x00]);
        let mut dec = MediaDecoder::new();
        assert_eq!(dec.push(&item).len(), 1);
        assert_eq!(dec.push(&item).len(), 0);
        assert_eq!(dec.duplicate_frames, 1);
    }

    #[test]
    fn resyncs_on_unknown_bytes() {
        let mut data = vec![0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x11];
        data.extend_from_slice(&video_item(true, 7, &[0x65, 0x01]));
        let mut dec = MediaDecoder::new();
        let events = dec.push(&data);
        assert_eq!(events.len(), 1);
        assert!(dec.skipped_bytes > 0);
    }
}
