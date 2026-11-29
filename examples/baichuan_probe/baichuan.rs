//! Shim that lets the probe reuse the real protocol/media modules without
//! pulling in the server (`Stream`, `Track`, rustrtc, mimalloc).

pub mod rtp {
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
}

#[path = "../../src/baichuan/media.rs"]
pub mod media;
#[path = "../../src/baichuan/proto.rs"]
pub mod proto;
