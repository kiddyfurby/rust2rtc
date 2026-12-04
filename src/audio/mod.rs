#![allow(dead_code)]

use crate::core::{Codec, RtpPacket};
use crate::mp4::AudioSample;
use anyhow::{bail, Context, Result};
use bytes::Bytes;
use opus_pure::{Application, Bandwidth, OpusEncoder, Signal};
use rusty_aac::{AacEncoder, AacEncoderConfig, audio_specific_config_bytes};
use symphonia_codec_aac::AacDecoder;
use symphonia_core::audio::{Audio, GenericAudioBufferRef};
use symphonia_core::codecs::audio::{AudioCodecParameters, AudioDecoder, AudioDecoderOptions};
use symphonia_core::codecs::registry::RegisterableAudioDecoder;
use symphonia_core::packet::PacketRef;
use symphonia_core::units::{Duration, Timestamp};
use tracing::{debug, info, warn};

pub struct AudioTranscoder {
    source_codec: String,
    source_rate: u32,
    source_channels: usize,
    enc_rate: u32,
    enc_channels: usize,
    aac_decoder: Option<AacDecoder>,
    opus_encoder: OpusEncoder,
    decode_scratch: Vec<f32>,
    pcm_buffer: Vec<f32>,
    out_seq: u16,
    out_ts: u32,
    out_ssrc: u32,
    last_source_ts: Option<u32>,
}

impl AudioTranscoder {
    pub fn new(source_codec: &Codec) -> Result<Self> {
        let name_upper = source_codec.name.to_uppercase();
        let source_rate = source_codec.clock_rate;
        let source_channels = source_codec.channels.unwrap_or(1) as usize;

        let aac_decoder = if name_upper.contains("MPEG4-GENERIC") || name_upper.contains("AAC") {
            let supported = AacDecoder::supported_codecs();
            if supported.is_empty() {
                bail!("No supported AAC codecs found in symphonia-codec-aac");
            }

            let mut params = AudioCodecParameters::new();
            params.for_codec(supported[0].id);
            params.with_sample_rate(source_rate);

            // Extract AudioSpecificConfig from fmtp if present (e.g. config=1408)
            let extra_data = parse_aac_config(source_codec.fmtp.as_deref(), source_rate, source_channels);
            debug!(config = ?extra_data, rate = source_rate, channels = source_channels, "Initializing pure-Rust AAC decoder");
            params.with_extra_data(extra_data.into_boxed_slice());

            match AacDecoder::try_new(&params, &AudioDecoderOptions::default()) {
                Ok(dec) => Some(dec),
                Err(e) => {
                    warn!("Failed to initialize AAC decoder with params: {}. Retrying with generic config", e);
                    let fallback = generate_asc(source_rate, source_channels);
                    params.with_extra_data(fallback.into_boxed_slice());
                    Some(AacDecoder::try_new(&params, &AudioDecoderOptions::default())
                        .context("Failed to initialize pure-Rust AAC decoder with fallback config")?)
                }
            }
        } else {
            None
        };

        // Encode natively at the camera's rate/channels when Opus supports it directly
        // (avoids 6x upsampling and stereo duplication for mono 8kHz/16kHz cameras).
        let enc_channels = source_channels.clamp(1, 2);
        let enc_rate = match source_rate {
            8000 | 12000 | 16000 | 24000 | 48000 => source_rate,
            _ => 48000,
        };
        let mut opus_encoder = OpusEncoder::new(enc_rate as i32, enc_channels, Application::Voip)
            .map_err(|e| anyhow::anyhow!("Failed to initialize pure-Rust Opus encoder: {:?}", e))?;
        // --- G.711 / narrowband-voice tuning -----------------------------------
        // The Dahua/PCMA cams are 8 kHz mono speech. At that rate Opus codes
        // SILK narrowband regardless, so we spend the bits where they matter and
        // skip the work that cannot change the result:
        //   * 24 kb/s mono is transparent for narrowband speech (was 32) — 25%
        //     less bandwidth per camera on the wire and in the MP4.
        //   * complexity 5 (was 9): real-time surveillance audio does not need
        //     the top complexity; the content analysis it would enable only runs
        //     at >=16 kHz anyway, so at 8 kHz this is a pure CPU win.
        //   * signal_type = Voice pins the SILK-biased mode so the speech/music
        //     decision is never wrong on a noisy camera.
        //   * max_bandwidth = Narrowband stops the encoder reaching for spectrum
        //     an 8 kHz source cannot carry.
        //   * lsb_depth = 16 matches the i16 PCM that G.711 expands to, so the
        //     analysis noise floor (when it does run, e.g. 16 kHz AAC) is right.
        opus_encoder.bitrate_bps = if enc_channels == 1 { 24000 } else { 48000 };
        opus_encoder.complexity = 5;
        opus_encoder.lsb_depth = 16;
        if name_upper.contains("PCMU") || name_upper.contains("PCMA") {
            opus_encoder.signal_type = Some(Signal::Voice);
            opus_encoder.max_bandwidth = Bandwidth::Narrowband;
        }

        let out_ssrc = rand::random_u32();

        info!(
            codec = %name_upper,
            rate = source_rate,
            channels = source_channels,
            enc_rate = enc_rate,
            enc_channels = enc_channels,
            "Native in-process audio transcoder initialized ({} -> Opus {}Hz {}ch)",
            name_upper,
            enc_rate,
            enc_channels
        );

        Ok(Self {
            source_codec: name_upper,
            source_rate,
            source_channels,
            enc_rate,
            enc_channels,
            aac_decoder,
            opus_encoder,
            decode_scratch: Vec::with_capacity(2048),
            pcm_buffer: Vec::with_capacity(4096),
            out_seq: 0,
            out_ts: 0,
            out_ssrc,
            last_source_ts: None,
        })
    }

    /// Process an incoming RTP packet (AAC, PCMU, PCMA) and output Opus RTP packets (20ms frames)
    pub fn process_packet(&mut self, packet: &RtpPacket) -> Vec<RtpPacket> {
        let mut out = Vec::new();
        self.process_packet_into(packet, &mut out);
        out
    }

    /// Process an incoming RTP packet into a caller-reused output vector.
    pub fn process_packet_into(&mut self, packet: &RtpPacket, output_packets: &mut Vec<RtpPacket>) {
        let payload = packet.payload();
        if payload.is_empty() {
            return;
        }

        // Synchronize Opus RTP timestamp with camera's 48kHz RTP audio clock
        let packet_ts_48k = if self.source_rate > 0 {
            (packet.timestamp as u64 * 48000 / self.source_rate as u64) as u32
        } else {
            self.out_ts
        };

        if self.last_source_ts.is_none() {
            self.out_ts = packet_ts_48k;
            self.last_source_ts = Some(packet.timestamp);
        } else {
            // Re-sync only if camera clock drifts or jumps significantly (> 5 seconds = 240,000 ticks)
            let diff = packet_ts_48k.wrapping_sub(self.out_ts);
            if diff > 240_000 && diff < (u32::MAX - 240_000) {
                self.out_ts = packet_ts_48k;
            }
        }

        self.decode_scratch.clear();
        if let Some(decoder) = &mut self.aac_decoder {
            decode_aac_payload_into(decoder, payload, &mut self.decode_scratch);
        } else if self.source_codec.contains("PCMU") {
            decode_pcmu_payload_into(payload, &mut self.decode_scratch);
        } else if self.source_codec.contains("PCMA") {
            decode_pcma_payload_into(payload, &mut self.decode_scratch);
        } else {
            return;
        }

        if self.decode_scratch.is_empty() {
            return;
        }

        // Fast-path when source rate & channels already match encoder configuration
        if self.source_rate == self.enc_rate && self.source_channels == self.enc_channels {
            self.pcm_buffer.extend_from_slice(&self.decode_scratch);
        } else {
            resample_audio(
                &self.decode_scratch,
                self.source_rate,
                self.source_channels,
                self.enc_rate,
                self.enc_channels,
                &mut self.pcm_buffer,
            );
        }

        let mut opus_out = [0u8; 1000];

        // 20ms frame at enc_rate (RTP clock for Opus is always 48kHz = 960 ticks per 20ms)
        let frame_size = (self.enc_rate / 50) as usize;
        let samples_per_frame = frame_size * self.enc_channels;
        let mut offset = 0usize;

        while offset + samples_per_frame <= self.pcm_buffer.len() {
            match self.opus_encoder.encode(
                &self.pcm_buffer[offset..offset + samples_per_frame],
                frame_size,
                &mut opus_out,
            ) {
                Ok(encoded_bytes) => {
                    let rtp = RtpPacket::create(
                        111, // Opus standard payload type
                        self.out_seq,
                        self.out_ts,
                        self.out_ssrc,
                        false,
                        &opus_out[..encoded_bytes],
                    );
                    output_packets.push(rtp);

                    self.out_seq = self.out_seq.wrapping_add(1);
                    self.out_ts = self.out_ts.wrapping_add(960);
                }
                Err(e) => {
                    warn!("Opus encode error: {:?}", e);
                }
            }

            offset += samples_per_frame;
        }

        if offset > 0 {
            self.pcm_buffer.drain(..offset);
        }
    }
}

/// Pure-Rust G.711 (PCMA/PCMU) -> AAC-LC encoder for MP4 recordings.
///
/// Frigate plays recordings through nginx-vod HLS (MPEG-TS), which cannot carry
/// Opus, and standard Frigate records AAC (`preset-record-generic-audio-aac`).
/// The live/WebRTC paths keep Opus (see [`AudioTranscoder`]); only the recording
/// track is transcoded to AAC-LC so the MP4 -> HLS pipeline keeps audio.
///
/// The encoder runs in streaming mode: after each `push_pcm`, every AAC frame
/// whose window decisions are final (two frames behind the input) is emitted via
/// `next_packet`. Each packet is one raw AAC-LC access unit (1024 samples).
pub struct G711ToAacEncoder {
    encoder: AacEncoder,
    source_codec: String,
    source_rate: u32,
    source_channels: usize,
    enc_rate: u32,
    enc_channels: u16,
    decode_scratch: Vec<f32>,
    pcm_buffer: Vec<f32>,
    asc: Vec<u8>,
}

impl G711ToAacEncoder {
    /// G.711 is always 8 kHz mono and AAC-LC supports 8 kHz natively, so no
    /// resampling is needed in the common case. 48 kb/s mono is transparent for
    /// narrowband speech.
    pub fn new(codec: &Codec) -> Self {
        let name_upper = codec.name.to_uppercase();
        let source_rate = codec.clock_rate.max(1);
        let source_channels = codec.channels.unwrap_or(1).max(1) as usize;
        let enc_rate = match source_rate {
            8000 | 16000 | 24000 | 32000 | 44100 | 48000 => source_rate,
            _ => 8000,
        };
        let enc_channels = source_channels.clamp(1, 2) as u16;

        let mut encoder = AacEncoder::new(AacEncoderConfig {
            bitrate_bps: if enc_channels == 1 { 48_000 } else { 96_000 },
            ..AacEncoderConfig::default()
        });
        // Emit frames as PCM arrives instead of buffering the whole stream.
        encoder.set_streaming(true);

        let asc = audio_specific_config_bytes(enc_rate, enc_channels);

        info!(
            codec = %name_upper,
            rate = source_rate,
            channels = source_channels,
            enc_rate = enc_rate,
            enc_channels = enc_channels,
            "Recording audio transcoder initialized ({} -> AAC-LC {}Hz {}ch)",
            name_upper,
            enc_rate,
            enc_channels
        );

        Self {
            encoder,
            source_codec: name_upper,
            source_rate,
            source_channels,
            enc_rate,
            enc_channels,
            decode_scratch: Vec::with_capacity(2048),
            pcm_buffer: Vec::with_capacity(4096),
            asc,
        }
    }

    pub fn sample_rate(&self) -> u32 {
        self.enc_rate
    }

    pub fn channels(&self) -> u16 {
        self.enc_channels
    }

    /// MP4 `esds` `DecoderSpecificInfo` (AudioSpecificConfig) for the AAC track.
    pub fn asc(&self) -> &[u8] {
        &self.asc
    }

    /// Decode one G.711 RTP packet, feed the encoder, and append any ready AAC
    /// access units to `out` (caller-reused buffer).
    pub fn process_packet_into(&mut self, packet: &RtpPacket, out: &mut Vec<AudioSample>) {
        let payload = packet.payload();
        if payload.is_empty() {
            return;
        }

        self.decode_scratch.clear();
        if self.source_codec.contains("PCMU") {
            decode_pcmu_payload_into(payload, &mut self.decode_scratch);
        } else if self.source_codec.contains("PCMA") {
            decode_pcma_payload_into(payload, &mut self.decode_scratch);
        } else {
            return;
        }
        if self.decode_scratch.is_empty() {
            return;
        }

        if self.source_rate == self.enc_rate && self.source_channels == self.enc_channels as usize {
            self.pcm_buffer.extend_from_slice(&self.decode_scratch);
        } else {
            resample_audio(
                &self.decode_scratch,
                self.source_rate,
                self.source_channels,
                self.enc_rate,
                self.enc_channels as usize,
                &mut self.pcm_buffer,
            );
        }

        if !self.pcm_buffer.is_empty() {
            if let Err(e) = self
                .encoder
                .push_pcm(&self.pcm_buffer, self.enc_channels, self.enc_rate)
            {
                warn!("AAC encode push_pcm error: {e}");
            }
            self.pcm_buffer.clear();
        }

        loop {
            match self.encoder.next_packet() {
                Ok(pkt) => out.push(AudioSample {
                    duration: pkt.duration,
                    data: pkt.data,
                }),
                Err(rusty_aac::Error::Again) | Err(rusty_aac::Error::Eof) => break,
                Err(e) => {
                    warn!("AAC encode next_packet error: {e}");
                    break;
                }
            }
        }
    }
}

/// Decode RFC 3640 AAC-hbr RTP payload using symphonia-codec-aac into caller-provided buffer
fn decode_aac_payload_into(decoder: &mut AacDecoder, payload: &[u8], out: &mut Vec<f32>) {
    if payload.len() < 4 {
        return;
    }

    // In RFC 3640 mode=AAC-hbr:
    // First 2 bytes is AU-headers-length in bits (big-endian)
    let au_headers_len_bits = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let au_headers_len_bytes = au_headers_len_bits.div_ceil(8);

    let aac_frame = if au_headers_len_bytes > 0 && payload.len() >= 2 + au_headers_len_bytes {
        let au_header = u16::from_be_bytes([payload[2], payload[3]]);
        let au_size = (au_header >> 3) as usize;
        let data_offset = 2 + au_headers_len_bytes;
        if payload.len() >= data_offset + au_size && au_size > 0 {
            &payload[data_offset..data_offset + au_size]
        } else {
            &payload[data_offset..]
        }
    } else {
        // Fallback: raw AAC frame without AU headers
        payload
    };

    let packet_ref = PacketRef::new(0, Timestamp::from(0u32), Duration::from(1024u32), aac_frame);
    match decoder.decode_ref(&packet_ref) {
        Ok(buf_ref) => match buf_ref {
            GenericAudioBufferRef::F32(b) => {
                b.copy_to_vec_interleaved(out);
            }
            GenericAudioBufferRef::S16(b) => {
                b.copy_to_vec_interleaved(out);
            }
            _ => {}
        },
        Err(e) => {
            debug!("AAC decode error (frame len {}): {}", aac_frame.len(), e);
        }
    }
}

const ULAW_TO_F32: [f32; 256] = {
    let mut table = [0.0f32; 256];
    let mut i = 0;
    while i < 256 {
        table[i] = ulaw_to_pcm(i as u8) as f32 / 32768.0;
        i += 1;
    }
    table
};

const ALAW_TO_F32: [f32; 256] = {
    let mut table = [0.0f32; 256];
    let mut i = 0;
    while i < 256 {
        table[i] = alaw_to_pcm(i as u8) as f32 / 32768.0;
        i += 1;
    }
    table
};

/// Decode G.711 u-law payload (8000 Hz, mono) to f32 samples via compile-time LUT
#[inline]
fn decode_pcmu_payload_into(payload: &[u8], out: &mut Vec<f32>) {
    out.reserve(payload.len());
    for &u in payload {
        out.push(ULAW_TO_F32[u as usize]);
    }
}

/// Decode G.711 A-law payload (8000 Hz, mono) to f32 samples via compile-time LUT
#[inline]
fn decode_pcma_payload_into(payload: &[u8], out: &mut Vec<f32>) {
    out.reserve(payload.len());
    for &a in payload {
        out.push(ALAW_TO_F32[a as usize]);
    }
}

/// Standard G.711 u-law expansion to linear 16-bit PCM
#[inline]
const fn ulaw_to_pcm(u: u8) -> i16 {
    let u = !u;
    let sign = u & 0x80;
    let exponent = (u >> 4) & 0x07;
    let mantissa = u & 0x0f;
    let mut sample = ((mantissa as i16) << 3) + 132;
    sample <<= exponent;
    sample -= 132;
    if sign != 0 {
        -sample
    } else {
        sample
    }
}

/// Standard G.711 A-law expansion to linear 16-bit PCM
#[inline]
const fn alaw_to_pcm(a: u8) -> i16 {
    let a = a ^ 0x55;
    let sign = a & 0x80;
    let exponent = (a >> 4) & 0x07;
    let mantissa = a & 0x0f;
    let sample = match exponent {
        0 => ((mantissa as i16) << 4) + 8,
        _ => (((mantissa as i16) << 4) + 264) << (exponent - 1),
    };
    if sign != 0 {
        -sample
    } else {
        sample
    }
}

/// Resample input audio to target sample rate and channel count via linear interpolation.
fn resample_audio(
    input: &[f32],
    in_rate: u32,
    in_channels: usize,
    out_rate: u32,
    out_channels: usize,
    output_buf: &mut Vec<f32>,
) {
    if out_rate == 48000 && out_channels == 2 {
        resample_to_48k_stereo(input, in_rate, in_channels, output_buf);
        return;
    }
    if input.is_empty() || in_rate == 0 || in_channels == 0 || out_rate == 0 || out_channels == 0 {
        return;
    }
    let in_frames = input.len() / in_channels;
    if in_frames == 0 {
        return;
    }
    let out_frames = ((in_frames as u64 * out_rate as u64) / in_rate as u64) as usize;
    output_buf.reserve(out_frames * out_channels);
    let step = in_rate as f64 / out_rate as f64;

    if out_channels == 1 && in_channels == 1 {
        for i in 0..out_frames {
            let src_pos = i as f64 * step;
            let idx0 = src_pos as usize;
            let frac = (src_pos - idx0 as f64) as f32;
            let idx1 = (idx0 + 1).min(in_frames - 1);
            let s0 = input[idx0];
            let s1 = input[idx1];
            output_buf.push(s0 + frac * (s1 - s0));
        }
    } else if out_channels == 1 && in_channels >= 2 {
        for i in 0..out_frames {
            let src_pos = i as f64 * step;
            let idx0 = src_pos as usize;
            let frac = (src_pos - idx0 as f64) as f32;
            let idx1 = (idx0 + 1).min(in_frames - 1);
            let s0 = (input[idx0 * in_channels] + input[idx0 * in_channels + 1]) * 0.5;
            let s1 = (input[idx1 * in_channels] + input[idx1 * in_channels + 1]) * 0.5;
            output_buf.push(s0 + frac * (s1 - s0));
        }
    } else {
        for i in 0..out_frames {
            let src_pos = i as f64 * step;
            let idx0 = src_pos as usize;
            let frac = (src_pos - idx0 as f64) as f32;
            let idx1 = (idx0 + 1).min(in_frames - 1);
            let c0 = input[idx0 * in_channels];
            let c1 = input[idx1 * in_channels];
            let left = c0 + frac * (c1 - c0);
            let right = if in_channels >= 2 {
                let r0 = input[idx0 * in_channels + 1];
                let r1 = input[idx1 * in_channels + 1];
                r0 + frac * (r1 - r0)
            } else {
                left
            };
            output_buf.push(left);
            output_buf.push(right);
        }
    }
}

/// Resample arbitrary input audio to 48000 Hz stereo floats via linear interpolation
fn resample_to_48k_stereo(
    input: &[f32],
    in_rate: u32,
    in_channels: usize,
    output_buf: &mut Vec<f32>,
) {
    if input.is_empty() || in_rate == 0 || in_channels == 0 {
        return;
    }

    // Fast-path 1: 48kHz stereo input is already in destination format (direct copy)
    if in_rate == 48000 && in_channels == 2 {
        output_buf.extend_from_slice(input);
        return;
    }

    // Fast-path 2: 48kHz mono input (direct duplicate each sample into L/R, no interpolation)
    if in_rate == 48000 && in_channels == 1 {
        output_buf.reserve(input.len() * 2);
        for &sample in input {
            output_buf.push(sample);
            output_buf.push(sample);
        }
        return;
    }

    let in_frames = input.len() / in_channels;
    if in_frames == 0 {
        return;
    }

    // Fast-path 3: 16kHz mono input (exact 3x upsample, zero f64 floor/division)
    if in_rate == 16000 && in_channels == 1 {
        output_buf.reserve(in_frames * 6);
        for i in 0..in_frames {
            let s0 = input[i];
            let s1 = input[(i + 1).min(in_frames - 1)];
            let step = (s1 - s0) * (1.0 / 3.0);
            let v1 = s0 + step;
            let v2 = s0 + step * 2.0;
            output_buf.extend_from_slice(&[s0, s0, v1, v1, v2, v2]);
        }
        return;
    }

    // Fast-path 4: 8kHz mono input (exact 6x upsample, zero f64 floor/division)
    if in_rate == 8000 && in_channels == 1 {
        output_buf.reserve(in_frames * 12);
        for i in 0..in_frames {
            let s0 = input[i];
            let s1 = input[(i + 1).min(in_frames - 1)];
            let step = (s1 - s0) * (1.0 / 6.0);
            let v1 = s0 + step;
            let v2 = s0 + step * 2.0;
            let v3 = s0 + step * 3.0;
            let v4 = s0 + step * 4.0;
            let v5 = s0 + step * 5.0;
            output_buf.extend_from_slice(&[s0, s0, v1, v1, v2, v2, v3, v3, v4, v4, v5, v5]);
        }
        return;
    }

    let out_frames = ((in_frames as u64 * 48000) / in_rate as u64) as usize;
    output_buf.reserve(out_frames * 2);

    let step = in_rate as f64 / 48000.0;

    if in_channels == 1 {
        for i in 0..out_frames {
            let src_pos = i as f64 * step;
            let idx0 = src_pos as usize;
            let frac = (src_pos - idx0 as f64) as f32;
            let idx1 = (idx0 + 1).min(in_frames - 1);
            let s0 = input[idx0];
            let s1 = input[idx1];
            let val = s0 + frac * (s1 - s0);
            output_buf.push(val);
            output_buf.push(val);
        }
    } else {
        for i in 0..out_frames {
            let src_pos = i as f64 * step;
            let idx0 = src_pos as usize;
            let frac = (src_pos - idx0 as f64) as f32;
            let idx1 = (idx0 + 1).min(in_frames - 1);

            let left0 = input[idx0 * in_channels];
            let left1 = input[idx1 * in_channels];
            let left = left0 + frac * (left1 - left0);

            let right0 = input[idx0 * in_channels + 1];
            let right1 = input[idx1 * in_channels + 1];
            let right = right0 + frac * (right1 - right0);

            output_buf.push(left);
            output_buf.push(right);
        }
    }
}

/// Parse or derive MPEG-4 AudioSpecificConfig (ASC) bytes
fn parse_aac_config(fmtp: Option<&str>, rate: u32, channels: usize) -> Vec<u8> {
    if let Some(f) = fmtp {
        for part in f.split(';') {
            let trimmed = part.trim();
            if let Some(val) = trimmed.strip_prefix("config=")
                && let Ok(bytes) = hex::decode(val.trim())
                    && !bytes.is_empty() {
                        return bytes;
                    }
        }
    }
    generate_asc(rate, channels)
}

/// Generate a 2-byte AudioSpecificConfig for AAC-LC
fn generate_asc(rate: u32, channels: usize) -> Vec<u8> {
    let rate_idx: u8 = match rate {
        96000 => 0x0,
        88200 => 0x1,
        64000 => 0x2,
        48000 => 0x3,
        44100 => 0x4,
        32000 => 0x5,
        24000 => 0x6,
        22050 => 0x7,
        16000 => 0x8,
        12000 => 0x9,
        11025 => 0xa,
        8000 => 0xb,
        7350 => 0xc,
        _ => 0x4, // Default to 44.1kHz
    };

    let channel_cfg: u8 = match channels {
        1 => 1,
        2 => 2,
        _ => 1,
    };

    // AudioSpecificConfig:
    // audioObjectType (5 bits) = 2 (AAC LC)
    // samplingFrequencyIndex (4 bits)
    // channelConfiguration (4 bits)
    // frameLengthFlag (1 bit) = 0 (1024)
    // dependsOnCoreCoder (1 bit) = 0
    // extensionFlag (1 bit) = 0
    let b0 = (2 << 3) | (rate_idx >> 1);
    let b1 = ((rate_idx & 0x1) << 7) | (channel_cfg << 3);

    vec![b0, b1]
}

pub struct OpusToG711Decoder {
    decoder: opus_pure::OpusDecoder,
    pcm_out: [i16; 960],
}

impl OpusToG711Decoder {
    pub fn new() -> Result<Self> {
        let decoder = opus_pure::OpusDecoder::new(8000, 1)
            .map_err(|e| anyhow::anyhow!("Failed to init Opus decoder: {:?}", e))?;
        Ok(Self {
            decoder,
            pcm_out: [0i16; 960],
        })
    }

    /// Decode incoming Opus packet and return G.711 (PCMU or PCMA) audio bytes.
    pub fn decode_to_g711(&mut self, opus_data: &[u8], is_pcmu: bool) -> Result<Bytes> {
        let n_samples = self
            .decoder
            .decode_s16(opus_data, 960, &mut self.pcm_out)
            .map_err(|e| anyhow::anyhow!("Opus decode error: {:?}", e))?;
        if n_samples == 0 {
            return Ok(Bytes::new());
        }

        let mut out = Vec::with_capacity(n_samples);
        if is_pcmu {
            for &s in &self.pcm_out[..n_samples] {
                out.push(crate::backchannel::pcm::s16_to_ulaw(s));
            }
        } else {
            for &s in &self.pcm_out[..n_samples] {
                out.push(crate::backchannel::pcm::s16_to_alaw(s));
            }
        }
        Ok(Bytes::from(out))
    }
}

/// Pure-Rust AAC to G.711 (PCMU or PCMA) decoder for SIP two-way talk
pub struct AacToG711Decoder {
    decoder: AacDecoder,
    clock_rate: u32,
    channels: usize,
    decode_scratch: Vec<f32>,
}

impl AacToG711Decoder {
    pub fn new(source_codec: &Codec) -> Result<Self> {
        let clock_rate = source_codec.clock_rate;
        let channels = source_codec.channels.unwrap_or(1) as usize;

        let supported = AacDecoder::supported_codecs();
        if supported.is_empty() {
            bail!("No supported AAC codecs found in symphonia-codec-aac");
        }

        let mut params = AudioCodecParameters::new();
        params.for_codec(supported[0].id);
        params.with_sample_rate(clock_rate);

        let extra_data = parse_aac_config(source_codec.fmtp.as_deref(), clock_rate, channels);
        params.with_extra_data(extra_data.into_boxed_slice());

        let decoder = match AacDecoder::try_new(&params, &AudioDecoderOptions::default()) {
            Ok(dec) => dec,
            Err(_) => {
                let fallback = generate_asc(clock_rate, channels);
                params.with_extra_data(fallback.into_boxed_slice());
                AacDecoder::try_new(&params, &AudioDecoderOptions::default())
                    .context("Failed to initialize pure-Rust AAC decoder with fallback config")?
            }
        };

        Ok(Self {
            decoder,
            clock_rate,
            channels,
            decode_scratch: Vec::with_capacity(2048),
        })
    }

    fn decode_resampled_samples(
        &mut self,
        payload: &[u8],
        target_rate_hz: u32,
        mut emit: impl FnMut(i16),
    ) -> usize {
        self.decode_scratch.clear();
        decode_aac_payload_into(&mut self.decoder, payload, &mut self.decode_scratch);
        if self.decode_scratch.is_empty() {
            return 0;
        }

        let ch = self.channels.max(1);
        let in_frames = self.decode_scratch.len() / ch;
        if in_frames == 0 {
            return 0;
        }

        let ratio = self.clock_rate as f64 / target_rate_hz as f64;
        let num_out = ((in_frames as f64) / ratio) as usize;
        let mut src_pos = 0.0f64;
        if ch == 2 {
            while (src_pos as usize) < in_frames {
                let idx = (src_pos as usize) * 2;
                let sample = (self.decode_scratch[idx] + self.decode_scratch[idx + 1]) * 0.5;
                emit((sample.clamp(-1.0, 1.0) * 32767.0) as i16);
                src_pos += ratio;
            }
        } else {
            while (src_pos as usize) < in_frames {
                let sample = self.decode_scratch[src_pos as usize];
                emit((sample.clamp(-1.0, 1.0) * 32767.0) as i16);
                src_pos += ratio;
            }
        }
        num_out
    }

    /// Decode incoming AAC RTP packet and return G.711 (PCMU or PCMA) audio bytes at 8000 Hz.
    pub fn decode_to_g711(&mut self, payload: &[u8], is_pcmu: bool) -> Bytes {
        let mut out = Vec::with_capacity(256);
        self.decode_resampled_samples(payload, 8000, |s16| {
            out.push(if is_pcmu {
                crate::backchannel::pcm::s16_to_ulaw(s16)
            } else {
                crate::backchannel::pcm::s16_to_alaw(s16)
            });
        });
        Bytes::from(out)
    }

    /// Decode incoming AAC RTP packet and return RFC 3551 big-endian L16 audio bytes at 16000 Hz.
    pub fn decode_to_l16_16k(&mut self, payload: &[u8]) -> Vec<u8> {
        let mut out = Vec::with_capacity(2048);
        self.decode_resampled_samples(payload, 16000, |s16| {
            out.extend_from_slice(&s16.to_be_bytes());
        });
        out
    }
}

/// Unified camera microphone audio decoder for SIP phone listeners.
/// Automatically handles native PCMU/PCMA, Opus, or AAC (MPEG4-GENERIC).
pub enum CameraAudioDecoder {
    Direct { is_pcma: bool, is_pcmu: bool },
    Opus(Box<OpusToG711Decoder>),
    Aac(Box<AacToG711Decoder>),
}

impl CameraAudioDecoder {
    pub fn new(codec: &Codec) -> Result<Self> {
        let name_upper = codec.name.to_uppercase();
        if name_upper.contains("MPEG4-GENERIC") || name_upper.contains("AAC") {
            Ok(Self::Aac(Box::new(AacToG711Decoder::new(codec)?)))
        } else if name_upper.contains("OPUS") {
            Ok(Self::Opus(Box::new(OpusToG711Decoder::new()?)))
        } else {
            let is_pcma = codec.payload_type == 8 || name_upper == "PCMA";
            let is_pcmu = codec.payload_type == 0 || name_upper == "PCMU";
            Ok(Self::Direct { is_pcma, is_pcmu })
        }
    }

    /// Decode or transcode incoming camera audio payload to 8000 Hz G.711 (PCMU or PCMA)
    pub fn decode_to_g711(&mut self, payload: &[u8], target_is_pcmu: bool) -> Bytes {
        match self {
            Self::Direct { is_pcma, is_pcmu } => {
                if *is_pcma && target_is_pcmu {
                    let mut data = payload.to_vec();
                    crate::backchannel::pcm::transcode_alaw_to_ulaw(&mut data);
                    Bytes::from(data)
                } else if *is_pcmu && !target_is_pcmu {
                    let mut data = payload.to_vec();
                    crate::backchannel::pcm::transcode_ulaw_to_alaw(&mut data);
                    Bytes::from(data)
                } else if *is_pcma || *is_pcmu {
                    Bytes::copy_from_slice(payload)
                } else {
                    Bytes::new()
                }
            }
            Self::Opus(dec) => dec.decode_to_g711(payload, target_is_pcmu).unwrap_or_default(),
            Self::Aac(dec) => dec.decode_to_g711(payload, target_is_pcmu),
        }
    }

    /// Decode or convert incoming camera audio payload to 16000 Hz big-endian L16 PCM.
    pub fn decode_to_l16_16k(&mut self, payload: &[u8]) -> Vec<u8> {
        match self {
            Self::Direct { is_pcma, is_pcmu } => {
                if *is_pcma || *is_pcmu {
                    crate::backchannel::pcm::g711_8k_to_l16_16k(payload, *is_pcma)
                } else {
                    Vec::new()
                }
            }
            Self::Opus(dec) => {
                let g711 = dec.decode_to_g711(payload, false).unwrap_or_default();
                if g711.is_empty() {
                    Vec::new()
                } else {
                    crate::backchannel::pcm::g711_8k_to_l16_16k(&g711, true)
                }
            }
            Self::Aac(dec) => dec.decode_to_l16_16k(payload),
        }
    }
}

mod rand {
    use std::sync::atomic::{AtomicU32, Ordering};
    static SEED: AtomicU32 = AtomicU32::new(0x1337cafe);

    pub fn random_u32() -> u32 {
        let prev = SEED.fetch_add(0x9e3779b9, Ordering::Relaxed);
        prev ^ (prev >> 16)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_g711_decode() {
        assert_eq!(ulaw_to_pcm(0xFF), 0); // 0xFF in u-law is zero
        let pcm_a = alaw_to_pcm(0xD5);
        assert_eq!(pcm_a, -8);
    }

    #[test]
    fn test_resample_48k() {
        let input = vec![0.5f32; 160]; // 10ms of 16kHz mono
        let mut out = Vec::new();
        resample_to_48k_stereo(&input, 16000, 1, &mut out);
        // 10ms at 48kHz stereo = 480 frames * 2 = 960 samples
        assert_eq!(out.len(), 960);
        assert!((out[0] - 0.5).abs() < 1e-4);
        assert!((out[1] - 0.5).abs() < 1e-4);

        // Test 48kHz stereo passthrough fast-path
        let stereo_48k = vec![0.1f32, 0.2f32, 0.3f32, 0.4f32];
        let mut out_stereo = Vec::new();
        resample_to_48k_stereo(&stereo_48k, 48000, 2, &mut out_stereo);
        assert_eq!(out_stereo, stereo_48k);

        // Test 48kHz mono duplicate fast-path
        let mono_48k = vec![0.7f32, 0.8f32];
        let mut out_mono = Vec::new();
        resample_to_48k_stereo(&mono_48k, 48000, 1, &mut out_mono);
        assert_eq!(out_mono, vec![0.7f32, 0.7f32, 0.8f32, 0.8f32]);
    }

    #[test]
    fn test_opus_transcoder_pcmu() {
        let codec = Codec::new_pcmu();
        let mut transcoder = AudioTranscoder::new(&codec).expect("transcoder init");
        // Send 160 bytes of PCMU (20ms at 8000Hz)
        let rtp = RtpPacket::create(0, 1, 0, 1234, false, &[0xFF; 160]);
        let out = transcoder.process_packet(&rtp);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].payload_type, 111);
        assert!(!out[0].payload().is_empty());
    }

    #[test]
    fn test_opus_transcoder_aac_init() {
        let codec = Codec::new_aac();
        let transcoder = AudioTranscoder::new(&codec);
        assert!(transcoder.is_ok());
    }

    #[test]
    fn test_opus_to_g711_decoder() {
        let codec = Codec::new_pcmu();
        let mut transcoder = AudioTranscoder::new(&codec).expect("transcoder init");
        let rtp = RtpPacket::create(0, 1, 0, 1234, false, &[0xFF; 160]);
        let opus_pkts = transcoder.process_packet(&rtp);
        assert!(!opus_pkts.is_empty());

        let mut dec = OpusToG711Decoder::new().expect("decoder init");
        let g711 = dec.decode_to_g711(opus_pkts[0].payload(), true).expect("decode");
        assert_eq!(g711.len(), 160); // 20ms at 8kHz is 160 samples
    }

    #[test]
    fn test_g711_opus_tuning_and_roundtrip() {
        // The G.711 -> Opus path is tuned for 8 kHz mono speech: 24 kb/s,
        // complexity 5, voice-pinned SILK, narrowband cap.
        for codec in [Codec::new_pcma(), Codec::new_pcmu()] {
            let mut t = AudioTranscoder::new(&codec).expect("transcoder init");
            assert_eq!(t.enc_rate, 8000);
            assert_eq!(t.enc_channels, 1);
            assert_eq!(t.opus_encoder.bitrate_bps, 24000);
            assert_eq!(t.opus_encoder.complexity, 5);
            assert_eq!(t.opus_encoder.signal_type, Some(Signal::Voice));
            assert_eq!(t.opus_encoder.max_bandwidth, Bandwidth::Narrowband);

            // 200 ms of G.711 -> ten 20 ms Opus packets, each decoding back to
            // exactly 160 samples (8 kHz), proving the tuned stream is valid.
            let mut dec = OpusToG711Decoder::new().expect("decoder init");
            let mut total = 0usize;
            for seq in 0..10u16 {
                let payload = vec![(seq as u8).wrapping_mul(7); 160];
                let rtp = RtpPacket::create(8, seq, seq as u32 * 160, 1234, false, &payload);
                let opus = t.process_packet(&rtp);
                assert_eq!(opus.len(), 1, "one 20ms Opus packet per 20ms input");
                let g711 = dec.decode_to_g711(opus[0].payload(), true).expect("decode");
                assert_eq!(g711.len(), 160);
                total += g711.len();
            }
            assert_eq!(total, 1600);
        }
    }

    #[test]
    fn test_camera_audio_decoder_matrix() {
        // 1. PCMU / PCMA direct
        let pcmu_codec = Codec::new_pcmu();
        let mut pcmu_dec = CameraAudioDecoder::new(&pcmu_codec).expect("pcmu decoder");
        let dummy = vec![0xFFu8; 160];
        let out_pcmu = pcmu_dec.decode_to_g711(&dummy, true);
        assert_eq!(out_pcmu.len(), 160);

        // 2. AAC decoder
        let aac_codec = Codec::new_aac();
        let aac_dec = CameraAudioDecoder::new(&aac_codec);
        assert!(aac_dec.is_ok());

        // 3. Opus decoder
        let opus_codec = Codec::new_opus();
        let opus_dec = CameraAudioDecoder::new(&opus_codec);
        assert!(opus_dec.is_ok());
    }

    #[test]
    fn test_opus_transcoder_native_mono_16k_aac() {
        let codec = Codec::new_aac(); // 16kHz, 1 channel
        let transcoder = AudioTranscoder::new(&codec).expect("transcoder init");
        assert_eq!(transcoder.enc_rate, 16000);
        assert_eq!(transcoder.enc_channels, 1);

        // Verify native 8kHz mono PCMU also encodes cleanly without upsampling
        let pcmu = Codec::new_pcmu();
        let mut pcmu_tc = AudioTranscoder::new(&pcmu).expect("pcmu transcoder");
        assert_eq!(pcmu_tc.enc_rate, 8000);
        assert_eq!(pcmu_tc.enc_channels, 1);
        let mut pkts = Vec::new();
        pcmu_tc.process_packet_into(&RtpPacket::create(0, 1, 0, 1, false, &[0xFF; 320]), &mut pkts);
        assert_eq!(pkts.len(), 2);
        assert_eq!(pkts[1].timestamp.wrapping_sub(pkts[0].timestamp), 960);
    }

    #[test]
    fn test_g711_to_aac_roundtrip() {
        // be valid AAC-LC that decodes back to exactly 1024 samples per frame.
        for codec in [Codec::new_pcma(), Codec::new_pcmu()] {
            let mut enc = G711ToAacEncoder::new(&codec);
            assert_eq!(enc.sample_rate(), 8000);
            assert_eq!(enc.channels(), 1);
            assert_eq!(enc.asc().len(), 2); // 2-byte AudioSpecificConfig for 8kHz mono

            // Push ~600ms of 20ms G.711 packets; streaming AAC emits frames two
            // frames behind, so this yields several access units.
            let mut samples = Vec::new();
            for seq in 0..30u16 {
                let payload = vec![(seq as u8).wrapping_mul(7); 160];
                let rtp = RtpPacket::create(8, seq, seq as u32 * 160, 1234, false, &payload);
                enc.process_packet_into(&rtp, &mut samples);
            }
            assert!(!samples.is_empty(), "expected AAC access units");
            assert!(samples.iter().all(|s| s.duration == 1024));

            // Decode the first access unit with symphonia to prove it is valid AAC-LC.
            let supported = symphonia_codec_aac::AacDecoder::supported_codecs();
            assert!(!supported.is_empty());
            let mut params = AudioCodecParameters::new();
            params.for_codec(supported[0].id);
            params.with_sample_rate(8000);
            params.with_extra_data(enc.asc().to_vec().into_boxed_slice());
            let mut dec = symphonia_codec_aac::AacDecoder::try_new(&params, &AudioDecoderOptions::default())
                .expect("symphonia aac decoder");
            let pkt = PacketRef::new(0, Timestamp::from(0u32), Duration::from(1024u32), &samples[0].data);
            let out = dec.decode_ref(&pkt).expect("decode produced AAC access unit");
            let n = match &out {
                GenericAudioBufferRef::F32(b) => b.samples_planar(),
                GenericAudioBufferRef::S16(b) => b.samples_planar(),
                _ => 0,
            };
            assert_eq!(n, 1024, "one AAC-LC frame decodes to 1024 samples");
        }
    }

    /// Timing harness for the G.711 -> AAC-LC hot path (recordings + MSE live).
    /// Run with:
    ///   cargo test --release --lib audio::tests::bench_g711_to_aac -- --ignored --nocapture
    #[test]
    #[ignore]
    fn bench_g711_to_aac() {
        use std::time::Instant;
        for codec in [Codec::new_pcma(), Codec::new_pcmu()] {
            let mut enc = G711ToAacEncoder::new(&codec);
            // 60 s of 20 ms packets = 3000 packets.
            let packets = 3000usize;
            // Varying payload (LCG) so the encoder sees a non-trivial signal,
            // not the near-silence a constant byte would decode to.
            let payload: Vec<u8> = (0..160)
                .map(|i| (i as u8).wrapping_mul(73).wrapping_add(19))
                .collect();
            let mut out: Vec<AudioSample> = Vec::with_capacity(4096);
            // Warm up.
            for seq in 0..50u16 {
                let rtp = RtpPacket::create(8, seq, seq as u32 * 160, 1234, false, &payload);
                enc.process_packet_into(&rtp, &mut out);
            }
            out.clear();
            let t0 = Instant::now();
            for seq in 0..packets as u16 {
                let rtp = RtpPacket::create(8, seq, seq as u32 * 160, 1234, false, &payload);
                enc.process_packet_into(&rtp, &mut out);
            }
            let dt = t0.elapsed();
            let audio_secs = packets as f64 * 0.02;
            println!(
                "{:?}: encoded {:.1}s audio in {:.2} ms => {:.1}x realtime, {:.3} ms/frame, {} frames",
                codec.name,
                audio_secs,
                dt.as_secs_f64() * 1000.0,
                audio_secs / dt.as_secs_f64(),
                dt.as_secs_f64() * 1000.0 / (packets as f64 / 6.4),
                out.len()
            );
        }
    }
}
