#![allow(dead_code)]

/// Pure-Rust fragmented MP4 (fMP4 / ISO BMFF) muxer for MSE streaming
pub struct BoxWriter {
    pub buf: Vec<u8>,
}

impl BoxWriter {
    pub fn new() -> Self {
        Self {
            buf: Vec::with_capacity(1024),
        }
    }

    pub fn with_capacity(cap: usize) -> Self {
        Self {
            buf: Vec::with_capacity(cap),
        }
    }

    pub fn start_box(&mut self, name: &[u8; 4]) -> usize {
        let pos = self.buf.len();
        self.buf.extend_from_slice(&[0, 0, 0, 0]); // placeholder for 32-bit size
        self.buf.extend_from_slice(name);
        pos
    }

    pub fn end_box(&mut self, pos: usize) {
        let size = (self.buf.len() - pos) as u32;
        self.buf[pos..pos + 4].copy_from_slice(&size.to_be_bytes());
    }

    pub fn write_box(&mut self, name: &[u8; 4], payload: &[u8]) {
        let size = (8 + payload.len()) as u32;
        self.buf.extend_from_slice(&size.to_be_bytes());
        self.buf.extend_from_slice(name);
        self.buf.extend_from_slice(payload);
    }

    pub fn write_full_box(&mut self, name: &[u8; 4], version: u8, flags: u32, payload: &[u8]) {
        let size = (12 + payload.len()) as u32;
        self.buf.extend_from_slice(&size.to_be_bytes());
        self.buf.extend_from_slice(name);
        self.buf.push(version);
        self.buf.push(((flags >> 16) & 0xFF) as u8);
        self.buf.push(((flags >> 8) & 0xFF) as u8);
        self.buf.push((flags & 0xFF) as u8);
        self.buf.extend_from_slice(payload);
    }

    pub fn start_full_box(&mut self, name: &[u8; 4], version: u8, flags: u32) -> usize {
        let pos = self.buf.len();
        self.buf.extend_from_slice(&[0, 0, 0, 0]);
        self.buf.extend_from_slice(name);
        self.buf.push(version);
        self.buf.push(((flags >> 16) & 0xFF) as u8);
        self.buf.push(((flags >> 8) & 0xFF) as u8);
        self.buf.push((flags & 0xFF) as u8);
        pos
    }

    #[inline]
    pub fn put_u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    #[inline]
    pub fn put_u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub fn put_i16(&mut self, v: i16) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub fn put_u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_be_bytes());
    }

    #[inline]
    pub fn put_zeros(&mut self, count: usize) {
        self.buf.resize(self.buf.len() + count, 0);
    }

    #[inline]
    pub fn put_slice(&mut self, s: &[u8]) {
        self.buf.extend_from_slice(s);
    }
}

#[derive(Debug, Clone)]
pub struct VideoSample {
    pub is_keyframe: bool,
    pub duration: u32,
    pub nalus: Vec<bytes::Bytes>,
}

#[derive(Debug, Clone)]
pub struct AudioSample {
    pub duration: u32,
    pub data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub enum AudioCodecConfig {
    Aac {
        channels: u16,
        sample_rate: u32,
        config: Vec<u8>,
    },
    /// Opus in MP4 (RFC 7845 `OpusSampleEntry` + `dOps`). Channels/sample_rate
    /// describe the *decoder output*; Opus RTP clock is always 48 kHz.
    Opus {
        channels: u16,
        sample_rate: u32,
    },
    Pcma {
        channels: u16,
        sample_rate: u32,
    },
    Pcmu {
        channels: u16,
        sample_rate: u32,
    },
}

impl AudioCodecConfig {
    pub fn sample_rate(&self) -> u32 {
        match self {
            Self::Aac { sample_rate, .. } => *sample_rate,
            Self::Opus { sample_rate, .. } => *sample_rate,
            Self::Pcma { sample_rate, .. } => *sample_rate,
            Self::Pcmu { sample_rate, .. } => *sample_rate,
        }
    }

    pub fn channels(&self) -> u16 {
        match self {
            Self::Aac { channels, .. } => *channels,
            Self::Opus { channels, .. } => *channels,
            Self::Pcma { channels, .. } => *channels,
            Self::Pcmu { channels, .. } => *channels,
        }
    }

    /// MIME codecs parameter fragment for fMP4/MSE (e.g. `mp4a.40.2`, `opus`).
    pub fn mime_codec(&self) -> &'static str {
        match self {
            Self::Aac { .. } => "mp4a.40.2",
            Self::Opus { .. } => "opus",
            Self::Pcma { .. } | Self::Pcmu { .. } => "mp4a.40.2",
        }
    }
}

#[derive(Debug, Clone)]
pub enum VideoCodecConfig {
    H264 {
        sps: Vec<u8>,
        pps: Vec<u8>,
        width: u32,
        height: u32,
    },
    H265 {
        vps: Vec<u8>,
        sps: Vec<u8>,
        pps: Vec<u8>,
        width: u32,
        height: u32,
    },
}

pub fn write_avc1_stsd(writer: &mut BoxWriter, sps: &[u8], pps: &[u8], width: u32, height: u32) {
    let stsd_pos = writer.start_full_box(b"stsd", 0, 0);
    writer.put_u32(1); // entry_count = 1

    let avc1_pos = writer.start_box(b"avc1");
    writer.put_zeros(6); // reserved
    writer.put_u16(1); // data_reference_index = 1
    writer.put_zeros(16); // pre-defined + reserved + pre-defined(12)
    writer.put_u16(width as u16);
    writer.put_u16(height as u16);
    writer.put_u32(0x00480000); // horizresolution 72 dpi
    writer.put_u32(0x00480000); // vertresolution 72 dpi
    writer.put_u32(0); // reserved
    writer.put_u16(1); // frame_count = 1
    writer.put_zeros(32); // compressorname (32 bytes)
    writer.put_u16(0x0018); // depth = 24
    writer.put_i16(-1); // pre-defined = -1

    let profile = if sps.len() > 1 { sps[1] } else { 0x64 };
    let compat = if sps.len() > 2 { sps[2] } else { 0x00 };
    let level = if sps.len() > 3 { sps[3] } else { 0x28 };

    let avcc_pos = writer.start_box(b"avcC");
    writer.put_u8(1); // configurationVersion = 1
    writer.put_u8(profile);
    writer.put_u8(compat);
    writer.put_u8(level);
    writer.put_u8(0xFF); // lengthSizeMinusOne = 3
    writer.put_u8(0xE1); // numOfSequenceParameterSets = 1
    writer.put_u16(sps.len() as u16);
    writer.put_slice(sps);
    writer.put_u8(1); // numOfPictureParameterSets = 1
    writer.put_u16(pps.len() as u16);
    writer.put_slice(pps);
    writer.end_box(avcc_pos);

    writer.end_box(avc1_pos);
    writer.end_box(stsd_pos);
}

pub fn write_hvc1_stsd(writer: &mut BoxWriter, vps: &[u8], sps: &[u8], pps: &[u8], width: u32, height: u32) {
    let stsd_pos = writer.start_full_box(b"stsd", 0, 0);
    writer.put_u32(1); // entry_count = 1

    let hvc1_pos = writer.start_box(b"hvc1");
    writer.put_zeros(6);
    writer.put_u16(1);
    writer.put_zeros(16);
    writer.put_u16(width as u16);
    writer.put_u16(height as u16);
    writer.put_u32(0x00480000);
    writer.put_u32(0x00480000);
    writer.put_u32(0);
    writer.put_u16(1);
    writer.put_zeros(32);
    writer.put_u16(0x0018);
    writer.put_i16(-1);

    let sps_rbsp = unescape_rbsp(if sps.len() >= 2 { &sps[2..] } else { sps });
    let hvcc_pos = writer.start_box(b"hvcC");
    writer.put_u8(1); // configurationVersion = 1
    if sps_rbsp.len() >= 13 {
        writer.put_slice(&sps_rbsp[1..13]);
    } else {
        writer.put_u8(0x01);
        writer.put_u8(0x60);
        writer.put_zeros(9);
        writer.put_u8(150);
    }
    writer.put_slice(&[0xF0, 0x00, 0xFC, 0xFD, 0xF8, 0xF8, 0x00, 0x00, 0x0F, 0x03]);

    for (nal_type, nalu) in [(32u8, vps), (33u8, sps), (34u8, pps)] {
        writer.put_u8(0x80 | (nal_type & 0x3F));
        writer.put_u16(1);
        writer.put_u16(nalu.len() as u16);
        writer.put_slice(nalu);
    }
    writer.end_box(hvcc_pos);

    writer.end_box(hvc1_pos);
    writer.end_box(stsd_pos);
}

pub fn write_audio_stsd(writer: &mut BoxWriter, codec: &AudioCodecConfig) {
    let stsd_pos = writer.start_full_box(b"stsd", 0, 0);
    writer.put_u32(1); // entry_count = 1

    match codec {
        AudioCodecConfig::Aac {
            channels,
            sample_rate,
            config,
        } => {
            let mp4a_pos = writer.start_box(b"mp4a");
            writer.put_zeros(6); // reserved
            writer.put_u16(1); // data_reference_index = 1
            writer.put_zeros(8); // reserved
            writer.put_u16(*channels);
            writer.put_u16(16); // samplesize = 16
            writer.put_u32(0); // pre_defined + reserved
            writer.put_u32(*sample_rate << 16); // samplerate (16.16)

            let esds_pos = writer.start_full_box(b"esds", 0, 0);
            let dsi_len = 2 + config.len();
            let dcd_payload_len = 13 + dsi_len;
            let dcd_len = 2 + dcd_payload_len;
            let sl_len = 3;
            let es_payload_len = 3 + dcd_len + sl_len;

            // ES_Descriptor (tag 0x03)
            writer.put_u8(0x03);
            writer.put_u8(es_payload_len as u8);
            writer.put_u16(2); // ES_ID = 2
            writer.put_u8(0); // flags

            // DecoderConfigDescriptor (tag 0x04)
            writer.put_u8(0x04);
            writer.put_u8(dcd_payload_len as u8);
            writer.put_u8(0x40); // Audio ISO/IEC 14496-3 (AAC)
            writer.put_u8(0x15); // AudioStream
            writer.put_zeros(11); // bufferSizeDB(3) + maxBitrate(4) + avgBitrate(4)

            // DecoderSpecificInfo (tag 0x05)
            writer.put_u8(0x05);
            writer.put_u8(config.len() as u8);
            writer.put_slice(config);

            // SLConfigDescriptor (tag 0x06)
            writer.put_slice(&[0x06, 0x01, 0x02]);

            writer.end_box(esds_pos);
            writer.end_box(mp4a_pos);
        }
        AudioCodecConfig::Opus {
            channels,
            sample_rate,
        } => {
            // OpusSampleEntry (RFC 7845 §5.1): 'Opus' box with 6 reserved +
            // data_ref_idx + 8 reserved + channelcount(2) + samplesize(2) +
            // pre_defined(2) + reserved(2) + samplerate(4, 16.16) then 'dOps'.
            let opus_pos = writer.start_box(b"Opus");
            writer.put_zeros(6);
            writer.put_u16(1);
            writer.put_zeros(8);
            writer.put_u16(*channels);
            writer.put_u16(16);
            writer.put_u32(0); // pre_defined + reserved
            writer.put_u32(*sample_rate << 16);

            // 'dOps' (RFC 7845 §5.1 — a plain box, NOT a full box):
            // version(1) + OutputChannelCount(1) + PreSkip(2) +
            // InputSampleRate(4, LE) + OutputGain(2) + ChannelMappingFamily(1).
            // For family 0 the StreamCount/CoupledCount/ChannelMapping fields
            // are absent (implicit mono/stereo).
            let dops_pos = writer.start_box(b"dOps");
            writer.put_u8(0); // version
            writer.put_u8(*channels as u8); // OutputChannelCount
            writer.put_u16(312); // pre_skip: 6.5 ms @ 48 kHz
            writer.put_u32(*sample_rate); // InputSampleRate
            writer.put_u16(0); // output gain
            writer.put_u8(0); // channel_mapping_family = 0 (mono/stereo)
            writer.end_box(dops_pos);
            writer.end_box(opus_pos);
        }
        AudioCodecConfig::Pcma {
            channels,
            sample_rate,
        } => {
            let alaw_pos = writer.start_box(b"alaw");
            writer.put_zeros(6);
            writer.put_u16(1);
            writer.put_zeros(8);
            writer.put_u16(*channels);
            writer.put_u16(16);
            writer.put_u32(0);
            writer.put_u32(*sample_rate << 16);
            writer.end_box(alaw_pos);
        }
        AudioCodecConfig::Pcmu {
            channels,
            sample_rate,
        } => {
            let ulaw_pos = writer.start_box(b"ulaw");
            writer.put_zeros(6);
            writer.put_u16(1);
            writer.put_zeros(8);
            writer.put_u16(*channels);
            writer.put_u16(16);
            writer.put_u32(0);
            writer.put_u32(*sample_rate << 16);
            writer.end_box(ulaw_pos);
        }
    }

    writer.end_box(stsd_pos);
}

fn write_dinf(writer: &mut BoxWriter) {
    let dinf_pos = writer.start_box(b"dinf");
    let dref_pos = writer.start_full_box(b"dref", 0, 0);
    writer.put_u32(1); // entry_count = 1
    writer.put_u32(12); // url box size
    writer.put_slice(b"url ");
    writer.put_slice(&[0, 0, 0, 1]); // version 0, flags 1
    writer.end_box(dref_pos);
    writer.end_box(dinf_pos);
}

fn write_unity_matrix(writer: &mut BoxWriter) {
    const UNITY_MATRIX: [u32; 9] = [
        0x00010000, 0, 0,
        0, 0x00010000, 0,
        0, 0, 0x40000000,
    ];
    for val in UNITY_MATRIX {
        writer.put_u32(val);
    }
}

fn write_mvhd(writer: &mut BoxWriter, duration: u32, next_track_id: u32) {
    let pos = writer.start_full_box(b"mvhd", 0, 0);
    writer.put_u32(0); // creation time
    writer.put_u32(0); // modification time
    writer.put_u32(90000); // timescale 90k
    writer.put_u32(duration);
    writer.put_u32(0x00010000); // rate 1.0
    writer.put_u16(0x0100); // vol 1.0
    writer.put_zeros(10); // reserved
    write_unity_matrix(writer);
    writer.put_zeros(24); // pre-defined
    writer.put_u32(next_track_id);
    writer.end_box(pos);
}

fn write_tkhd(writer: &mut BoxWriter, track_id: u32, duration: u32, volume: u16, width: u32, height: u32) {
    let pos = writer.start_full_box(b"tkhd", 0, 0x07);
    writer.put_u32(0);
    writer.put_u32(0);
    writer.put_u32(track_id);
    writer.put_u32(0);
    writer.put_u32(duration);
    writer.put_zeros(8);
    writer.put_u16(0);
    writer.put_u16(0);
    writer.put_u16(volume);
    writer.put_u16(0);
    write_unity_matrix(writer);
    writer.put_u32(width << 16);
    writer.put_u32(height << 16);
    writer.end_box(pos);
}

fn write_mdhd(writer: &mut BoxWriter, timescale: u32, duration: u32) {
    let pos = writer.start_full_box(b"mdhd", 0, 0);
    writer.put_u32(0);
    writer.put_u32(0);
    writer.put_u32(timescale);
    writer.put_u32(duration);
    writer.put_u16(0x55C4); // und
    writer.put_u16(0);
    writer.end_box(pos);
}

fn write_hdlr(writer: &mut BoxWriter, handler_type: &[u8; 4], name: &[u8]) {
    let pos = writer.start_full_box(b"hdlr", 0, 0);
    writer.put_u32(0);
    writer.put_slice(handler_type);
    writer.put_zeros(12);
    writer.put_slice(name);
    writer.end_box(pos);
}

/// Generate a complete, standalone progressive MP4 file (`ftyp` + `moov` + `mdat`)
/// compatible with Frigate, FFmpeg, QuickTime, and browsers.
/// Build the `ftyp` + `moov` + 8-byte `mdat` header for a standalone MP4 file without copying media payloads.
pub fn build_standalone_mp4_header(
    codec_config: &VideoCodecConfig,
    samples: &[VideoSample],
    audio: Option<(&AudioCodecConfig, &[AudioSample])>,
) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }

    let (width, height) = match codec_config {
        VideoCodecConfig::H264 { width, height, .. } => (*width, *height),
        VideoCodecConfig::H265 { width, height, .. } => (*width, *height),
    };

    let audio_count = audio.map(|(_, a)| a.len()).unwrap_or(0);
    let mut writer = BoxWriter::with_capacity(2048 + samples.len() * 12 + audio_count * 12);

    // 1. 'ftyp'
    let ftyp_pos = writer.start_box(b"ftyp");
    writer.put_slice(b"isom");
    writer.put_u32(0x00000200);
    writer.put_slice(b"isomiso2mp41");
    writer.end_box(ftyp_pos);

    let total_video_duration: u32 = samples.iter().map(|s| s.duration).sum();
    let (total_audio_duration_native, audio_duration_90k) = if let Some((acfg, a_samples)) = audio {
        let total_native: u64 = a_samples.iter().map(|s| s.duration as u64).sum();
        let rate = acfg.sample_rate().max(1) as u64;
        let d90k = ((total_native * 90000) / rate) as u32;
        (total_native as u32, d90k)
    } else {
        (0, 0)
    };

    let movie_duration = total_video_duration.max(audio_duration_90k);
    let next_track_id = if audio.is_some() { 3u32 } else { 2u32 };

    // 2. 'moov'
    let moov_pos = writer.start_box(b"moov");
    write_mvhd(&mut writer, movie_duration, next_track_id);

    // ================= TRACK 1: VIDEO =================
    let v_trak_pos = writer.start_box(b"trak");
    write_tkhd(&mut writer, 1, total_video_duration, 0, width, height);

    let v_mdia_pos = writer.start_box(b"mdia");
    write_mdhd(&mut writer, 90000, total_video_duration);
    write_hdlr(&mut writer, b"vide", b"VideoHandler\0");

    let v_minf_pos = writer.start_box(b"minf");
    writer.write_full_box(b"vmhd", 0, 1, &[0u8; 8]);
    write_dinf(&mut writer);

    let v_stbl_pos = writer.start_box(b"stbl");

    match codec_config {
        VideoCodecConfig::H264 { sps, pps, width, height } => {
            write_avc1_stsd(&mut writer, sps, pps, *width, *height);
        }
        VideoCodecConfig::H265 { vps, sps, pps, width, height } => {
            write_hvc1_stsd(&mut writer, vps, sps, pps, *width, *height);
        }
    }

    // 'stts' (run-length encoded video durations written directly into writer.buf)
    let v_stts_pos = writer.start_full_box(b"stts", 0, 0);
    let v_stts_count_pos = writer.buf.len();
    writer.put_u32(0); // placeholder entry_count
    let mut v_stts_entries = 0u32;
    let mut run_count = 0u32;
    let mut run_delta = 0u32;
    for s in samples {
        if run_count > 0 && run_delta == s.duration {
            run_count += 1;
        } else {
            if run_count > 0 {
                writer.put_u32(run_count);
                writer.put_u32(run_delta);
                v_stts_entries += 1;
            }
            run_count = 1;
            run_delta = s.duration;
        }
    }
    if run_count > 0 {
        writer.put_u32(run_count);
        writer.put_u32(run_delta);
        v_stts_entries += 1;
    }
    writer.buf[v_stts_count_pos..v_stts_count_pos + 4].copy_from_slice(&v_stts_entries.to_be_bytes());
    writer.end_box(v_stts_pos);

    // 'stss' (keyframes / sync samples)
    let v_stss_pos = writer.start_full_box(b"stss", 0, 0);
    let v_stss_count_pos = writer.buf.len();
    writer.put_u32(0); // placeholder entry_count
    let mut kf_count = 0u32;
    for (idx, s) in samples.iter().enumerate() {
        if s.is_keyframe {
            writer.put_u32((idx + 1) as u32);
            kf_count += 1;
        }
    }
    if kf_count == 0 && !samples.is_empty() {
        writer.put_u32(1);
        kf_count = 1;
    }
    writer.buf[v_stss_count_pos..v_stss_count_pos + 4].copy_from_slice(&kf_count.to_be_bytes());
    writer.end_box(v_stss_pos);

    // 'stsc' (sample to chunk: 1 sample per chunk)
    let v_stsc_pos = writer.start_full_box(b"stsc", 0, 0);
    writer.put_u32(1);
    writer.put_u32(1);
    writer.put_u32(1);
    writer.put_u32(1);
    writer.end_box(v_stsc_pos);

    // 'stsz' (sample sizes, summing s.nalus only once)
    let v_stsz_pos = writer.start_full_box(b"stsz", 0, 0);
    writer.put_u32(0); // variable sample_size
    writer.put_u32(samples.len() as u32);
    let v_stsz_entries_pos = writer.buf.len();
    let mut total_video_bytes = 0usize;
    for s in samples {
        let s_size: usize = s.nalus.iter().map(|n| 4 + n.len()).sum();
        total_video_bytes += s_size;
        writer.put_u32(s_size as u32);
    }
    writer.end_box(v_stsz_pos);

    // 'stco' (chunk offsets placeholder for video)
    let v_stco_pos = writer.start_full_box(b"stco", 0, 0);
    writer.put_u32(samples.len() as u32);
    let v_stco_entries_pos = writer.buf.len();
    writer.put_zeros(samples.len() * 4);
    writer.end_box(v_stco_pos);

    writer.end_box(v_stbl_pos);
    writer.end_box(v_minf_pos);
    writer.end_box(v_mdia_pos);
    writer.end_box(v_trak_pos);

    // ================= TRACK 2: AUDIO (OPTIONAL) =================
    let mut a_stco_info: Option<(usize, usize)> = None;
    let mut total_audio_bytes = 0usize;
    if let Some((acfg, a_samples)) = audio
        && !a_samples.is_empty()
    {
        let a_trak_pos = writer.start_box(b"trak");
        write_tkhd(&mut writer, 2, audio_duration_90k, 0x0100, 0, 0);

        let a_mdia_pos = writer.start_box(b"mdia");
        write_mdhd(&mut writer, acfg.sample_rate(), total_audio_duration_native);
        write_hdlr(&mut writer, b"soun", b"SoundHandler\0");

        let a_minf_pos = writer.start_box(b"minf");
        writer.write_full_box(b"smhd", 0, 0, &[0u8; 4]);
        write_dinf(&mut writer);

        let a_stbl_pos = writer.start_box(b"stbl");
        write_audio_stsd(&mut writer, acfg);

        // 'stts'
        let a_stts_pos = writer.start_full_box(b"stts", 0, 0);
        let a_stts_count_pos = writer.buf.len();
        writer.put_u32(0);
        let mut a_stts_entries = 0u32;
        let mut a_run_count = 0u32;
        let mut a_run_delta = 0u32;
        for s in a_samples.iter() {
            if a_run_count > 0 && a_run_delta == s.duration {
                a_run_count += 1;
            } else {
                if a_run_count > 0 {
                    writer.put_u32(a_run_count);
                    writer.put_u32(a_run_delta);
                    a_stts_entries += 1;
                }
                a_run_count = 1;
                a_run_delta = s.duration;
            }
        }
        if a_run_count > 0 {
            writer.put_u32(a_run_count);
            writer.put_u32(a_run_delta);
            a_stts_entries += 1;
        }
        writer.buf[a_stts_count_pos..a_stts_count_pos + 4].copy_from_slice(&a_stts_entries.to_be_bytes());
        writer.end_box(a_stts_pos);

        // 'stsc' (1 audio sample per chunk)
        let a_stsc_pos = writer.start_full_box(b"stsc", 0, 0);
        writer.put_u32(1);
        writer.put_u32(1);
        writer.put_u32(1);
        writer.put_u32(1);
        writer.end_box(a_stsc_pos);

        // 'stsz'
        let a_stsz_pos = writer.start_full_box(b"stsz", 0, 0);
        writer.put_u32(0);
        writer.put_u32(a_samples.len() as u32);
        let a_stsz_entries_pos = writer.buf.len();
        for s in a_samples.iter() {
            let sz = s.data.len();
            total_audio_bytes += sz;
            writer.put_u32(sz as u32);
        }
        writer.end_box(a_stsz_pos);

        // 'stco'
        let a_stco_pos = writer.start_full_box(b"stco", 0, 0);
        writer.put_u32(a_samples.len() as u32);
        let a_stco_entries_pos = writer.buf.len();
        writer.put_zeros(a_samples.len() * 4);
        writer.end_box(a_stco_pos);
        a_stco_info = Some((a_stsz_entries_pos, a_stco_entries_pos));

        writer.end_box(a_stbl_pos);
        writer.end_box(a_minf_pos);
        writer.end_box(a_mdia_pos);
        writer.end_box(a_trak_pos);
    }

    writer.end_box(moov_pos);

    // Now moov is closed and its length is fixed!
    let mdat_pos = writer.buf.len();
    let mut current_offset = (mdat_pos + 8) as u32;

    // Patch video stco offsets directly from already-written v_stsz entries
    for i in 0..samples.len() {
        let stsz_off = v_stsz_entries_pos + i * 4;
        let s_size = u32::from_be_bytes([
            writer.buf[stsz_off],
            writer.buf[stsz_off + 1],
            writer.buf[stsz_off + 2],
            writer.buf[stsz_off + 3],
        ]);
        let target = v_stco_entries_pos + i * 4;
        writer.buf[target..target + 4].copy_from_slice(&current_offset.to_be_bytes());
        current_offset += s_size;
    }

    // Patch audio stco offsets directly from a_stsz entries
    if let (Some((a_stsz_entries_pos, a_stco_entries_pos)), Some((_, a_samples))) = (a_stco_info, audio) {
        for i in 0..a_samples.len() {
            let stsz_off = a_stsz_entries_pos + i * 4;
            let s_size = u32::from_be_bytes([
                writer.buf[stsz_off],
                writer.buf[stsz_off + 1],
                writer.buf[stsz_off + 2],
                writer.buf[stsz_off + 3],
            ]);
            let target = a_stco_entries_pos + i * 4;
            writer.buf[target..target + 4].copy_from_slice(&current_offset.to_be_bytes());
            current_offset += s_size;
        }
    }

    // 3. 'mdat' header
    let mdat_size = (8 + total_video_bytes + total_audio_bytes) as u32;
    writer.put_u32(mdat_size);
    writer.put_slice(b"mdat");

    writer.buf
}

/// Stream a standalone MP4 file directly to a `Write` sink without duplicating NALU buffers in memory.
pub fn write_standalone_mp4<W: std::io::Write>(
    out: &mut W,
    codec_config: &VideoCodecConfig,
    samples: &[VideoSample],
    audio: Option<(&AudioCodecConfig, &[AudioSample])>,
) -> std::io::Result<usize> {
    if samples.is_empty() {
        return Ok(0);
    }

    let header = build_standalone_mp4_header(codec_config, samples, audio);
    out.write_all(&header)?;
    let mut total_written = header.len();

    for s in samples {
        for nalu in &s.nalus {
            out.write_all(&(nalu.len() as u32).to_be_bytes())?;
            out.write_all(nalu)?;
            total_written += 4 + nalu.len();
        }
    }

    if let Some((_, a_samples)) = audio {
        for s in a_samples {
            out.write_all(&s.data)?;
            total_written += s.data.len();
        }
    }

    Ok(total_written)
}

pub fn build_standalone_mp4(
    codec_config: &VideoCodecConfig,
    samples: &[VideoSample],
    audio: Option<(&AudioCodecConfig, &[AudioSample])>,
) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }
    let mut buf = build_standalone_mp4_header(codec_config, samples, audio);
    if buf.len() >= 8 {
        let mdat_size = u32::from_be_bytes([buf[buf.len() - 8], buf[buf.len() - 7], buf[buf.len() - 6], buf[buf.len() - 5]]) as usize;
        buf.reserve(mdat_size.saturating_sub(8));
    }
    for s in samples {
        for nalu in &s.nalus {
            buf.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
            buf.extend_from_slice(nalu);
        }
    }
    if let Some((_, a_samples)) = audio {
        for s in a_samples {
            buf.extend_from_slice(&s.data);
        }
    }
    buf
}

fn write_audio_trak_fmp4(writer: &mut BoxWriter, codec: &AudioCodecConfig) {
    // 'trak' box for audio (Track ID = 2)
    let trak_pos = writer.start_box(b"trak");
    write_tkhd(writer, 2, 0, 0x0100, 0, 0); // volume = 1.0

    let mdia_pos = writer.start_box(b"mdia");
    write_mdhd(writer, codec.sample_rate(), 0);
    write_hdlr(writer, b"soun", b"SoundHandler\0");

    let minf_pos = writer.start_box(b"minf");
    writer.write_full_box(b"smhd", 0, 0, &[0u8; 4]);
    write_dinf(writer);

    let stbl_pos = writer.start_box(b"stbl");
    write_audio_stsd(writer, codec);

    writer.write_full_box(b"stts", 0, 0, &[0u8; 4]);
    writer.write_full_box(b"stsc", 0, 0, &[0u8; 4]);
    writer.write_full_box(b"stsz", 0, 0, &[0u8; 8]);
    writer.write_full_box(b"stco", 0, 0, &[0u8; 4]);

    writer.end_box(stbl_pos);
    writer.end_box(minf_pos);
    writer.end_box(mdia_pos);
    writer.end_box(trak_pos);
}

fn make_fmp4_init_segment_av(codec: &VideoCodecConfig, audio: Option<&AudioCodecConfig>) -> Vec<u8> {
    let mut writer = BoxWriter::with_capacity(if audio.is_some() { 2048 } else { 1024 });

    // 1. 'ftyp' box
    let ftyp_pos = writer.start_box(b"ftyp");
    writer.put_slice(b"isom");
    writer.put_u32(0x00000200);
    writer.put_slice(b"isomiso6mp41");
    writer.end_box(ftyp_pos);

    // 2. 'moov' box
    let moov_pos = writer.start_box(b"moov");
    write_mvhd(&mut writer, 0, if audio.is_some() { 3 } else { 2 });

    // 'trak' box (Video Track ID = 1)
    let trak_pos = writer.start_box(b"trak");
    let (width, height) = match codec {
        VideoCodecConfig::H264 { width, height, .. } => (*width, *height),
        VideoCodecConfig::H265 { width, height, .. } => (*width, *height),
    };
    write_tkhd(&mut writer, 1, 0, 0, width, height);

    let mdia_pos = writer.start_box(b"mdia");
    write_mdhd(&mut writer, 90000, 0);
    write_hdlr(&mut writer, b"vide", b"VideoHandler\0");

    let minf_pos = writer.start_box(b"minf");
    writer.write_full_box(b"vmhd", 0, 1, &[0u8; 8]);
    write_dinf(&mut writer);

    let stbl_pos = writer.start_box(b"stbl");
    match codec {
        VideoCodecConfig::H264 { sps, pps, width, height } => {
            write_avc1_stsd(&mut writer, sps, pps, *width, *height);
        }
        VideoCodecConfig::H265 { vps, sps, pps, width, height } => {
            write_hvc1_stsd(&mut writer, vps, sps, pps, *width, *height);
        }
    }

    writer.write_full_box(b"stts", 0, 0, &[0u8; 4]);
    writer.write_full_box(b"stsc", 0, 0, &[0u8; 4]);
    writer.write_full_box(b"stsz", 0, 0, &[0u8; 8]);
    writer.write_full_box(b"stco", 0, 0, &[0u8; 4]);

    writer.end_box(stbl_pos);
    writer.end_box(minf_pos);
    writer.end_box(mdia_pos);
    writer.end_box(trak_pos);

    // 'trak' box (Audio Track ID = 2, optional)
    if let Some(acfg) = audio {
        write_audio_trak_fmp4(&mut writer, acfg);
    }

    // 'mvex' box (Movie Extends)
    let mvex_pos = writer.start_box(b"mvex");
    let trex_pos = writer.start_full_box(b"trex", 0, 0);
    writer.put_u32(1); // track_id = 1
    writer.put_u32(1); // default_sample_description_index = 1
    writer.put_u32(3000); // default_sample_duration = 3000
    writer.put_u32(0); // default_sample_size = 0
    writer.put_u32(0); // default_sample_flags = 0
    writer.end_box(trex_pos);

    if audio.is_some() {
        let trex2_pos = writer.start_full_box(b"trex", 0, 0);
        writer.put_u32(2); // track_id = 2
        writer.put_u32(1); // default_sample_description_index = 1
        // Opus: 960 ticks @ 48kHz per 20ms; AAC: 1024 @ track rate. Use a safe default.
        writer.put_u32(match audio.unwrap() {
            AudioCodecConfig::Opus { .. } => 960,
            _ => 1024,
        });
        writer.put_u32(0); // default_sample_size = 0
        writer.put_u32(0); // default_sample_flags = 0
        writer.end_box(trex2_pos);
    }

    writer.end_box(mvex_pos);

    writer.end_box(moov_pos);
    writer.buf
}

fn make_fmp4_init_segment(codec: &VideoCodecConfig) -> Vec<u8> {
    make_fmp4_init_segment_av(codec, None)
}

/// Generate ISO BMFF Initialization Segment (`ftyp` + `moov`) for H.264
pub fn make_h264_init_segment(sps: &[u8], pps: &[u8], width: u32, height: u32) -> Vec<u8> {
    make_fmp4_init_segment(&VideoCodecConfig::H264 {
        sps: sps.to_vec(),
        pps: pps.to_vec(),
        width,
        height,
    })
}

/// Generate an fMP4 init segment carrying both a video track and (optionally)
/// an audio track. Used by the MSE broadcaster so a single `moov` declares
/// `avc1`/`hvc1` + `mp4a`/`Opus` sample entries.
pub fn make_av_init_segment(
    codec: &VideoCodecConfig,
    audio: Option<&AudioCodecConfig>,
) -> Vec<u8> {
    make_fmp4_init_segment_av(codec, audio)
}

/// Generate ISO BMFF Media Segment (`moof` + `mdat`) containing a video frame
pub fn make_h264_media_segment(
    seq: u32,
    base_decode_time: u64,
    duration: u32,
    is_keyframe: bool,
    nalus: &[bytes::Bytes],
) -> Vec<u8> {
    if nalus.is_empty() {
        return Vec::new();
    }

    // Calculate total size of sample in mdat (4 bytes length + NALU bytes)
    let sample_size: usize = nalus.iter().map(|n| 4 + n.len()).sum();

    let mut writer = BoxWriter::with_capacity(128 + sample_size);

    // 1. 'moof' box
    let moof_pos = writer.start_box(b"moof");

    // 'mfhd' box (Movie Fragment Header: sequence_number)
    writer.write_full_box(b"mfhd", 0, 0, &seq.to_be_bytes());

    // 'traf' box
    let traf_pos = writer.start_box(b"traf");

    // 'tfhd' box (Track Fragment Header: track_id=1, default-base-is-moof = 0x020000)
    writer.write_full_box(b"tfhd", 0, 0x020000, &1u32.to_be_bytes());

    // 'tfdt' box (Base Media Decode Time: version 1, 64-bit timestamp)
    writer.write_full_box(b"tfdt", 1, 0, &base_decode_time.to_be_bytes());

    // 'trun' box (Track Fragment Run)
    // Flags: 0x000701
    // 0x000001: data-offset-present
    // 0x000100: sample-duration-present
    // 0x000200: sample-size-present
    // 0x000400: sample-flags-present
    let sample_flags = if is_keyframe {
        0x02000000u32 // sample_depends_on = 2 (independent)
    } else {
        0x01010000u32 // sample_depends_on = 1 (dependent), sample_is_non_sync = 1
    };

    let mut trun = [0u8; 20];
    trun[0..4].copy_from_slice(&1u32.to_be_bytes()); // sample_count = 1
    // trun[4..8] is placeholder for data_offset (0)
    trun[8..12].copy_from_slice(&duration.to_be_bytes()); // sample_duration
    trun[12..16].copy_from_slice(&(sample_size as u32).to_be_bytes()); // sample_size
    trun[16..20].copy_from_slice(&sample_flags.to_be_bytes()); // sample_flags

    // Record exact byte position of trun box to patch data_offset in O(1)
    let trun_box_pos = writer.buf.len();
    writer.write_full_box(b"trun", 0, 0x000701, &trun);
    writer.end_box(traf_pos);
    writer.end_box(moof_pos);

    // Fix data_offset inside trun:
    // trun box layout: [4 size][4 "trun"][1 version][3 flags][4 sample_count][4 data_offset]
    let moof_len = writer.buf.len();
    let data_offset = (moof_len + 8) as i32; // +8 for [mdat_size: 4][b"mdat": 4]
    let offset_pos = trun_box_pos + 16;
    writer.buf[offset_pos..offset_pos + 4].copy_from_slice(&data_offset.to_be_bytes());

    // 2. 'mdat' box
    let mdat_size = (8 + sample_size) as u32;
    writer.buf.extend_from_slice(&mdat_size.to_be_bytes());
    writer.buf.extend_from_slice(b"mdat");
    for nalu in nalus {
        writer.buf.extend_from_slice(&(nalu.len() as u32).to_be_bytes());
        writer.buf.extend_from_slice(nalu);
    }

    writer.buf
}

/// Generate ISO BMFF Media Segment (`moof` + `mdat`) containing audio samples
/// for track_id=2. `samples` are raw codec frames (AAC access units or Opus
/// packets); `duration` is per-sample duration in the audio track's timescale
/// units passed via `sample_duration` (caller supplies; typically constant).
/// Returns empty when `samples` is empty.
pub fn make_audio_media_segment(
    seq: u32,
    base_decode_time: u64,
    sample_duration: u32,
    samples: &[AudioSample],
) -> Vec<u8> {
    if samples.is_empty() {
        return Vec::new();
    }

    let total_size: usize = samples.iter().map(|s| s.data.len()).sum();
    let mut writer = BoxWriter::with_capacity(160 + total_size);

    // 1. 'moof' box
    let moof_pos = writer.start_box(b"moof");

    // 'mfhd' box
    writer.write_full_box(b"mfhd", 0, 0, &seq.to_be_bytes());

    // 'traf' box
    let traf_pos = writer.start_box(b"traf");

    // 'tfhd' box (Track Fragment Header: track_id=2)
    writer.write_full_box(b"tfhd", 0, 0x020000, &2u32.to_be_bytes());

    // 'tfdt' box (Base Media Decode Time)
    writer.write_full_box(b"tfdt", 1, 0, &base_decode_time.to_be_bytes());

    // 'trun' box — one entry per audio sample.
    // Flags 0x000305: data-offset-present(0x1) + first-sample-flags-present(0x4)
    // + sample-duration-present(0x100) + sample-size-present(0x200).
    let sample_count = samples.len() as u32;
    // trun payload: sample_count(4) + data_offset(4) + first_sample_flags(4) +
    // per-sample [duration(4) + size(4)]
    let mut trun_payload = Vec::with_capacity(12 + samples.len() * 8);
    trun_payload.extend_from_slice(&sample_count.to_be_bytes());
    trun_payload.extend_from_slice(&0u32.to_be_bytes()); // data_offset placeholder
    trun_payload.extend_from_slice(&0x02000000u32.to_be_bytes()); // first_sample_flags: depends_on=2
    for s in samples {
        trun_payload.extend_from_slice(&sample_duration.to_be_bytes());
        trun_payload.extend_from_slice(&(s.data.len() as u32).to_be_bytes());
    }

    let trun_box_pos = writer.buf.len();
    writer.write_full_box(b"trun", 0, 0x000305, &trun_payload);
    writer.end_box(traf_pos);
    writer.end_box(moof_pos);

    // Patch data_offset inside trun: moof_len + 8 (mdat header)
    let moof_len = writer.buf.len();
    let data_offset = (moof_len + 8) as i32;
    // trun box layout: [4 size][4 "trun"][1 ver][3 flags][payload...]
    // payload starts at trun_box_pos + 12; data_offset is payload[4..8]
    let offset_pos = trun_box_pos + 12 + 4;
    writer.buf[offset_pos..offset_pos + 4].copy_from_slice(&data_offset.to_be_bytes());

    // 2. 'mdat' box — raw sample bytes concatenated
    let mdat_size = (8 + total_size) as u32;
    writer.buf.extend_from_slice(&mdat_size.to_be_bytes());
    writer.buf.extend_from_slice(b"mdat");
    for s in samples {
        writer.buf.extend_from_slice(&s.data);
    }

    writer.buf
}

/// Remove emulation prevention bytes (0x00, 0x00, 0x03 -> 0x00, 0x00) from NAL units
pub fn unescape_rbsp(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(data.len());
    let mut i = 0;
    while i < data.len() {
        if i + 2 < data.len() && data[i] == 0 && data[i + 1] == 0 && data[i + 2] == 3 {
            out.push(0);
            out.push(0);
            i += 3;
        } else {
            out.push(data[i]);
            i += 1;
        }
    }
    out
}

/// Helper to parse H.265 SPS dimensions and level_idc
pub fn parse_h265_sps(sps: &[u8]) -> (u32, u32, u8) {
    if sps.len() < 3 {
        return (2560, 1440, 150);
    }
    let unescaped = unescape_rbsp(if sps.len() >= 2 { &sps[2..] } else { sps });
    let mut reader = BitReader::new(&unescaped);

    reader.skip_bits(4); // sps_video_parameter_set_id
    let max_sub_layers = reader.read_bits(3).unwrap_or(0);
    reader.skip_bits(1); // sps_temporal_id_nesting_flag

    // profile_tier_level(1, max_sub_layers)
    reader.skip_bits(2 + 1 + 5 + 32 + 48); // profile_space(2), tier_flag(1), profile_idc(5), compat(32), constraints(48)
    let level_idc = reader.read_bits(8).unwrap_or(150) as u8;

    let mut sub_layer_profile_present = Vec::new();
    let mut sub_layer_level_present = Vec::new();
    for _ in 0..max_sub_layers {
        sub_layer_profile_present.push(reader.read_bits(1).unwrap_or(0) != 0);
        sub_layer_level_present.push(reader.read_bits(1).unwrap_or(0) != 0);
    }
    if max_sub_layers > 0 {
        for _ in max_sub_layers..8 {
            reader.skip_bits(2);
        }
    }
    for i in 0..max_sub_layers as usize {
        if sub_layer_profile_present.get(i).copied().unwrap_or(false) {
            reader.skip_bits(2 + 1 + 5 + 32 + 48);
        }
        if sub_layer_level_present.get(i).copied().unwrap_or(false) {
            reader.skip_bits(8);
        }
    }

    let _sps_id = reader.read_ue().unwrap_or(0);
    let chroma_idc = reader.read_ue().unwrap_or(1);
    if chroma_idc == 3 {
        reader.skip_bits(1);
    }

    let mut pic_w = reader.read_ue().unwrap_or(2560);
    let mut pic_h = reader.read_ue().unwrap_or(1440);

    let conf_win = reader.read_bits(1).unwrap_or(0) != 0;
    if conf_win {
        let c_left = reader.read_ue().unwrap_or(0);
        let c_right = reader.read_ue().unwrap_or(0);
        let c_top = reader.read_ue().unwrap_or(0);
        let c_bottom = reader.read_ue().unwrap_or(0);
        let sub_w = if chroma_idc == 1 || chroma_idc == 2 { 2 } else { 1 };
        let sub_h = if chroma_idc == 1 { 2 } else { 1 };
        pic_w = pic_w.saturating_sub((c_left + c_right) * sub_w);
        pic_h = pic_h.saturating_sub((c_top + c_bottom) * sub_h);
    }

    (pic_w.max(320), pic_h.max(240), level_idc)
}

/// Extract raw AAC frame from RFC 3640 AU-header encapsulated RTP payload
pub fn extract_aac_frame(payload: &[u8]) -> &[u8] {
    if payload.len() < 4 {
        return payload;
    }
    let au_headers_len_bits = u16::from_be_bytes([payload[0], payload[1]]) as usize;
    let au_headers_len_bytes = au_headers_len_bits.div_ceil(8);
    if au_headers_len_bytes > 0 && payload.len() >= 2 + au_headers_len_bytes {
        let au_header = u16::from_be_bytes([payload[2], payload[3]]);
        let au_size = (au_header >> 3) as usize;
        let data_offset = 2 + au_headers_len_bytes;
        if payload.len() >= data_offset + au_size && au_size > 0 {
            &payload[data_offset..data_offset + au_size]
        } else {
            &payload[data_offset..]
        }
    } else {
        payload
    }
}

/// Parse or generate MPEG-4 AudioSpecificConfig (ASC) bytes
pub fn parse_aac_config(fmtp: Option<&str>, rate: u32, channels: usize) -> Vec<u8> {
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
        11025 => 0xA,
        8000 => 0xB,
        7350 => 0xC,
        _ => 0x4,
    };
    let ch = (channels as u8).clamp(1, 8);
    let byte0 = (2 << 3) | (rate_idx >> 1);
    let byte1 = ((rate_idx & 1) << 7) | (ch << 3);
    vec![byte0, byte1]
}

/// Helper to parse H.264 SPS width and height
pub fn parse_h264_sps_dimensions(sps: &[u8]) -> (u32, u32) {
    if sps.len() < 4 {
        return (1920, 1080);
    }

    let mut reader = BitReader::new(&sps[1..]); // Skip NAL header
    let profile_idc = reader.read_bits(8).unwrap_or(0);
    reader.skip_bits(8); // constraint flags
    reader.skip_bits(8); // level_idc
    let _sps_id = reader.read_ue().unwrap_or(0);

    if [100, 110, 122, 244, 44, 83, 86, 118, 128].contains(&profile_idc) {
        let chroma_format_idc = reader.read_ue().unwrap_or(1);
        if chroma_format_idc == 3 {
            reader.skip_bits(1); // separate_colour_plane_flag
        }
        let _bit_depth_luma = reader.read_ue().unwrap_or(0);
        let _bit_depth_chroma = reader.read_ue().unwrap_or(0);
        reader.skip_bits(1); // qpprime_y_zero_transform_bypass_flag
        let seq_scaling_matrix_present = reader.read_bits(1).unwrap_or(0);
        if seq_scaling_matrix_present != 0 {
            let count = if chroma_format_idc != 3 { 8 } else { 12 };
            for _ in 0..count {
                if reader.read_bits(1).unwrap_or(0) != 0 {
                    // skip scaling list
                    let mut last = 8i32;
                    let mut next = 8i32;
                    for _ in 0..16 {
                        if next != 0 {
                            let delta = reader.read_se().unwrap_or(0);
                            next = (last + delta + 256) % 256;
                        }
                        last = if next == 0 { last } else { next };
                    }
                }
            }
        }
    }

    let _log2_max_frame_num = reader.read_ue().unwrap_or(0);
    let pic_order_cnt_type = reader.read_ue().unwrap_or(0);
    if pic_order_cnt_type == 0 {
        let _log2_max_pic_order_cnt_lsb = reader.read_ue().unwrap_or(0);
    } else if pic_order_cnt_type == 1 {
        reader.skip_bits(1);
        let _offset_for_non_ref_pic = reader.read_se().unwrap_or(0);
        let _offset_for_top_to_bottom = reader.read_se().unwrap_or(0);
        let num_ref_frames_in_pic_order_cnt_cycle = reader.read_ue().unwrap_or(0);
        for _ in 0..num_ref_frames_in_pic_order_cnt_cycle {
            let _ = reader.read_se();
        }
    }

    let _max_num_ref_frames = reader.read_ue().unwrap_or(0);
    reader.skip_bits(1); // gaps_in_frame_num_value_allowed_flag
    let pic_width_in_mbs_minus1 = reader.read_ue().unwrap_or(119);
    let pic_height_in_map_units_minus1 = reader.read_ue().unwrap_or(67);
    let frame_mbs_only_flag = reader.read_bits(1).unwrap_or(1);
    if frame_mbs_only_flag == 0 {
        reader.skip_bits(1); // mb_adaptive_frame_field_flag
    }
    reader.skip_bits(1); // direct_8x8_inference_flag
    let frame_cropping_flag = reader.read_bits(1).unwrap_or(0);

    let (crop_left, crop_right, crop_top, crop_bottom) = if frame_cropping_flag != 0 {
        (
            reader.read_ue().unwrap_or(0),
            reader.read_ue().unwrap_or(0),
            reader.read_ue().unwrap_or(0),
            reader.read_ue().unwrap_or(0),
        )
    } else {
        (0, 0, 0, 0)
    };

    let width = ((pic_width_in_mbs_minus1 + 1) * 16) - (crop_left + crop_right) * 2;
    let height = ((2 - frame_mbs_only_flag) * (pic_height_in_map_units_minus1 + 1) * 16)
        - (crop_top + crop_bottom) * 2;

    if width > 0 && height > 0 {
        (width, height)
    } else {
        (1920, 1080)
    }
}

/// Simple bit reader for parsing SPS Exp-Golomb codes
struct BitReader<'a> {
    data: &'a [u8],
    byte_idx: usize,
    bit_idx: u8,
}

impl<'a> BitReader<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self {
            data,
            byte_idx: 0,
            bit_idx: 0,
        }
    }

    fn read_bits(&mut self, n: usize) -> Option<u32> {
        let mut val = 0u32;
        for _ in 0..n {
            if self.byte_idx >= self.data.len() {
                return None;
            }
            let bit = (self.data[self.byte_idx] >> (7 - self.bit_idx)) & 1;
            val = (val << 1) | (bit as u32);
            self.bit_idx += 1;
            if self.bit_idx == 8 {
                self.bit_idx = 0;
                self.byte_idx += 1;
            }
        }
        Some(val)
    }

    fn skip_bits(&mut self, n: usize) {
        let total = self.bit_idx as usize + n;
        self.byte_idx += total / 8;
        self.bit_idx = (total % 8) as u8;
    }

    fn read_ue(&mut self) -> Option<u32> {
        let mut zeros = 0;
        while self.read_bits(1)? == 0 {
            zeros += 1;
            if zeros > 31 {
                return None;
            }
        }
        if zeros == 0 {
            return Some(0);
        }
        let rest = self.read_bits(zeros)?;
        Some((1 << zeros) - 1 + rest)
    }

    fn read_se(&mut self) -> Option<i32> {
        let val = self.read_ue()?;
        let sign = if val & 1 == 1 { 1 } else { -1 };
        Some(sign * val.div_ceil(2) as i32)
    }
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    memchr::memmem::find(haystack, needle)
}

/// H.264 RTP Depacketizer: reconstructs complete NALUs from single NAL, STAP-A, and FU-A RTP packets
pub struct H264RtpDepacketizer {
    fu_buffer: bytes::BytesMut,
    current_frame: Vec<bytes::Bytes>,
    last_timestamp: Option<u32>,
    pub sps: Option<Vec<u8>>,
    pub pps: Option<Vec<u8>>,
    pending_frames: std::collections::VecDeque<(bool, u32, Vec<bytes::Bytes>)>,
}

impl H264RtpDepacketizer {
    pub fn new() -> Self {
        Self {
            fu_buffer: bytes::BytesMut::with_capacity(65536),
            current_frame: Vec::new(),
            last_timestamp: None,
            sps: None,
            pps: None,
            pending_frames: std::collections::VecDeque::new(),
        }
    }

    pub fn reset(&mut self) {
        self.fu_buffer.clear();
        self.current_frame.clear();
        self.last_timestamp = None;
        self.pending_frames.clear();
    }

    pub fn pop_frame(&mut self) -> Option<(bool, u32, Vec<bytes::Bytes>)> {
        self.pending_frames.pop_front()
    }

    /// Feed an RTP packet; returns (is_keyframe, timestamp, nalus) when a complete frame is finished
    pub fn feed_packet(&mut self, packet: &crate::core::RtpPacket) -> Option<(bool, u32, Vec<bytes::Bytes>)> {
        let payload = packet.payload();
        if payload.is_empty() {
            return self.pending_frames.pop_front();
        }

        // Check if timestamp changed (new frame boundary)
        if let Some(last_ts) = self.last_timestamp
            && last_ts != packet.timestamp && !self.current_frame.is_empty() {
                let is_keyframe = self.current_frame.iter().any(|n| !n.is_empty() && (n[0] & 0x1F == 5));
                let nalus = std::mem::take(&mut self.current_frame);
                self.pending_frames.push_back((is_keyframe, last_ts, nalus));
            }
        self.last_timestamp = Some(packet.timestamp);

        let nal_type = payload[0] & 0x1F;

        if (1..=23).contains(&nal_type) {
            // Single NAL unit packet
            if nal_type == 7 && self.sps.as_deref() != Some(payload) {
                self.sps = Some(payload.to_vec());
            } else if nal_type == 8 && self.pps.as_deref() != Some(payload) {
                self.pps = Some(payload.to_vec());
            }
            let nalu = packet.raw.slice(packet.payload_offset..packet.payload_offset + packet.payload_len);
            self.current_frame.push(nalu);
        } else if nal_type == 24 {
            // STAP-A packet (aggregates multiple NALUs)
            let mut offset = 1;
            while offset + 2 <= payload.len() {
                let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                if offset + size <= payload.len() {
                    let nalu = packet.raw.slice(packet.payload_offset + offset..packet.payload_offset + offset + size);
                    let inner_type = nalu[0] & 0x1F;
                    if inner_type == 7 && self.sps.as_deref() != Some(&nalu[..]) {
                        self.sps = Some(nalu.to_vec());
                    } else if inner_type == 8 && self.pps.as_deref() != Some(&nalu[..]) {
                        self.pps = Some(nalu.to_vec());
                    }
                    self.current_frame.push(nalu);
                    offset += size;
                } else {
                    break;
                }
            }
        } else if nal_type == 28 {
            // FU-A fragmented NALU
            if payload.len() >= 2 {
                let indicator = payload[0];
                let header = payload[1];
                let s_bit = (header & 0x80) != 0;
                let e_bit = (header & 0x40) != 0;
                let inner_type = header & 0x1F;

                if s_bit {
                    self.fu_buffer.clear();
                    if self.fu_buffer.capacity() < 4096 {
                        self.fu_buffer.reserve(65536);
                    }
                    let reconstructed_header = (indicator & 0xE0) | inner_type;
                    self.fu_buffer.extend_from_slice(&[reconstructed_header]);
                    self.fu_buffer.extend_from_slice(&payload[2..]);
                } else if !self.fu_buffer.is_empty() {
                    self.fu_buffer.extend_from_slice(&payload[2..]);
                }

                if e_bit && !self.fu_buffer.is_empty() {
                    let complete_nalu = self.fu_buffer.split().freeze();
                    if inner_type == 7 && self.sps.as_deref() != Some(&complete_nalu[..]) {
                        self.sps = Some(complete_nalu.to_vec());
                    } else if inner_type == 8 && self.pps.as_deref() != Some(&complete_nalu[..]) {
                        self.pps = Some(complete_nalu.to_vec());
                    }
                    self.current_frame.push(complete_nalu);
                }
            }
        }

        // If RTP marker bit is set, the frame is complete
        if packet.marker && !self.current_frame.is_empty() {
            let is_keyframe = self.current_frame.iter().any(|n| !n.is_empty() && (n[0] & 0x1F == 5));
            let nalus = std::mem::take(&mut self.current_frame);
            self.pending_frames.push_back((is_keyframe, packet.timestamp, nalus));
        }

        self.pending_frames.pop_front()
    }
}

/// Generate ISO BMFF Initialization Segment (`ftyp` + `moov`) for H.265 / HEVC (`hvc1` + `hvcC`)
pub fn make_h265_init_segment(
    vps: &[u8],
    sps: &[u8],
    pps: &[u8],
    width: u32,
    height: u32,
) -> Vec<u8> {
    make_fmp4_init_segment(&VideoCodecConfig::H265 {
        vps: vps.to_vec(),
        sps: sps.to_vec(),
        pps: pps.to_vec(),
        width,
        height,
    })
}

/// H.265 RTP Depacketizer: reconstructs complete NALUs from single NAL, AP (48), and FU (49) RTP packets
pub struct H265RtpDepacketizer {
    fu_buffer: bytes::BytesMut,
    current_frame: Vec<bytes::Bytes>,
    last_timestamp: Option<u32>,
    pub vps: Option<Vec<u8>>,
    pub sps: Option<Vec<u8>>,
    pub pps: Option<Vec<u8>>,
    pending_frames: std::collections::VecDeque<(bool, u32, Vec<bytes::Bytes>)>,
}

impl H265RtpDepacketizer {
    pub fn new() -> Self {
        Self {
            fu_buffer: bytes::BytesMut::with_capacity(65536),
            current_frame: Vec::new(),
            last_timestamp: None,
            vps: None,
            sps: None,
            pps: None,
            pending_frames: std::collections::VecDeque::new(),
        }
    }

    pub fn reset(&mut self) {
        self.fu_buffer.clear();
        self.current_frame.clear();
        self.last_timestamp = None;
        self.pending_frames.clear();
    }

    pub fn pop_frame(&mut self) -> Option<(bool, u32, Vec<bytes::Bytes>)> {
        self.pending_frames.pop_front()
    }

    fn cache_param_set(&mut self, nalu: &[u8]) {
        if nalu.len() >= 2 {
            let nal_type = (nalu[0] >> 1) & 0x3F;
            match nal_type {
                32 if self.vps.as_deref() != Some(nalu) => self.vps = Some(nalu.to_vec()),
                33 if self.sps.as_deref() != Some(nalu) => self.sps = Some(nalu.to_vec()),
                34 if self.pps.as_deref() != Some(nalu) => self.pps = Some(nalu.to_vec()),
                _ => {}
            }
        }
    }

    pub fn feed_packet(&mut self, packet: &crate::core::RtpPacket) -> Option<(bool, u32, Vec<bytes::Bytes>)> {
        let payload = packet.payload();
        if payload.len() < 2 {
            return self.pending_frames.pop_front();
        }

        if let Some(last_ts) = self.last_timestamp
            && last_ts != packet.timestamp && !self.current_frame.is_empty() {
                let is_keyframe = self.current_frame.iter().any(|n| {
                    !n.is_empty() && (19..=21).contains(&((n[0] >> 1) & 0x3F))
                });
                let nalus = std::mem::take(&mut self.current_frame);
                self.pending_frames.push_back((is_keyframe, last_ts, nalus));
            }
        self.last_timestamp = Some(packet.timestamp);

        let nal_type = (payload[0] >> 1) & 0x3F;

        if nal_type < 48 {
            self.cache_param_set(payload);
            let nalu = packet.raw.slice(packet.payload_offset..packet.payload_offset + packet.payload_len);
            self.current_frame.push(nalu);
        } else if nal_type == 48 {
            // Aggregation Packet (AP)
            let mut offset = 2;
            while offset + 2 <= payload.len() {
                let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                offset += 2;
                if size > 0 && offset + size <= payload.len() {
                    let nalu = packet.raw.slice(packet.payload_offset + offset..packet.payload_offset + offset + size);
                    self.cache_param_set(&nalu);
                    self.current_frame.push(nalu);
                    offset += size;
                } else {
                    break;
                }
            }
        } else if nal_type == 49 && payload.len() >= 3 {
            // Fragmentation Unit (FU)
            let h0 = payload[0];
            let h1 = payload[1];
            let fu_header = payload[2];
            let s_bit = (fu_header & 0x80) != 0;
            let e_bit = (fu_header & 0x40) != 0;
            let inner_type = fu_header & 0x3F;

            if s_bit {
                self.fu_buffer.clear();
                if self.fu_buffer.capacity() < 4096 {
                    self.fu_buffer.reserve(65536);
                }
                let reconstructed_h0 = (h0 & 0x81) | (inner_type << 1);
                self.fu_buffer.extend_from_slice(&[reconstructed_h0, h1]);
                self.fu_buffer.extend_from_slice(&payload[3..]);
            } else if !self.fu_buffer.is_empty() {
                self.fu_buffer.extend_from_slice(&payload[3..]);
            }

            if e_bit && !self.fu_buffer.is_empty() {
                let complete_nalu = self.fu_buffer.split().freeze();
                self.cache_param_set(&complete_nalu);
                self.current_frame.push(complete_nalu);
            }
        }

        if packet.marker && !self.current_frame.is_empty() {
            let is_keyframe = self.current_frame.iter().any(|n| {
                !n.is_empty() && (19..=21).contains(&((n[0] >> 1) & 0x3F))
            });
            let nalus = std::mem::take(&mut self.current_frame);
            self.pending_frames.push_back((is_keyframe, packet.timestamp, nalus));
        }

        self.pending_frames.pop_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_living2_h265_sps() {
        // living2 raw SPS with emulation prevention bytes (from camera SDP)
        let sps = vec![
            66, 1, 1, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 160, 1, 64, 32, 5, 161,
            99, 107, 146, 76, 154, 229, 156, 2, 0, 0, 3, 0, 2, 0, 0, 3, 0, 30, 16,
        ];
        let (w, h, level) = parse_h265_sps(&sps);
        assert_eq!((w, h), (2560, 1440));
        assert_eq!(level, 150);

        let vps = vec![64, 1, 12, 1, 255, 255, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 172, 9];
        let pps = vec![68, 1, 224, 118, 176, 38, 64];
        let init = make_h265_init_segment(&vps, &sps, &pps, w, h);
        assert!(init.len() > 100);

        // Verify hvcC box contains unescaped profile_tier_level with general_level_idc = 150
        let hvcc_idx = find_subsequence(&init, b"hvcC").expect("hvcC box must exist");
        let hvcc_data = &init[hvcc_idx + 4..hvcc_idx + 4 + 23];
        assert_eq!(hvcc_data[0], 1); // configurationVersion = 1
        assert_eq!(hvcc_data[12], 150); // general_level_idc = 150
        assert_eq!(hvcc_data[21], 0x0F); // lengthSizeMinusOne=3, numTemporalLayers=1
    }

    #[test]
    fn test_doorbell_sps() {
        let sps = vec![0x67, 0x64, 0x00, 0x33, 0xac, 0x15, 0x14, 0xa0, 0x28, 0x00, 0xf1, 0xa1, 0x00, 0x00, 0x04, 0xf6, 0x00, 0x00, 0x94, 0xd4, 0x04, 0x00];
        let pps = vec![0x68, 0xee, 0x3c, 0xb0];
        let (w, h) = parse_h264_sps_dimensions(&sps);
        println!("Doorbell parsed resolution: {}x{}", w, h);
        assert_eq!((w, h), (2560, 1920));
        let init = make_h264_init_segment(&sps, &pps, w, h);
        println!("Init segment len: {}", init.len());
    }

    #[test]
    fn test_fmp4_init_and_media_segment() {
        let sps = vec![0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, 0x40, 0x78, 0x02, 0x27, 0xE5, 0xC0, 0x5A, 0x80, 0x80, 0x80, 0x82];
        let pps = vec![0x68, 0xEB, 0xE3, 0xCB, 0x22, 0xC0];

        let (w, h) = parse_h264_sps_dimensions(&sps);
        assert!(w > 0 && h > 0);

        let init = make_h264_init_segment(&sps, &pps, w, h);
        assert!(init.len() > 100);
        // Must start with ftyp
        assert_eq!(&init[4..8], b"ftyp");
        // Must contain moov
        assert!(find_subsequence(&init, b"moov").is_some());

        // Test media segment
        let nalus = vec![bytes::Bytes::from_static(&[0x65, 0x88, 0x84, 0x00, 0x10])];
        let seg = make_h264_media_segment(1, 0, 3000, true, &nalus);
        assert!(seg.len() > 50);
        assert_eq!(&seg[4..8], b"moof");
        assert!(find_subsequence(&seg, b"mdat").is_some());

        // Verify trun flags: version 0, flags 0x000701 (0x00, 0x07, 0x01)
        let trun_idx = find_subsequence(&seg, b"trun").expect("trun box must exist");
        assert_eq!(&seg[trun_idx + 4..trun_idx + 8], &[0x00, 0x00, 0x07, 0x01]);
    }

    #[test]
    fn test_av_init_segment_opus_has_two_tracks() {
        let sps = vec![0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, 0x40, 0x78, 0x02, 0x27, 0xE5, 0xC0, 0x5A, 0x80, 0x80, 0x80, 0x82];
        let pps = vec![0x68, 0xEB, 0xE3, 0xCB, 0x22, 0xC0];
        let (w, h) = parse_h264_sps_dimensions(&sps);

        let vcfg = VideoCodecConfig::H264 {
            sps: sps.clone(),
            pps: pps.clone(),
            width: w,
            height: h,
        };
        let acfg = AudioCodecConfig::Opus {
            channels: 2,
            sample_rate: 48000,
        };
        let init = make_av_init_segment(&vcfg, Some(&acfg));

        // Video + audio sample entries both present.
        assert!(find_subsequence(&init, b"avc1").is_some(), "avc1 missing");
        assert!(find_subsequence(&init, b"Opus").is_some(), "Opus sample entry missing");
        assert!(find_subsequence(&init, b"dOps").is_some(), "dOps missing");
        assert!(find_subsequence(&init, b"soun").is_some(), "soun handler missing");
        // Two trex entries (one per track).
        let trex_count = init.windows(4).filter(|w| *w == b"trex").count();
        assert_eq!(trex_count, 2, "expected 2 trex boxes, got {}", trex_count);
    }

    #[test]
    fn test_dops_channel_count_matches_config() {
        let sps = vec![0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, 0x40, 0x78, 0x02, 0x27, 0xE5, 0xC0, 0x5A, 0x80, 0x80, 0x80, 0x82];
        let pps = vec![0x68, 0xEB, 0xE3, 0xCB, 0x22, 0xC0];
        let (w, h) = parse_h264_sps_dimensions(&sps);
        let vcfg = VideoCodecConfig::H264 { sps, pps, width: w, height: h };

        // RFC 7845 dOps: [4 size][4 'dOps'][1 version][1 OutputChannelCount]
        // [2 PreSkip][4 InputSampleRate(LE)][2 OutputGain][1 family]...
        for ch in [1u16, 2u16] {
            let acfg = AudioCodecConfig::Opus { channels: ch, sample_rate: 48000 };
            let init = make_av_init_segment(&vcfg, Some(&acfg));
            let dops = find_subsequence(&init, b"dOps").expect("dOps missing");
            assert_eq!(init[dops + 4], 0, "dOps version must be 0");
            assert_eq!(init[dops + 5], ch as u8, "dOps OutputChannelCount must match config");
            let rate = u32::from_be_bytes([
                init[dops + 8],
                init[dops + 9],
                init[dops + 10],
                init[dops + 11],
            ]);
            assert_eq!(rate, 48000, "dOps InputSampleRate");
            // channel_mapping_family must be 0 for mono/stereo.
            assert_eq!(init[dops + 12 + 2], 0, "channel_mapping_family");
        }
    }

    #[test]
    fn test_av_init_segment_aac_remux() {
        let sps = vec![0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, 0x40, 0x78, 0x02, 0x27, 0xE5, 0xC0, 0x5A, 0x80, 0x80, 0x80, 0x82];
        let pps = vec![0x68, 0xEB, 0xE3, 0xCB, 0x22, 0xC0];
        let (w, h) = parse_h264_sps_dimensions(&sps);

        let vcfg = VideoCodecConfig::H264 { sps, pps, width: w, height: h };
        let acfg = AudioCodecConfig::Aac {
            channels: 1,
            sample_rate: 16000,
            config: vec![0x14, 0x08],
        };
        let init = make_av_init_segment(&vcfg, Some(&acfg));
        assert!(find_subsequence(&init, b"mp4a").is_some(), "mp4a missing");
        assert!(find_subsequence(&init, b"esds").is_some(), "esds missing");
        let trex_count = init.windows(4).filter(|w| *w == b"trex").count();
        assert_eq!(trex_count, 2);
    }

    #[test]
    fn test_audio_media_segment_track2() {
        let samples = vec![
            AudioSample { duration: 960, data: vec![0xFC, 0x01, 0x02] },
            AudioSample { duration: 960, data: vec![0xFC, 0x03, 0x04] },
        ];
        let seg = make_audio_media_segment(7, 0, 960, &samples);
        assert!(seg.len() > 50);
        assert_eq!(&seg[4..8], b"moof");
        assert!(find_subsequence(&seg, b"mdat").is_some());
        // tfhd must reference track_id=2.
        let tfhd_idx = find_subsequence(&seg, b"tfhd").expect("tfhd missing");
        // tfhd box: [4 size][4 'tfhd'][1 ver][3 flags][4 track_id]
        let track_id = u32::from_be_bytes([
            seg[tfhd_idx + 8],
            seg[tfhd_idx + 9],
            seg[tfhd_idx + 10],
            seg[tfhd_idx + 11],
        ]);
        assert_eq!(track_id, 2, "audio fragment must target track_id=2");
        // trun flags 0x000305.
        let trun_idx = find_subsequence(&seg, b"trun").expect("trun missing");
        assert_eq!(&seg[trun_idx + 4..trun_idx + 8], &[0x00, 0x00, 0x03, 0x05]);
        // data_offset patched to point at mdat payload.
        // trun payload starts at name+8; data_offset is payload[4..8].
        let data_offset = i32::from_be_bytes([
            seg[trun_idx + 12],
            seg[trun_idx + 13],
            seg[trun_idx + 14],
            seg[trun_idx + 15],
        ]);
        assert!(data_offset > 0, "data_offset must be patched");
    }

    #[test]
    fn test_standalone_mp4_h264_and_h265() {
        let sps = vec![0x67, 0x64, 0x00, 0x28, 0xAC, 0xD9, 0x40, 0x78, 0x02, 0x27, 0xE5, 0xC0, 0x5A, 0x80, 0x80, 0x80, 0x82];
        let pps = vec![0x68, 0xEB, 0xE3, 0xCB, 0x22, 0xC0];
        let (w, h) = parse_h264_sps_dimensions(&sps);

        let samples = vec![
            VideoSample {
                is_keyframe: true,
                duration: 6000,
                nalus: vec![bytes::Bytes::from_static(&[0x65, 0x88, 0x84, 0x00, 0x10])],
            },
            VideoSample {
                is_keyframe: false,
                duration: 6000,
                nalus: vec![bytes::Bytes::from_static(&[0x41, 0x9a, 0x12, 0x34])],
            },
        ];

        let mp4_h264 = build_standalone_mp4(
            &VideoCodecConfig::H264 {
                sps: sps.clone(),
                pps: pps.clone(),
                width: w,
                height: h,
            },
            &samples,
            None,
        );

        assert!(mp4_h264.len() > 100);
        assert_eq!(&mp4_h264[4..8], b"ftyp");
        assert!(find_subsequence(&mp4_h264, b"moov").is_some());
        assert!(find_subsequence(&mp4_h264, b"avc1").is_some());
        assert!(find_subsequence(&mp4_h264, b"stco").is_some());
        assert!(find_subsequence(&mp4_h264, b"mdat").is_some());

        // Test H.265
        let vps = vec![64, 1, 12, 1, 255, 255, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 172, 9];
        let h265_sps = vec![
            66, 1, 1, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 160, 1, 64, 32, 5, 161,
            99, 107, 146, 76, 154, 229, 156, 2, 0, 0, 3, 0, 2, 0, 0, 3, 0, 30, 16,
        ];
        let h265_pps = vec![68, 1, 224, 118, 176, 38, 64];
        let (h265_w, h265_h, _) = parse_h265_sps(&h265_sps);

        let mp4_h265 = build_standalone_mp4(
            &VideoCodecConfig::H265 {
                vps,
                sps: h265_sps,
                pps: h265_pps,
                width: h265_w,
                height: h265_h,
            },
            &samples,
            None,
        );

        assert!(mp4_h265.len() > 100);
        assert_eq!(&mp4_h265[4..8], b"ftyp");
        assert!(find_subsequence(&mp4_h265, b"moov").is_some());
        assert!(find_subsequence(&mp4_h265, b"hvc1").is_some());
        assert!(find_subsequence(&mp4_h265, b"stco").is_some());
        assert!(find_subsequence(&mp4_h265, b"mdat").is_some());

        // Test Video + AAC Audio Multiplexing
        let aac_config = AudioCodecConfig::Aac {
            channels: 1,
            sample_rate: 16000,
            config: vec![0x14, 0x08],
        };
        let aac_samples = vec![
            AudioSample {
                duration: 1024,
                data: vec![0x21, 0x00, 0x49, 0x90],
            },
            AudioSample {
                duration: 1024,
                data: vec![0x21, 0x00, 0x49, 0x91],
            },
        ];

        let mp4_aac = build_standalone_mp4(
            &VideoCodecConfig::H264 {
                sps: sps.clone(),
                pps: pps.clone(),
                width: w,
                height: h,
            },
            &samples,
            Some((&aac_config, &aac_samples)),
        );

        assert!(mp4_aac.len() > 100);
        assert!(find_subsequence(&mp4_aac, b"vide").is_some());
        assert!(find_subsequence(&mp4_aac, b"soun").is_some());
        assert!(find_subsequence(&mp4_aac, b"mp4a").is_some());
        assert!(find_subsequence(&mp4_aac, b"esds").is_some());

        // Test Video + PCMA Audio Multiplexing
        let pcma_config = AudioCodecConfig::Pcma {
            channels: 1,
            sample_rate: 8000,
        };
        let pcma_samples = vec![
            AudioSample {
                duration: 160,
                data: vec![0xD5; 160],
            },
            AudioSample {
                duration: 160,
                data: vec![0xD5; 160],
            },
        ];

        let mp4_pcma = build_standalone_mp4(
            &VideoCodecConfig::H265 {
                vps: vec![64, 1, 12, 1, 255, 255, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 172, 9],
                sps: vec![
                    66, 1, 1, 1, 96, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 0, 3, 0, 150, 160, 1, 64, 32, 5, 161,
                    99, 107, 146, 76, 154, 229, 156, 2, 0, 0, 3, 0, 2, 0, 0, 3, 0, 30, 16,
                ],
                pps: vec![68, 1, 224, 118, 176, 38, 64],
                width: h265_w,
                height: h265_h,
            },
            &samples,
            Some((&pcma_config, &pcma_samples)),
        );

        assert!(mp4_pcma.len() > 100);
        assert!(find_subsequence(&mp4_pcma, b"vide").is_some());
        assert!(find_subsequence(&mp4_pcma, b"soun").is_some());
        assert!(find_subsequence(&mp4_pcma, b"alaw").is_some());
    }

    #[test]
    fn test_h264_depacketizer_fu_buffer_capacity_retained() {
        let mut depack = H264RtpDepacketizer::new();
        assert_eq!(depack.fu_buffer.capacity(), 65536);

        // Feed FU-A start packet
        // Indicator: NRI=3, Type=28 (0x7C)
        // Header: S=1, E=0, Type=5 (0x85)
        let fu_start = vec![0x7C, 0x85, 0xAA, 0xBB];
        let p1 = crate::core::RtpPacket::create(96, 1, 1000, 1234, false, &fu_start);
        assert!(depack.feed_packet(&p1).is_none());

        // Feed FU-A end packet with marker bit
        // Header: S=0, E=1, Type=5 (0x45)
        let fu_end = vec![0x7C, 0x45, 0xCC, 0xDD];
        let p2 = crate::core::RtpPacket::create(96, 2, 1000, 1234, true, &fu_end);
        let frame = depack.feed_packet(&p2).expect("complete frame");
        assert_eq!(frame.2[0].len(), 5);
        assert!(depack.fu_buffer.capacity() >= 65536 - 5);
    }

    #[test]
    fn test_h264_depacketizer_timestamp_change_and_marker_both_retained() {
        let mut depack = H264RtpDepacketizer::new();

        // Frame 1: Single NAL (type 1), timestamp 1000, marker=false
        let p1 = crate::core::RtpPacket::create(96, 1, 1000, 1234, false, &[0x21, 0x11, 0x22]);
        assert!(depack.feed_packet(&p1).is_none());

        // Frame 2: Single NAL (type 5 keyframe), timestamp 2000, marker=true
        // Arrives on new timestamp AND has marker bit set
        let p2 = crate::core::RtpPacket::create(96, 2, 2000, 1234, true, &[0x65, 0x33, 0x44]);
        let first = depack.feed_packet(&p2);
        assert!(first.is_some());
        let (is_kf_1, ts_1, nalus_1) = first.unwrap();
        assert_eq!(ts_1, 1000);
        assert!(!is_kf_1);
        assert_eq!(nalus_1.len(), 1);

        // Frame 2 must not be dropped!
        let second = depack.pop_frame();
        assert!(second.is_some());
        let (is_kf_2, ts_2, nalus_2) = second.unwrap();
        assert_eq!(ts_2, 2000);
        assert!(is_kf_2);
        assert_eq!(nalus_2.len(), 1);
    }
}
