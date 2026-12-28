// Copyright 2026 stellarmuppet
// SPDX-License-Identifier: Apache-2.0

//! Minimal PCM16 WAV container encode/parse for utterance artifacts.

use thiserror::Error;

#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WavError {
    #[error("invalid WAV: {0}")]
    Invalid(String),
    #[error("WAV container is not PCM16: {0}")]
    Unsupported(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WavInfo {
    pub sample_rate: u32,
    pub channels: u16,
    pub bits_per_sample: u16,
    pub pcm_bytes: usize,
    pub duration_ms: u64,
}

pub fn encode_wav_pcm16(sample_rate: u32, channels: u16, pcm: &[u8]) -> Result<Vec<u8>, WavError> {
    if sample_rate == 0 || sample_rate > 384_000 {
        return Err(WavError::Invalid(format!(
            "invalid sample rate {sample_rate}"
        )));
    }
    if channels == 0 || channels > 8 {
        return Err(WavError::Invalid(format!("invalid channels {channels}")));
    }
    let block_align = u32::from(channels) * 2;
    if pcm.len() % block_align as usize != 0 {
        return Err(WavError::Invalid(format!(
            "PCM byte length {} is not aligned to {}-byte frames",
            pcm.len(),
            block_align
        )));
    }
    if pcm.len() > u32::MAX as usize - 36 {
        return Err(WavError::Invalid("PCM too large for WAV".to_string()));
    }
    let byte_rate = sample_rate
        .checked_mul(block_align)
        .ok_or_else(|| WavError::Invalid("byte rate overflow".to_string()))?;
    let data_len = pcm.len() as u32;
    let riff_size = 36u32 + data_len;
    let mut out = Vec::with_capacity(44 + pcm.len());
    out.extend_from_slice(b"RIFF");
    out.extend_from_slice(&riff_size.to_le_bytes());
    out.extend_from_slice(b"WAVE");
    out.extend_from_slice(b"fmt ");
    out.extend_from_slice(&16u32.to_le_bytes());
    out.extend_from_slice(&1u16.to_le_bytes()); // PCM
    out.extend_from_slice(&channels.to_le_bytes());
    out.extend_from_slice(&sample_rate.to_le_bytes());
    out.extend_from_slice(&byte_rate.to_le_bytes());
    out.extend_from_slice(&(block_align as u16).to_le_bytes());
    out.extend_from_slice(&16u16.to_le_bytes());
    out.extend_from_slice(b"data");
    out.extend_from_slice(&data_len.to_le_bytes());
    out.extend_from_slice(pcm);
    Ok(out)
}

pub fn parse_wav_pcm16(bytes: &[u8]) -> Result<WavInfo, WavError> {
    if bytes.len() < 12 || &bytes[0..4] != b"RIFF" || &bytes[8..12] != b"WAVE" {
        return Err(WavError::Invalid("missing RIFF/WAVE header".to_string()));
    }
    let mut offset = 12usize;
    let mut fmt: Option<(u16, u16, u32, u16)> = None;
    let mut data_len: Option<usize> = None;
    while offset + 8 <= bytes.len() {
        let id = &bytes[offset..offset + 4];
        let size = u32::from_le_bytes(bytes[offset + 4..offset + 8].try_into().unwrap()) as usize;
        let body_start = offset + 8;
        let body_end = body_start
            .checked_add(size)
            .ok_or_else(|| WavError::Invalid("chunk size overflow".to_string()))?;
        if body_end > bytes.len() {
            return Err(WavError::Invalid("truncated chunk".to_string()));
        }
        if id == b"fmt " {
            if size < 16 {
                return Err(WavError::Invalid("fmt chunk too short".to_string()));
            }
            let format = u16::from_le_bytes(bytes[body_start..body_start + 2].try_into().unwrap());
            let channels = u16::from_le_bytes(bytes[body_start + 2..body_start + 4].try_into().unwrap());
            let sample_rate = u32::from_le_bytes(bytes[body_start + 4..body_start + 8].try_into().unwrap());
            let bits = u16::from_le_bytes(bytes[body_start + 14..body_start + 16].try_into().unwrap());
            fmt = Some((format, channels, sample_rate, bits));
        } else if id == b"data" {
            data_len = Some(size);
        }
        // Chunks are word-aligned (pad byte after odd size).
        offset = body_end + (body_end % 2);
    }
    let (format, channels, sample_rate, bits) =
        fmt.ok_or_else(|| WavError::Invalid("missing fmt chunk".to_string()))?;
    if format != 1 || bits != 16 {
        return Err(WavError::Unsupported(format!(
            "format={format}, bits={bits} (expected PCM format 1 / 16-bit)"
        )));
    }
    if channels == 0 || sample_rate == 0 {
        return Err(WavError::Invalid("zero channels or sample rate".to_string()));
    }
    let pcm_bytes = data_len.ok_or_else(|| WavError::Invalid("missing data chunk".to_string()))?;
    let block_align = channels as usize * 2;
    if pcm_bytes % block_align != 0 {
        return Err(WavError::Invalid("data length not frame-aligned".to_string()));
    }
    let frames = (pcm_bytes / block_align) as u64;
    let duration_ms = frames * 1000 / u64::from(sample_rate);
    Ok(WavInfo {
        sample_rate,
        channels,
        bits_per_sample: bits,
        pcm_bytes,
        duration_ms,
    })
}
