//! Compact call audio: 16 kHz G.711 mu-law. A third of the data of 24 kHz PCM16.

fn encode_sample(sample: i16) -> u8 {
    let sign = if sample < 0 { 0x80 } else { 0 };
    let value = i32::from(sample).abs().min(32635) + 0x84;
    let exponent = (0..8).rev().find(|e| value & (0x80 << e) != 0).unwrap_or(0);
    !(sign | (exponent << 4) as u8 | ((value >> (exponent + 3)) & 0x0f) as u8)
}

fn decode_byte(byte: u8) -> i16 {
    let b = i32::from(!byte);
    let sample = ((((b & 0x0f) << 3) + 0x84) << ((b >> 4) & 0x07)) - 0x84;
    (if b & 0x80 != 0 { -sample } else { sample }) as i16
}

/// 24 kHz mono samples to 16 kHz mu-law. Three samples become two; one or two left over at the
/// end are dropped.
pub fn encode_mulaw16k(samples: &[i16]) -> Vec<u8> {
    samples.chunks_exact(3).flat_map(|s| [encode_sample(s[0]), encode_sample(((i32::from(s[1]) + i32::from(s[2])) >> 1) as i16)]).collect()
}

/// 16 kHz mu-law to 24 kHz mono samples.
pub fn decode_mulaw16k(mulaw: &[u8]) -> Vec<i16> {
    mulaw
        .chunks_exact(2)
        .flat_map(|pair| {
            let (a, b) = (decode_byte(pair[0]), decode_byte(pair[1]));
            [a, (i32::from(a) + 2 * i32::from(b)).div_euclid(3) as i16, b]
        })
        .collect()
}

pub(crate) fn to_bytes(samples: &[i16]) -> Vec<u8> {
    samples.iter().flat_map(|s| s.to_le_bytes()).collect()
}

pub(crate) fn from_bytes(bytes: &[u8]) -> Vec<i16> {
    bytes.chunks_exact(2).map(|b| i16::from_le_bytes([b[0], b[1]])).collect()
}

/// The sample rate a message names, or `usual` when it can't be right.
pub(crate) fn sample_rate(message: &serde_json::Value, usual: u32) -> u32 {
    let rate = message["sample_rate"].as_u64().and_then(|rate| u32::try_from(rate).ok());
    rate.filter(|rate| (4000..=192_000).contains(rate)).unwrap_or(usual)
}
