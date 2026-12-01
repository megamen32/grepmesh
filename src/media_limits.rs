use crate::config::{ComputeConfig, OcrConfig, SttConfig};
use std::io::Read;

#[derive(Clone, Copy, Debug)]
pub(crate) struct Limits {
    pub(crate) input: ByteLimit,
    pub(crate) response: ByteLimit,
    pub(crate) payload: ByteLimit,
    pub(crate) media: ByteLimit,
}

impl Limits {
    pub(crate) fn new(ocr: &OcrConfig, compute: &ComputeConfig, stt: &SttConfig) -> Self {
        Self {
            input: ByteLimit::new("ocr.max_input_bytes", ocr.max_input_bytes),
            response: ByteLimit::new("ocr.max_response_bytes", ocr.max_response_bytes),
            payload: ByteLimit::new(
                "compute.max_payload_bytes",
                compute.max_payload_bytes as u64,
            ),
            media: ByteLimit::new("stt.max_media_bytes", stt.max_media_bytes),
        }
    }

    pub(crate) fn ocr_input(self, max_image_bytes: u64) -> ByteLimit {
        if max_image_bytes != 0 && max_image_bytes < self.input.bytes {
            ByteLimit::new("ocr.max_image_bytes", max_image_bytes)
        } else {
            self.input
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct ByteLimit {
    pub(crate) key: &'static str,
    pub(crate) bytes: u64,
}

impl ByteLimit {
    pub(crate) const fn new(key: &'static str, bytes: u64) -> Self {
        Self { key, bytes }
    }

    pub(crate) fn check(self, actual: u64) -> Result<(), LimitExceeded> {
        if actual > self.bytes {
            return Err(LimitExceeded {
                limit: self,
                actual,
            });
        }
        Ok(())
    }

    pub(crate) fn read(self, reader: impl Read) -> anyhow::Result<Vec<u8>> {
        let mut bytes = Vec::new();
        reader
            .take(self.bytes.saturating_add(1))
            .read_to_end(&mut bytes)?;
        self.check(bytes.len() as u64)?;
        Ok(bytes)
    }

    pub(crate) fn base64_bytes(self) -> u64 {
        self.bytes.div_ceil(3).saturating_mul(4)
    }
}

#[derive(Debug)]
pub(crate) struct LimitExceeded {
    pub(crate) limit: ByteLimit,
    pub(crate) actual: u64,
}

impl std::fmt::Display for LimitExceeded {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} byte limit exceeded ({} bytes > {} bytes)",
            self.limit.key, self.actual, self.limit.bytes
        )
    }
}

impl std::error::Error for LimitExceeded {}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn media_limits_use_serde_defaults() {
        let ocr = serde_json::from_value(json!({})).unwrap();
        let compute = serde_json::from_value(json!({})).unwrap();
        let stt = serde_json::from_value(json!({})).unwrap();
        let limits = Limits::new(&ocr, &compute, &stt);
        assert_eq!(limits.input.bytes, 512 * 1024 * 1024);
        assert_eq!(limits.response.bytes, 64 * 1024 * 1024);
        assert_eq!(limits.payload.bytes, 512 * 1024 * 1024);
        assert_eq!(limits.media.bytes, 8 * 1024 * 1024 * 1024);
        assert_eq!(limits.ocr_input(0).bytes, limits.input.bytes);
        assert_eq!(limits.ocr_input(1024).key, "ocr.max_image_bytes");
    }

    #[test]
    fn media_limits_preserve_overrides_and_report_the_key_and_size() {
        let ocr =
            serde_json::from_value(json!({"max_input_bytes": 900000000, "max_response_bytes": 2}))
                .unwrap();
        let compute = serde_json::from_value(json!({"max_payload_bytes": 700000000})).unwrap();
        let stt = serde_json::from_value(json!({"max_media_bytes": 11})).unwrap();
        let limits = Limits::new(&ocr, &compute, &stt);
        assert_eq!(limits.ocr_input(0).bytes, 900000000);
        assert_eq!(limits.payload.bytes, 700000000);
        assert_eq!(limits.media.bytes, 11);
        assert_eq!(limits.response.read(&b"ab"[..]).unwrap(), b"ab");
        assert_eq!(
            limits.response.read(&b"abc"[..]).unwrap_err().to_string(),
            "ocr.max_response_bytes byte limit exceeded (3 bytes > 2 bytes)"
        );
    }
}
