/// CDRS support traffic compression as it is described in [Apache
/// Cassandra protocol](
/// https://github.com/apache/cassandra/blob/trunk/doc/native_protocol_v4.spec#L790)
///
/// Before being used, client and server must agree on a compression algorithm to
/// use, which is done in the STARTUP message. As a consequence, a STARTUP message
/// must never be compressed.  However, once the STARTUP envelope has been received
/// by the server, messages can be compressed (including the response to the STARTUP
/// request).
use crate::frame::MAX_ENVELOPE_BODY_SIZE;
use derive_more::Display;
use snap::raw::{Decoder, Encoder};
use std::convert::{From, TryInto};
use std::error::Error;
use std::fmt;
use std::io;
use std::result;

type Result<T> = result::Result<T, CompressionError>;

pub const LZ4: &str = "lz4";
pub const SNAPPY: &str = "snappy";

/// Most bytes a single compressed byte can decode to in the LZ4 block format.
const LZ4_MAX_EXPANSION: usize = 255;

/// An error reported by the Snappy codec. Its `Debug` and `Display` output and its `source` are
/// those of the underlying codec error.
#[derive(Clone)]
pub struct SnappyError(snap::Error);

impl fmt::Debug for SnappyError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Debug::fmt(&self.0, f)
    }
}

impl fmt::Display for SnappyError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for SnappyError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.0.source()
    }
}

/// An error which may occur during encoding or decoding frame body.
#[derive(Debug)]
#[non_exhaustive]
pub enum CompressionError {
    /// Snappy error.
    Snappy(SnappyError),
    /// Lz4 error.
    Lz4(io::Error),
    /// The decompressed size declared by a compressed payload exceeds the largest accepted size.
    DecompressedSizeExceedsLimit {
        /// Declared decompressed size in bytes.
        size: usize,
        /// Largest accepted decompressed size in bytes.
        limit: usize,
    },
    /// Decompressing a payload produced a different number of bytes than it declared.
    DecompressedLengthMismatch {
        /// Declared decompressed length in bytes.
        expected: usize,
        /// Number of bytes actually produced.
        actual: usize,
    },
}

impl fmt::Display for CompressionError {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match *self {
            CompressionError::Snappy(ref err) => write!(f, "Snappy Error: {err:?}"),
            CompressionError::Lz4(ref err) => write!(f, "Lz4 Error: {err:?}"),
            CompressionError::DecompressedSizeExceedsLimit { size, limit } => {
                write!(f, "Decompressed size {size} exceeds limit {limit}")
            }
            CompressionError::DecompressedLengthMismatch { expected, actual } => {
                write!(f, "Decompressed {actual} bytes, expected {expected}")
            }
        }
    }
}

impl Error for CompressionError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match *self {
            CompressionError::Snappy(ref err) => Some(err),
            CompressionError::Lz4(ref err) => Some(err),
            CompressionError::DecompressedSizeExceedsLimit { .. }
            | CompressionError::DecompressedLengthMismatch { .. } => None,
        }
    }
}

impl Clone for CompressionError {
    fn clone(&self) -> Self {
        match self {
            CompressionError::Snappy(error) => CompressionError::Snappy(error.clone()),
            CompressionError::Lz4(error) => CompressionError::Lz4(io::Error::new(
                error.kind(),
                error
                    .get_ref()
                    .map(|error| error.to_string())
                    .unwrap_or_default(),
            )),
            CompressionError::DecompressedSizeExceedsLimit { size, limit } => {
                CompressionError::DecompressedSizeExceedsLimit {
                    size: *size,
                    limit: *limit,
                }
            }
            CompressionError::DecompressedLengthMismatch { expected, actual } => {
                CompressionError::DecompressedLengthMismatch {
                    expected: *expected,
                    actual: *actual,
                }
            }
        }
    }
}

/// Enum which represents a type of compression. Only non-startup frame's body can be compressed.
#[derive(Debug, PartialEq, Clone, Copy, Eq, Ord, PartialOrd, Hash, Display)]
pub enum Compression {
    /// [lz4](https://code.google.com/p/lz4/) compression
    Lz4,
    /// [snappy](https://code.google.com/p/snappy/) compression
    Snappy,
    /// No compression
    None,
}

impl Compression {
    /// It encodes `bytes` basing on type of `Compression`..
    ///
    /// # Examples
    ///
    /// ```
    ///    use cassandra_protocol::compression::Compression;
    ///
    ///   let snappy_compression = Compression::Snappy;
    ///   let bytes = String::from("Hello World").into_bytes().to_vec();
    ///   let encoded = snappy_compression.encode(&bytes).unwrap();
    ///   assert_eq!(snappy_compression.decode(encoded).unwrap(), bytes);
    ///
    /// ```
    pub fn encode(&self, bytes: &[u8]) -> Result<Vec<u8>> {
        match *self {
            Compression::Lz4 => Compression::encode_lz4(bytes),
            Compression::Snappy => Compression::encode_snappy(bytes),
            Compression::None => Ok(bytes.into()),
        }
    }

    /// Checks if current compression actually compresses data.
    #[inline]
    pub fn is_compressed(self) -> bool {
        self != Compression::None
    }

    /// It decodes `bytes` basing on type of compression.
    pub fn decode(&self, bytes: Vec<u8>) -> Result<Vec<u8>> {
        match *self {
            Compression::Lz4 => Compression::decode_lz4(bytes),
            Compression::Snappy => Compression::decode_snappy(bytes),
            Compression::None => Ok(bytes),
        }
    }

    /// It transforms compression method into a `&str`.
    pub fn as_str(&self) -> Option<&'static str> {
        match *self {
            Compression::Lz4 => Some(LZ4),
            Compression::Snappy => Some(SNAPPY),
            Compression::None => None,
        }
    }

    fn encode_snappy(bytes: &[u8]) -> Result<Vec<u8>> {
        let mut encoder = Encoder::new();
        encoder
            .compress_vec(bytes)
            .map_err(|error| CompressionError::Snappy(SnappyError(error)))
    }

    fn decode_snappy(bytes: Vec<u8>) -> Result<Vec<u8>> {
        let uncompressed_size = snap::raw::decompress_len(&bytes)
            .map_err(|error| CompressionError::Snappy(SnappyError(error)))?;
        if uncompressed_size > MAX_ENVELOPE_BODY_SIZE {
            return Err(CompressionError::DecompressedSizeExceedsLimit {
                size: uncompressed_size,
                limit: MAX_ENVELOPE_BODY_SIZE,
            });
        }

        let mut decoder = Decoder::new();
        decoder
            .decompress_vec(bytes.as_slice())
            .map_err(|error| CompressionError::Snappy(SnappyError(error)))
    }

    fn encode_lz4(bytes: &[u8]) -> Result<Vec<u8>> {
        let len = 4 + lz4_flex::block::get_maximum_output_size(bytes.len());
        assert!(len <= i32::MAX as usize);

        let mut result = vec![0; len];

        let len = bytes.len() as i32;
        result[..4].copy_from_slice(&len.to_be_bytes());

        let compressed_len = lz4_flex::block::compress_into(bytes, &mut result[4..])
            .map_err(|error| CompressionError::Lz4(io::Error::other(error)))?;

        result.truncate(4 + compressed_len);
        Ok(result)
    }

    fn decode_lz4(bytes: Vec<u8>) -> Result<Vec<u8>> {
        // lz4 wire format prepends a 4-byte big-endian uncompressed length so
        // the decoder knows how much memory to allocate. Validate length before
        // slicing to avoid panics on truncated input.
        if bytes.len() < 4 {
            return Err(CompressionError::Lz4(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "lz4 payload missing 4-byte uncompressed length header",
            )));
        }

        let uncompressed_size = i32::from_be_bytes(
            bytes[..4]
                .try_into()
                .map_err(|error| CompressionError::Lz4(io::Error::other(error)))?,
        );

        // a negative size is impossible for a real payload; without this check
        // the `as usize` cast would silently turn it into ~2 GB+ and ask
        // lz4_flex to allocate a buffer that size before any decoding begins.
        if uncompressed_size < 0 {
            return Err(CompressionError::Lz4(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("negative uncompressed size {uncompressed_size}"),
            )));
        }

        let uncompressed_size = uncompressed_size as usize;
        if uncompressed_size > MAX_ENVELOPE_BODY_SIZE {
            return Err(CompressionError::DecompressedSizeExceedsLimit {
                size: uncompressed_size,
                limit: MAX_ENVELOPE_BODY_SIZE,
            });
        }

        // LZ4 block sequences copy literals 1:1 and spend at least 3 bytes (token and offset) on
        // each match, whose length is at most 18 plus 255 for every extra length byte, so no
        // compressed byte can decode to more than 255 bytes. Checking this before decoding keeps
        // a tiny payload from forcing an allocation of the full declared size.
        let compressed = &bytes[4..];
        if uncompressed_size > compressed.len().saturating_mul(LZ4_MAX_EXPANSION) {
            return Err(CompressionError::Lz4(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "uncompressed size {uncompressed_size} is more than lz4 can expand {} \
                     compressed bytes into",
                    compressed.len()
                ),
            )));
        }

        let decompressed = lz4_flex::block::decompress(compressed, uncompressed_size)
            .map_err(|error| CompressionError::Lz4(io::Error::other(error)))?;

        if decompressed.len() != uncompressed_size {
            return Err(CompressionError::DecompressedLengthMismatch {
                expected: uncompressed_size,
                actual: decompressed.len(),
            });
        }

        Ok(decompressed)
    }
}

impl From<String> for Compression {
    /// It converts `String` into `Compression`. If string is neither `lz4` nor `snappy` then
    /// `Compression::None` will be returned
    fn from(compression_string: String) -> Compression {
        Compression::from(compression_string.as_str())
    }
}

impl Compression {
    /// It converts `Compression` into `String`. If compression is `None` then empty string will be
    /// returned
    pub fn to_protocol_string(self) -> String {
        match self {
            Compression::Lz4 => "LZ4".to_string(),
            Compression::Snappy => "SNAPPY".to_string(),
            Compression::None => "NONE".to_string(),
        }
    }

    pub fn from_protocol_string(protocol_string: &str) -> std::result::Result<Self, String> {
        match protocol_string {
            "lz4" | "LZ4" => Ok(Compression::Lz4),
            "snappy" | "SNAPPY" => Ok(Compression::Snappy),
            "none" | "NONE" => Ok(Compression::None),
            _ => Err("Unknown compression".to_string()),
        }
    }
}

impl<'a> From<&'a str> for Compression {
    /// It converts `str` into `Compression`. If string is neither `lz4` nor `snappy` then
    /// `Compression::None` will be returned
    fn from(compression_str: &'a str) -> Compression {
        match compression_str {
            LZ4 => Compression::Lz4,
            SNAPPY => Compression::Snappy,
            _ => Compression::None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_compression_to_protocol_string() {
        let lz4 = Compression::Lz4;
        assert_eq!("LZ4", lz4.to_protocol_string());

        let snappy = Compression::Snappy;
        assert_eq!("SNAPPY", snappy.to_protocol_string());

        let none = Compression::None;
        assert_eq!("NONE", none.to_protocol_string());
    }

    #[test]
    fn test_compression_from_protocol_str() {
        let lz4 = "lz4";
        assert_eq!(
            Compression::from_protocol_string(lz4).unwrap(),
            Compression::Lz4
        );

        let lz4 = "LZ4";
        assert_eq!(
            Compression::from_protocol_string(lz4).unwrap(),
            Compression::Lz4
        );

        let snappy = "snappy";
        assert_eq!(
            Compression::from_protocol_string(snappy).unwrap(),
            Compression::Snappy
        );

        let snappy = "SNAPPY";
        assert_eq!(
            Compression::from_protocol_string(snappy).unwrap(),
            Compression::Snappy
        );

        let none = "none";
        assert_eq!(
            Compression::from_protocol_string(none).unwrap(),
            Compression::None
        );

        let none = "NONE";
        assert_eq!(
            Compression::from_protocol_string(none).unwrap(),
            Compression::None
        );
    }

    #[test]
    fn test_compression_from_string() {
        let lz4 = "lz4".to_string();
        assert_eq!(Compression::from(lz4), Compression::Lz4);
        let snappy = "snappy".to_string();
        assert_eq!(Compression::from(snappy), Compression::Snappy);
        let none = "x".to_string();
        assert_eq!(Compression::from(none), Compression::None);
    }

    #[test]
    fn test_compression_encode_snappy() {
        let snappy_compression = Compression::Snappy;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        snappy_compression
            .encode(&bytes)
            .expect("Should work without exceptions");
    }

    #[test]
    fn test_compression_decode_snappy() {
        let snappy_compression = Compression::Snappy;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        let encoded = snappy_compression.encode(&bytes).unwrap();
        assert_eq!(snappy_compression.decode(encoded).unwrap(), bytes);
    }

    #[test]
    fn test_compression_encode_lz4() {
        let snappy_compression = Compression::Lz4;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        snappy_compression
            .encode(&bytes)
            .expect("Should work without exceptions");
    }

    #[test]
    fn test_compression_decode_lz4() {
        let lz4_compression = Compression::Lz4;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        let encoded = lz4_compression.encode(&bytes).unwrap();
        assert_eq!(lz4_compression.decode(encoded).unwrap(), bytes);
    }

    #[test]
    fn test_compression_encode_none() {
        let none_compression = Compression::None;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        none_compression
            .encode(&bytes)
            .expect("Should work without exceptions");
    }

    #[test]
    fn test_compression_decode_none() {
        let none_compression = Compression::None;
        let bytes = String::from("Hello World").into_bytes().to_vec();
        let encoded = none_compression.encode(&bytes).unwrap();
        assert_eq!(none_compression.decode(encoded).unwrap(), bytes);
    }

    #[test]
    fn test_compression_decode_lz4_with_invalid_input() {
        let lz4_compression = Compression::Lz4;
        let decode = lz4_compression.decode(vec![0, 0, 0, 0x7f]);
        assert!(decode.is_err());
    }

    #[test]
    fn test_compression_decode_lz4_short_input_is_error_not_panic() {
        // the lz4 wire format prepends a 4-byte big-endian uncompressed size;
        // a payload shorter than that header must surface as an error rather
        // than panicking on `bytes[..4]` slicing.
        let lz4_compression = Compression::Lz4;
        assert!(lz4_compression.decode(vec![]).is_err());
        assert!(lz4_compression.decode(vec![1, 2, 3]).is_err());
    }

    #[test]
    fn test_compression_decode_lz4_negative_size_is_error_not_oom() {
        // a negative i32 uncompressed length cast through `as usize` becomes
        // a huge value (~2 GB+) and would otherwise hand lz4_flex an absurd
        // allocation request - guard against that.
        let lz4_compression = Compression::Lz4;
        // -1 in big-endian i32 followed by a dummy compressed byte
        let bytes = vec![0xff, 0xff, 0xff, 0xff, 0];
        assert!(lz4_compression.decode(bytes).is_err());
    }

    #[test]
    fn test_compression_decode_lz4_rejects_size_above_limit() {
        let mut bytes = (MAX_ENVELOPE_BODY_SIZE as i32 + 1).to_be_bytes().to_vec();
        bytes.extend_from_slice(&[0x10, b'a']); // a single literal "a"

        let result = Compression::Lz4.decode(bytes);
        assert!(
            matches!(
                result,
                Err(CompressionError::DecompressedSizeExceedsLimit { size, limit })
                    if size == MAX_ENVELOPE_BODY_SIZE + 1 && limit == MAX_ENVELOPE_BODY_SIZE
            ),
            "{:?}",
            result
        );
    }

    #[test]
    fn test_compression_decode_lz4_rejects_size_beyond_possible_expansion() {
        let mut bytes = (MAX_ENVELOPE_BODY_SIZE as i32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&[0x10, b'a']); // a single literal "a"

        let result = Compression::Lz4.decode(bytes);
        assert!(
            matches!(
                result,
                Err(CompressionError::Lz4(ref error))
                    if error.kind() == io::ErrorKind::InvalidData
                        && error.to_string().contains("more than lz4 can expand")
            ),
            "{:?}",
            result
        );
    }

    #[test]
    fn test_compression_decode_lz4_accepts_near_maximum_expansion() {
        // one literal "a", then a match at offset 1 whose length is 4 + 15 + 255 per 0xFF byte
        // + 254, then a final empty literal run
        let extra_length_bytes = 2000;
        let mut block = vec![0x1F, b'a', 0x01, 0x00];
        block.resize(block.len() + extra_length_bytes, 0xFF);
        block.extend_from_slice(&[0xFE, 0x00]);

        let uncompressed_size = 1 + 4 + 15 + 255 * extra_length_bytes + 254;
        assert!(uncompressed_size > 254 * block.len());

        let mut bytes = (uncompressed_size as i32).to_be_bytes().to_vec();
        bytes.extend_from_slice(&block);

        assert_eq!(
            Compression::Lz4.decode(bytes).unwrap(),
            vec![b'a'; uncompressed_size]
        );
    }

    #[test]
    fn test_compression_decode_lz4_rejects_size_mismatch() {
        let mut bytes = 5i32.to_be_bytes().to_vec();
        bytes.extend_from_slice(&[0x10, b'a']); // a single literal "a"

        let result = Compression::Lz4.decode(bytes);
        assert!(
            matches!(
                result,
                Err(CompressionError::DecompressedLengthMismatch {
                    expected: 5,
                    actual: 1
                })
            ),
            "{:?}",
            result
        );
    }

    #[test]
    fn test_compression_decode_snappy_rejects_size_above_limit() {
        // varint-encoded decompressed length followed by a single literal "a"
        let mut bytes = vec![];
        let mut len = MAX_ENVELOPE_BODY_SIZE as u64 + 1;
        while len >= 0x80 {
            bytes.push(len as u8 | 0x80);
            len >>= 7;
        }
        bytes.push(len as u8);
        bytes.extend_from_slice(&[0, b'a']);

        assert_eq!(
            snap::raw::decompress_len(&bytes).unwrap(),
            MAX_ENVELOPE_BODY_SIZE + 1
        );

        let result = Compression::Snappy.decode(bytes);
        assert!(
            matches!(
                result,
                Err(CompressionError::DecompressedSizeExceedsLimit { size, limit })
                    if size == MAX_ENVELOPE_BODY_SIZE + 1 && limit == MAX_ENVELOPE_BODY_SIZE
            ),
            "{:?}",
            result
        );
    }

    #[test]
    fn test_compression_error_display_includes_sizes() {
        assert_eq!(
            CompressionError::DecompressedSizeExceedsLimit {
                size: 300,
                limit: 200
            }
            .to_string(),
            "Decompressed size 300 exceeds limit 200"
        );
        assert_eq!(
            CompressionError::DecompressedLengthMismatch {
                expected: 5,
                actual: 1
            }
            .to_string(),
            "Decompressed 1 bytes, expected 5"
        );
    }

    #[test]
    fn test_compression_encode_snappy_with_non_utf8() {
        let snappy_compression = Compression::Snappy;
        let v = vec![0xff, 0xff];
        let encoded = snappy_compression
            .encode(&v)
            .expect("Should work without exceptions");
        assert_eq!(snappy_compression.decode(encoded).unwrap(), v);
    }

    #[test]
    fn test_compression_decode_snappy_reports_codec_error() {
        let error = Compression::Snappy.decode(vec![]).unwrap_err();
        assert!(matches!(error, CompressionError::Snappy(_)), "{:?}", error);
        assert_eq!(error.to_string(), "Snappy Error: Empty");
        assert_eq!(error.clone().to_string(), error.to_string());

        let source = error.source().expect("codec error");
        assert_eq!(source.to_string(), "snappy: corrupt input (empty)");
        assert!(source.source().is_none());
    }
}
