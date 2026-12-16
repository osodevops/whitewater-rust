//! Value codecs: bind a serialization contract once and every Feed
//! read/write and StateStore get/put runs through it — callers never
//! hand-encode bytes on the typed path.
//!
//! Built-ins cover the common shapes; `Codec::custom` carries protobuf,
//! Avro, MessagePack, framing, or any schema-aware format without an SDK
//! change. The wire stays codec-neutral: a codec name is descriptive
//! only and never crosses the wire.

use std::sync::Arc;

use serde::{de::DeserializeOwned, Serialize};
use uuid::Uuid;

use crate::error::SdkError;

mod private {
    pub trait Sealed {}
    impl Sealed for String {}
    impl Sealed for Vec<u8> {}
    impl Sealed for i64 {}
    impl Sealed for i32 {}
    impl Sealed for u64 {}
    impl Sealed for u32 {}
    impl Sealed for bool {}
    impl Sealed for uuid::Uuid {}
}

/// Sealed marker trait for simple scalar types permitted as StateStore
/// primary keys. Structs/classes cannot implement `SimpleKey`; use
/// `Feed<K, V>` when you want structured object keys.
pub trait SimpleKey: private::Sealed {}
impl SimpleKey for String {}
impl SimpleKey for Vec<u8> {}
impl SimpleKey for i64 {}
impl SimpleKey for i32 {}
impl SimpleKey for u64 {}
impl SimpleKey for u32 {}
impl SimpleKey for bool {}
impl SimpleKey for Uuid {}

type EncodeFn<T> = Arc<dyn Fn(&T) -> Result<Vec<u8>, SdkError> + Send + Sync>;
type DecodeFn<T> = Arc<dyn Fn(&[u8]) -> Result<T, SdkError> + Send + Sync>;

/// One bidirectional value codec. `encode` produces the record/row
/// bytes; `decode` reverses them. Custom codecs map failures to
/// `SdkError::Codec` so callers get a typed, non-retryable signal —
/// a value that cannot serialize is never ambiguous server-side.
pub struct Codec<T> {
    name: String,
    simple_key: bool,
    encode: EncodeFn<T>,
    decode: DecodeFn<T>,
}

impl<T> Clone for Codec<T> {
    fn clone(&self) -> Self {
        Self {
            name: self.name.clone(),
            simple_key: self.simple_key,
            encode: self.encode.clone(),
            decode: self.decode.clone(),
        }
    }
}

impl<T> Codec<T> {
    /// Wrap arbitrary encode/decode closures — the escape hatch for
    /// protobuf, Avro, MessagePack, or schema-registry-bound formats.
    pub fn custom<E, D>(name: impl Into<String>, encode: E, decode: D) -> Self
    where
        E: Fn(&T) -> Result<Vec<u8>, SdkError> + Send + Sync + 'static,
        D: Fn(&[u8]) -> Result<T, SdkError> + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            simple_key: false,
            encode: Arc::new(encode),
            decode: Arc::new(decode),
        }
    }

    fn built_in_simple_key<E, D>(name: impl Into<String>, encode: E, decode: D) -> Self
    where
        E: Fn(&T) -> Result<Vec<u8>, SdkError> + Send + Sync + 'static,
        D: Fn(&[u8]) -> Result<T, SdkError> + Send + Sync + 'static,
    {
        Self {
            name: name.into(),
            simple_key: true,
            encode: Arc::new(encode),
            decode: Arc::new(decode),
        }
    }

    /// Whether this codec is a canonical simple-key codec allowed for StateStore primary keys.
    pub fn is_simple_key(&self) -> bool {
        self.simple_key
    }

    pub(crate) fn require_simple_key(&self) -> Result<(), SdkError> {
        if self.simple_key {
            Ok(())
        } else {
            Err(SdkError::Codec(format!(
                "StateStore primary keys require a simple-key Codec (utf8, bytes, i64, i32, u64, u32, bool, or uuid), not '{}'; class/object codecs are supported on Feed keys, not StateStore keys",
                self.name
            )))
        }
    }

    /// Descriptive identity only — never negotiated on the wire.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn encode(&self, value: &T) -> Result<Vec<u8>, SdkError> {
        (self.encode)(value)
    }

    pub fn decode(&self, bytes: &[u8]) -> Result<T, SdkError> {
        (self.decode)(bytes)
    }
}

impl Codec<String> {
    /// UTF-8 text — the default key codec across the SDK family.
    pub fn utf8() -> Self {
        Self::built_in_simple_key(
            "utf8",
            |value| Ok(value.as_bytes().to_vec()),
            |bytes| {
                String::from_utf8(bytes.to_vec())
                    .map_err(|error| SdkError::Codec(format!("invalid utf-8 key: {error}")))
            },
        )
    }
}

impl Codec<Vec<u8>> {
    /// Raw bytes pass through unchanged — the default payload codec.
    pub fn bytes() -> Self {
        Self::built_in_simple_key(
            "bytes",
            |value| Ok(value.clone()),
            |bytes| Ok(bytes.to_vec()),
        )
    }
}

impl<T> Codec<T>
where
    T: Serialize + DeserializeOwned,
{
    /// `serde_json` object codec — the standard payload shape for
    /// structured records; wire bytes are the document's JSON text.
    pub fn json() -> Self {
        Self::custom(
            "json",
            |value| {
                serde_json::to_vec(value)
                    .map_err(|error| SdkError::Codec(format!("json encode: {error}")))
            },
            |bytes| {
                serde_json::from_slice(bytes)
                    .map_err(|error| SdkError::Codec(format!("json decode: {error}")))
            },
        )
    }
}

impl Codec<i64> {
    pub fn i64() -> Self {
        Self::built_in_simple_key(
            "i64",
            |v| Ok(v.to_be_bytes().to_vec()),
            |b| {
                let arr: [u8; 8] = b.try_into().map_err(|_| {
                    SdkError::Codec(format!("i64 key must be 8 bytes, got {}", b.len()))
                })?;
                Ok(i64::from_be_bytes(arr))
            },
        )
    }
}
impl Codec<i32> {
    pub fn i32() -> Self {
        Self::built_in_simple_key(
            "i32",
            |v| Ok(v.to_be_bytes().to_vec()),
            |b| {
                let arr: [u8; 4] = b.try_into().map_err(|_| {
                    SdkError::Codec(format!("i32 key must be 4 bytes, got {}", b.len()))
                })?;
                Ok(i32::from_be_bytes(arr))
            },
        )
    }
}
impl Codec<u64> {
    pub fn u64() -> Self {
        Self::built_in_simple_key(
            "u64",
            |v| Ok(v.to_be_bytes().to_vec()),
            |b| {
                let arr: [u8; 8] = b.try_into().map_err(|_| {
                    SdkError::Codec(format!("u64 key must be 8 bytes, got {}", b.len()))
                })?;
                Ok(u64::from_be_bytes(arr))
            },
        )
    }
}
impl Codec<u32> {
    pub fn u32() -> Self {
        Self::built_in_simple_key(
            "u32",
            |v| Ok(v.to_be_bytes().to_vec()),
            |b| {
                let arr: [u8; 4] = b.try_into().map_err(|_| {
                    SdkError::Codec(format!("u32 key must be 4 bytes, got {}", b.len()))
                })?;
                Ok(u32::from_be_bytes(arr))
            },
        )
    }
}
impl Codec<bool> {
    pub fn bool() -> Self {
        Self::built_in_simple_key(
            "bool",
            |v| Ok(vec![u8::from(*v)]),
            |b| match b {
                [0] => Ok(false),
                [1] => Ok(true),
                _ => Err(SdkError::Codec("bool key must be 1 byte (0/1)".into())),
            },
        )
    }
}
impl Codec<Uuid> {
    pub fn uuid() -> Self {
        Self::built_in_simple_key(
            "uuid",
            |v| Ok(v.to_string().into_bytes()),
            |b| {
                let t = std::str::from_utf8(b)
                    .map_err(|e| SdkError::Codec(format!("invalid utf-8 uuid: {e}")))?;
                Uuid::parse_str(t).map_err(|e| SdkError::Codec(format!("invalid uuid key: {e}")))
            },
        )
    }
}
