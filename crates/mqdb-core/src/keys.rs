// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::error::{Error, Result};
use sha2::{Digest, Sha256};

pub const SEPARATOR: u8 = b'/';
pub const DATA_PREFIX: &[u8] = b"data";
pub const INDEX_PREFIX: &[u8] = b"idx";
pub const UNIQUE_GUARD_PREFIX: &[u8] = b"uniq";
pub const COMPOSITE_UNIQUE_GUARD_PREFIX: &[u8] = b"uniqc";
pub const WASM_INDEX_PREFIX: &str = "index";
pub const SUB_PREFIX: &[u8] = b"sub";
pub const DEDUP_PREFIX: &[u8] = b"dedup";
pub const META_PREFIX: &[u8] = b"meta";
pub const INDEX_KEY_FORMAT_NAME: &str = "index_key_format";
pub const INDEX_KEY_FORMAT: u32 = 1;
pub const INDEX_KEY_MIGRATION_PAGE: usize = 1000;

#[must_use]
pub fn encode_data_key(entity: &str, id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(DATA_PREFIX.len() + 1 + entity.len() + 1 + id.len());
    key.extend_from_slice(DATA_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(entity.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(id.as_bytes());
    key
}

/// # Errors
/// Returns an error if the key is not a valid data key.
pub fn decode_data_key(key: &[u8]) -> Result<(String, String)> {
    let mut parts = key.splitn(3, |&b| b == SEPARATOR);
    let (Some(DATA_PREFIX), Some(entity), Some(id)) = (parts.next(), parts.next(), parts.next())
    else {
        return Err(Error::InvalidKey(format!("invalid data key: {key:?}")));
    };

    let entity = String::from_utf8(entity.to_vec())
        .map_err(|_| Error::InvalidKey("entity not valid UTF-8".into()))?;
    let id = String::from_utf8(id.to_vec())
        .map_err(|_| Error::InvalidKey("id not valid UTF-8".into()))?;

    Ok((entity, id))
}

#[must_use]
pub fn encode_index_key(entity: &str, field: &str, value: &[u8], id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(
        INDEX_PREFIX.len() + 1 + entity.len() + 1 + field.len() + 1 + value.len() + 1 + id.len(),
    );
    key.extend_from_slice(INDEX_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(entity.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(field.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(value);
    key.push(SEPARATOR);
    key.extend_from_slice(id.as_bytes());
    key
}

#[must_use]
pub fn encode_index_prefix(entity: &str, field: &str, value: Option<&[u8]>) -> Vec<u8> {
    let mut key = Vec::new();
    key.extend_from_slice(INDEX_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(entity.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(field.as_bytes());

    if let Some(v) = value {
        key.push(SEPARATOR);
        key.extend_from_slice(v);
    }

    key
}

#[must_use]
pub fn encode_unique_guard_key(entity: &str, field: &str, value: &[u8]) -> Vec<u8> {
    let mut key = Vec::with_capacity(
        UNIQUE_GUARD_PREFIX.len() + 3 + entity.len() + field.len() + value.len(),
    );
    key.extend_from_slice(UNIQUE_GUARD_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(entity.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(field.as_bytes());
    key.push(SEPARATOR);
    key.extend_from_slice(value);
    key
}

#[must_use]
pub fn decode_unique_guard_key(key: &[u8]) -> Option<(String, String, Vec<u8>)> {
    let mut parts = key.splitn(4, |&b| b == SEPARATOR);
    if parts.next()? != UNIQUE_GUARD_PREFIX {
        return None;
    }
    let entity = std::str::from_utf8(parts.next()?).ok()?.to_string();
    let field = std::str::from_utf8(parts.next()?).ok()?.to_string();
    let value = parts.next()?.to_vec();
    Some((entity, field, value))
}

fn push_length_prefixed(key: &mut Vec<u8>, part: &[u8]) {
    key.extend_from_slice(&(part.len() as u64).to_be_bytes());
    key.extend_from_slice(part);
}

#[must_use]
pub fn encode_composite_unique_guard_key(
    entity: &str,
    fields: &[String],
    values: &[Vec<u8>],
) -> Vec<u8> {
    let mut tuple = Vec::new();
    push_length_prefixed(&mut tuple, entity.as_bytes());
    for (field, value) in fields.iter().zip(values) {
        push_length_prefixed(&mut tuple, field.as_bytes());
        push_length_prefixed(&mut tuple, value);
    }
    let digest = Sha256::digest(&tuple);
    let mut key =
        Vec::with_capacity(COMPOSITE_UNIQUE_GUARD_PREFIX.len() + 9 + entity.len() + digest.len());
    key.extend_from_slice(COMPOSITE_UNIQUE_GUARD_PREFIX);
    key.push(SEPARATOR);
    push_length_prefixed(&mut key, entity.as_bytes());
    key.extend_from_slice(&digest);
    key
}

#[must_use]
pub fn encode_subscription_key(sub_id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(SUB_PREFIX.len() + 1 + sub_id.len());
    key.extend_from_slice(SUB_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(sub_id.as_bytes());
    key
}

#[must_use]
pub fn encode_dedup_key(correlation_id: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(DEDUP_PREFIX.len() + 1 + correlation_id.len());
    key.extend_from_slice(DEDUP_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(correlation_id.as_bytes());
    key
}

#[must_use]
pub fn encode_meta_key(key_name: &str) -> Vec<u8> {
    let mut key = Vec::with_capacity(META_PREFIX.len() + 1 + key_name.len());
    key.extend_from_slice(META_PREFIX);
    key.push(SEPARATOR);
    key.extend_from_slice(key_name.as_bytes());
    key
}

/// # Errors
/// Returns an error if the stored index key format is not a decimal version number.
pub fn decode_index_key_format(stored: Option<&[u8]>) -> Result<u32> {
    let Some(bytes) = stored else {
        return Ok(0);
    };
    std::str::from_utf8(bytes)
        .ok()
        .and_then(|text| text.parse().ok())
        .ok_or_else(|| Error::InvalidKey(format!("invalid index key format: {bytes:?}")))
}

#[must_use]
pub fn encode_index_key_format() -> Vec<u8> {
    INDEX_KEY_FORMAT.to_string().into_bytes()
}

#[must_use]
fn encode_i64_sortable(val: i64) -> [u8; 8] {
    let bits = val.to_be_bytes();
    let mut out = bits;
    out[0] ^= 0x80;
    out
}

#[must_use]
fn encode_f64_sortable(val: f64) -> [u8; 8] {
    let bits = val.to_bits().to_be_bytes();
    let mut out = bits;
    if val.is_sign_negative() {
        for b in &mut out {
            *b ^= 0xFF;
        }
    } else {
        out[0] ^= 0x80;
    }
    out
}

/// # Errors
/// Returns an error if the value cannot be indexed.
pub fn encode_value_for_index(value: &serde_json::Value) -> Result<Vec<u8>> {
    match value {
        serde_json::Value::Number(n) => match n.as_f64() {
            Some(f) if f.classify() == std::num::FpCategory::Zero => {
                Ok(encode_f64_sortable(0.0).to_vec())
            }
            Some(f) => Ok(encode_f64_sortable(f).to_vec()),
            None => Ok(n.to_string().into_bytes()),
        },
        other => encode_value_exact(other),
    }
}

/// # Errors
/// Returns an error if the value cannot be encoded.
pub fn encode_value_exact(value: &serde_json::Value) -> Result<Vec<u8>> {
    match value {
        serde_json::Value::Null => Ok(b"null".to_vec()),
        serde_json::Value::Bool(b) => {
            if *b {
                Ok(b"true".to_vec())
            } else {
                Ok(b"false".to_vec())
            }
        }
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(encode_i64_sortable(i).to_vec())
            } else if let Some(f) = n.as_f64() {
                Ok(encode_f64_sortable(f).to_vec())
            } else {
                Ok(n.to_string().into_bytes())
            }
        }
        serde_json::Value::String(s) => Ok(s.as_bytes().to_vec()),
        _ => Err(Error::Validation(
            "cannot index arrays or objects directly".into(),
        )),
    }
}

#[must_use]
pub fn encode_index_definition_key(entity: &str) -> Vec<u8> {
    format!("meta/index/{entity}").into_bytes()
}

#[must_use]
pub fn encode_schema_key(entity: &str) -> Vec<u8> {
    format!("meta/schema/{entity}").into_bytes()
}

#[must_use]
pub fn encode_constraint_key(constraint_type: &str, entity: &str, name: &str) -> Vec<u8> {
    format!("meta/constraint/{constraint_type}/{entity}/{name}").into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_decode_data_key() {
        let key = encode_data_key("users", "123");
        assert_eq!(key, b"data/users/123");

        let (entity, id) = decode_data_key(&key).unwrap();
        assert_eq!(entity, "users");
        assert_eq!(id, "123");
    }

    #[test]
    fn decode_data_key_keeps_separators_inside_the_id() {
        let key = encode_data_key("users", "a/b/c");
        let (entity, id) = decode_data_key(&key).unwrap();
        assert_eq!(entity, "users");
        assert_eq!(id, "a/b/c");

        assert!(decode_data_key(b"data/users").is_err());
        assert!(decode_data_key(b"idx/users/1").is_err());
    }

    #[test]
    fn test_encode_index_key() {
        let key = encode_index_key("users", "email", b"test@example.com", "123");
        assert_eq!(key, b"idx/users/email/test@example.com/123");
    }

    #[test]
    fn test_encode_value_for_index() {
        let val = serde_json::json!("hello");
        let encoded = encode_value_for_index(&val).unwrap();
        assert_eq!(encoded, b"hello");
    }

    #[test]
    fn i64_encoding_preserves_sort_order() {
        let values: &[i64] = &[i64::MIN, -1000, -1, 0, 1, 1000, i64::MAX];
        let encoded: Vec<[u8; 8]> = values.iter().map(|v| encode_i64_sortable(*v)).collect();
        for pair in encoded.windows(2) {
            assert!(
                pair[0] < pair[1],
                "{:?} should sort before {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn f64_encoding_preserves_sort_order() {
        let values: &[f64] = &[
            f64::NEG_INFINITY,
            -1e10,
            -1.0,
            -0.001,
            0.0,
            0.001,
            1.0,
            1e10,
            f64::INFINITY,
        ];
        let encoded: Vec<[u8; 8]> = values.iter().map(|v| encode_f64_sortable(*v)).collect();
        for pair in encoded.windows(2) {
            assert!(
                pair[0] < pair[1],
                "{:?} should sort before {:?}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn test_encode_index_definition_key() {
        let key = encode_index_definition_key("users");
        assert_eq!(key, b"meta/index/users");
    }

    #[test]
    fn negative_integers_sort_before_positive_in_index() {
        let neg = encode_value_for_index(&serde_json::json!(-5)).unwrap();
        let zero = encode_value_for_index(&serde_json::json!(0)).unwrap();
        let pos = encode_value_for_index(&serde_json::json!(5)).unwrap();
        assert!(neg < zero);
        assert!(zero < pos);
    }

    #[test]
    fn index_key_format_reads_back_what_is_written() {
        assert_eq!(decode_index_key_format(None).unwrap(), 0);
        assert_eq!(
            decode_index_key_format(Some(&encode_index_key_format())).unwrap(),
            INDEX_KEY_FORMAT
        );
        assert_eq!(decode_index_key_format(Some(b"7")).unwrap(), 7);
        assert!(decode_index_key_format(Some(b"x")).is_err());
    }

    #[test]
    fn index_encoding_orders_integers_and_floats_together() {
        let ordered: Vec<serde_json::Value> = serde_json::from_str(
            "[-1e300, -9223372036854775808, -2, -1.5, -1, -5e-324, 0, 5e-324, 0.5, 1, 1.5, 2,
              9007199254740993, 9223372036854775807, 18446744073709551615, 1e300]",
        )
        .unwrap();
        let encoded: Vec<Vec<u8>> = ordered
            .iter()
            .map(|value| encode_value_for_index(value).unwrap())
            .collect();
        for (pair, values) in encoded.windows(2).zip(ordered.windows(2)) {
            assert!(
                pair[0] <= pair[1],
                "{} should not sort after {}",
                values[0],
                values[1]
            );
        }
    }

    #[test]
    fn index_encoding_equates_numbers_that_compare_equal() {
        let encode =
            |text: &str| encode_value_for_index(&serde_json::from_str(text).unwrap()).unwrap();
        assert_eq!(encode("1"), encode("1.0"));
        assert_eq!(encode("0"), encode("-0.0"));
        assert_eq!(encode("0"), encode("-0"));
        assert_eq!(encode("9007199254740992"), encode("9007199254740993"));
    }

    #[test]
    fn exact_encoding_keeps_every_number_distinct() {
        let encode = |text: &str| encode_value_exact(&serde_json::from_str(text).unwrap()).unwrap();
        assert_ne!(encode("1"), encode("1.0"));
        assert_ne!(encode("0"), encode("-0.0"));
        assert_ne!(encode("9007199254740992"), encode("9007199254740993"));
    }

    fn composite(fields: &[&str], values: &[&[u8]]) -> Vec<u8> {
        let fields: Vec<String> = fields.iter().map(|f| (*f).to_string()).collect();
        let values: Vec<Vec<u8>> = values.iter().map(|v| v.to_vec()).collect();
        encode_composite_unique_guard_key("items", &fields, &values)
    }

    #[test]
    fn composite_guard_keys_keep_separators_inside_values_apart() {
        let keys = [
            composite(&["a", "b"], &[b"x/y", b"z"]),
            composite(&["a", "b"], &[b"x", b"y/z"]),
            composite(&["a", "b/x"], &[b"y", b"z"]),
            composite(&["a/b", "x"], &[b"y", b"z"]),
            composite(&["b", "a"], &[b"z", b"x/y"]),
            composite(&["a", "b", "c"], &[b"x/y", b"z", b""]),
        ];
        for (i, left) in keys.iter().enumerate() {
            for right in &keys[i + 1..] {
                assert_ne!(left, right);
            }
        }
    }

    #[test]
    fn composite_guard_keys_never_match_a_single_field_guard() {
        let pair = composite(&["a", "b"], &[b"1", b"2"]);
        assert!(!pair.starts_with(b"uniq/"));
        assert_eq!(decode_unique_guard_key(&pair), None);
    }

    #[test]
    fn composite_guard_key_length_does_not_grow_with_the_values() {
        let small = composite(&["a", "b"], &[b"1", b"2"]);
        let large = composite(&["a", "b"], &[&[b'x'; 30_000], &[b'y'; 40_000]]);
        assert_eq!(small.len(), large.len());
        assert!(large.len() < 64);
    }
}
