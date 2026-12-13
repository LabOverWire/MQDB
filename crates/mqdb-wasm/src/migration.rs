// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use mqdb_core::keys::{SEPARATOR, WASM_INDEX_PREFIX};
use mqdb_core::query::{build_exact_index_key, build_index_key};
use serde_json::{Map, Value};

#[derive(Default)]
pub(crate) struct KeyReading {
    pub(crate) current: bool,
    pub(crate) rewrites: Vec<Vec<u8>>,
}

fn separators(bytes: &[u8]) -> Vec<usize> {
    bytes
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == SEPARATOR)
        .map(|(at, _)| at)
        .collect()
}

pub(crate) fn record_candidates(key: &[u8]) -> Vec<(String, String)> {
    let Some(rest) = key
        .strip_prefix(WASM_INDEX_PREFIX.as_bytes())
        .and_then(|rest| rest.strip_prefix(&[SEPARATOR]))
    else {
        return Vec::new();
    };
    let positions = separators(rest);
    let mut candidates = Vec::new();
    for (n, entity_end) in positions.iter().enumerate() {
        for id_start in positions.iter().skip(n + 2) {
            if let (Ok(entity), Ok(id)) = (
                std::str::from_utf8(&rest[..*entity_end]),
                std::str::from_utf8(&rest[id_start + 1..]),
            ) {
                candidates.push((entity.to_string(), id.to_string()));
            }
        }
    }
    candidates
}

fn field_lists(joined: &str, record: &Map<String, Value>) -> Vec<Vec<String>> {
    record
        .keys()
        .filter(|field| !field.is_empty())
        .flat_map(|field| match joined.strip_prefix(field.as_str()) {
            Some("") => vec![vec![field.clone()]],
            Some(rest) => rest
                .strip_prefix('_')
                .map(|tail| {
                    field_lists(tail, record)
                        .into_iter()
                        .map(|tail_fields| {
                            std::iter::once(field.clone()).chain(tail_fields).collect()
                        })
                        .collect()
                })
                .unwrap_or_default(),
            None => Vec::new(),
        })
        .collect()
}

pub(crate) fn read_key(key: &[u8], entity: &str, id: &str, record: &Value) -> KeyReading {
    let mut reading = KeyReading::default();
    let Some(fields_map) = record.as_object() else {
        return reading;
    };
    let head = format!("{WASM_INDEX_PREFIX}/{entity}/");
    let Some(middle) = key
        .strip_prefix(head.as_bytes())
        .and_then(|rest| rest.strip_suffix(id.as_bytes()))
        .and_then(|rest| rest.strip_suffix(&[SEPARATOR]))
    else {
        return reading;
    };
    for at in separators(middle) {
        let Ok(joined) = std::str::from_utf8(&middle[..at]) else {
            continue;
        };
        for fields in field_lists(joined, fields_map) {
            let exact = build_exact_index_key(entity, id, &fields, record, WASM_INDEX_PREFIX);
            if !matches!(exact, Ok(Some(ref built)) if built == key) {
                continue;
            }
            match build_index_key(entity, id, &fields, record, WASM_INDEX_PREFIX) {
                Ok(Some(current)) if current == key => reading.current = true,
                Ok(Some(current)) => reading.rewrites.push(current),
                _ => {}
            }
        }
    }
    reading
}

#[cfg(test)]
mod tests {
    use super::{read_key, record_candidates};
    use mqdb_core::keys::WASM_INDEX_PREFIX;
    use mqdb_core::query::{build_exact_index_key, build_index_key};
    use serde_json::json;

    fn fields(names: &[&str]) -> Vec<String> {
        names.iter().map(|name| (*name).to_string()).collect()
    }

    #[test]
    fn candidates_cover_every_entity_and_id_split() {
        assert_eq!(
            record_candidates(b"index/a/f/v/x"),
            vec![("a".to_string(), "x".to_string())]
        );
        assert_eq!(
            record_candidates(b"index/a/f/v/w/x"),
            vec![
                ("a".to_string(), "w/x".to_string()),
                ("a".to_string(), "x".to_string()),
                ("a/f".to_string(), "x".to_string()),
            ]
        );
        assert!(record_candidates(b"index/a/f").is_empty());
        assert!(record_candidates(b"meta/a/f/v/x").is_empty());
    }

    #[test]
    fn a_legacy_composite_key_is_read_back_to_its_current_key() {
        let record = json!({ "id": "r0", "first_name": "ann", "age": 5, "age_max": 9 });
        let names = fields(&["first_name", "age"]);
        let legacy = build_exact_index_key("p", "r0", &names, &record, WASM_INDEX_PREFIX)
            .unwrap()
            .unwrap();
        let current = build_index_key("p", "r0", &names, &record, WASM_INDEX_PREFIX)
            .unwrap()
            .unwrap();

        let reading = read_key(&legacy, "p", "r0", &record);

        assert!(!reading.current);
        assert_eq!(reading.rewrites, vec![current.clone()]);
        let again = read_key(&current, "p", "r0", &record);
        assert!(!again.current);
        assert!(again.rewrites.is_empty());
    }

    #[test]
    fn a_key_whose_encodings_agree_is_already_current() {
        let record = json!({ "id": "r0", "tag": "a/b", "ratio": 0.5 });
        for names in [fields(&["tag"]), fields(&["ratio"])] {
            let key = build_index_key("p", "r0", &names, &record, WASM_INDEX_PREFIX)
                .unwrap()
                .unwrap();
            let reading = read_key(&key, "p", "r0", &record);
            assert!(reading.current);
            assert!(reading.rewrites.is_empty());
        }
    }

    #[test]
    fn a_key_that_does_not_match_the_record_is_left_alone() {
        let record = json!({ "id": "r0", "tag": 6 });
        let stale = build_exact_index_key(
            "p",
            "r0",
            &fields(&["tag"]),
            &json!({ "tag": 5 }),
            WASM_INDEX_PREFIX,
        )
        .unwrap()
        .unwrap();
        let reading = read_key(&stale, "p", "r0", &record);
        assert!(!reading.current);
        assert!(reading.rewrites.is_empty());
    }
}
