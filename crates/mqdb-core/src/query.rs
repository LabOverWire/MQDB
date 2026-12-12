// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::error::Result;
use crate::keys;
use crate::types::{Filter, FilterOp, SortDirection, SortOrder};
use serde_json::Value;
use std::cmp::Ordering;
use std::num::FpCategory;

fn type_rank(value: &Value) -> u8 {
    match value {
        Value::Null => 0,
        Value::Bool(_) => 1,
        Value::Number(_) => 2,
        Value::String(_) => 3,
        Value::Array(_) => 4,
        Value::Object(_) => 5,
    }
}

#[must_use]
pub fn compare_json_values(a: &Value, b: &Value) -> Ordering {
    match (a, b) {
        (Value::Number(a_num), Value::Number(b_num)) => {
            let a_f64 = a_num.as_f64().unwrap_or(0.0);
            let b_f64 = b_num.as_f64().unwrap_or(0.0);
            a_f64
                .partial_cmp(&b_f64)
                .unwrap_or_else(|| a_f64.total_cmp(&b_f64))
        }
        (Value::String(a_str), Value::String(b_str)) => a_str.cmp(b_str),
        (Value::Bool(a_bool), Value::Bool(b_bool)) => a_bool.cmp(b_bool),
        _ => type_rank(a).cmp(&type_rank(b)),
    }
}

#[must_use]
pub fn compare_by_sort(a: &Value, b: &Value, sort: &[SortOrder]) -> Ordering {
    for order in sort {
        let cmp = match (a.get(&order.field), b.get(&order.field)) {
            (Some(av), Some(bv)) => compare_json_values(av, bv),
            (Some(_), None) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            (None, None) => Ordering::Equal,
        };

        let cmp = match order.direction {
            SortDirection::Asc => cmp,
            SortDirection::Desc => cmp.reverse(),
        };

        if cmp != Ordering::Equal {
            return cmp;
        }
    }
    Ordering::Equal
}

pub fn sort_results(results: &mut [Value], sort: &[SortOrder]) {
    results.sort_by(|a, b| compare_by_sort(a, b, sort));
}

#[must_use]
pub fn matches_all_filters(record: &Value, filters: &[Filter]) -> bool {
    filters.iter().all(|f| f.matches_document(record))
}

pub type RangeBound = (Vec<u8>, bool);

/// # Errors
/// Returns an error if a filter value cannot be encoded for index lookup.
pub fn collect_range_bounds(
    filters: &[Filter],
    field: &str,
) -> Result<(Option<RangeBound>, Option<RangeBound>, Vec<usize>)> {
    let mut lower: Option<RangeBound> = None;
    let mut upper: Option<RangeBound> = None;
    let mut consumed_indices = Vec::new();

    for (i, filter) in filters.iter().enumerate() {
        if filter.field != field {
            continue;
        }
        match filter.op {
            FilterOp::Gt => {
                lower = Some((keys::encode_value_for_index(&filter.value)?, false));
                consumed_indices.push(i);
            }
            FilterOp::Gte => {
                lower = Some((keys::encode_value_for_index(&filter.value)?, true));
                consumed_indices.push(i);
            }
            FilterOp::Lt => {
                upper = Some((keys::encode_value_for_index(&filter.value)?, false));
                consumed_indices.push(i);
            }
            FilterOp::Lte => {
                upper = Some((keys::encode_value_for_index(&filter.value)?, true));
                consumed_indices.push(i);
            }
            _ => {}
        }
    }

    Ok((lower, upper, consumed_indices))
}

fn range_field_prefix(prefix: &[u8], entity: &str, field: &str) -> Vec<u8> {
    let mut field_prefix = prefix.to_vec();
    field_prefix.push(keys::SEPARATOR);
    field_prefix.extend_from_slice(entity.as_bytes());
    field_prefix.push(keys::SEPARATOR);
    field_prefix.extend_from_slice(field.as_bytes());
    field_prefix
}

#[must_use]
pub fn build_range_keys(
    entity: &str,
    field: &str,
    lower: Option<(&[u8], bool)>,
    upper: Option<(&[u8], bool)>,
    prefix: impl AsRef<[u8]>,
) -> (Vec<u8>, Vec<u8>) {
    let field_prefix = range_field_prefix(prefix.as_ref(), entity, field);

    let mut start = field_prefix.clone();
    start.push(keys::SEPARATOR);
    if let Some((value, _)) = lower {
        start.extend_from_slice(value);
    }

    let mut end = field_prefix;
    if let Some((value, _)) = upper {
        end.push(keys::SEPARATOR);
        end.extend_from_slice(value);
    }
    end.push(keys::SEPARATOR + 1);

    (start, end)
}

const MAX_UPPER_BOUND_CUTS: usize = 8;

fn shortest_prefix_meeting_lower(bound: &[u8], lower: Option<(&[u8], bool)>) -> Option<usize> {
    let Some((low, inclusive)) = lower else {
        return Some(0);
    };
    let common = bound
        .iter()
        .zip(low)
        .take_while(|(ours, theirs)| ours == theirs)
        .count();
    match (bound.get(common), low.get(common)) {
        (_, None) if inclusive => Some(common),
        (Some(_), None) => Some(common + 1),
        (Some(ours), Some(theirs)) if ours > theirs => Some(common + 1),
        _ => None,
    }
}

fn upper_bound_cuts(bound: &[u8], shortest: usize) -> impl Iterator<Item = usize> + '_ {
    bound
        .iter()
        .enumerate()
        .skip(shortest)
        .filter(|(_, byte)| **byte <= keys::SEPARATOR)
        .map(|(cut, _)| cut)
}

pub fn upper_bound_ranges<'b>(
    entity: &str,
    field: &str,
    lower: Option<(&[u8], bool)>,
    upper: Option<(&'b [u8], bool)>,
    prefix: impl AsRef<[u8]>,
) -> impl Iterator<Item = (Vec<u8>, Vec<u8>)> + 'b {
    let mut value_prefix = range_field_prefix(prefix.as_ref(), entity, field);
    value_prefix.push(keys::SEPARATOR);
    let bound = upper.map_or(&[][..], |(value, _)| value);
    let shortest = shortest_prefix_meeting_lower(bound, lower).unwrap_or(bound.len());
    let few = upper_bound_cuts(bound, shortest)
        .nth(MAX_UPPER_BOUND_CUTS)
        .is_none();
    let value_key = move |len: usize, last: u8| {
        let mut key = value_prefix.clone();
        key.extend_from_slice(&bound[..len]);
        key.push(last);
        key
    };
    upper_bound_cuts(bound, shortest)
        .take(MAX_UPPER_BOUND_CUTS)
        .enumerate()
        .map(move |(nth, cut)| {
            let start = if few || nth + 1 < MAX_UPPER_BOUND_CUTS {
                value_key(cut, keys::SEPARATOR)
            } else {
                value_key(bound.len(), keys::SEPARATOR + 1)
            };
            (start, value_key(cut, keys::SEPARATOR + 1))
        })
}

#[must_use]
pub fn index_value_in_range(
    key: &[u8],
    field_prefix: &[u8],
    id: &str,
    lower: Option<(&[u8], bool)>,
    upper: Option<(&[u8], bool)>,
) -> bool {
    let Some(value) = key
        .strip_prefix(field_prefix)
        .and_then(|rest| rest.strip_suffix(id.as_bytes()))
        .and_then(|rest| rest.strip_suffix(&[keys::SEPARATOR]))
    else {
        return false;
    };
    within_bounds(value, lower, upper)
}

fn within_bounds(value: &[u8], lower: Option<(&[u8], bool)>, upper: Option<(&[u8], bool)>) -> bool {
    let above_lower = lower.is_none_or(|(bound, inclusive)| {
        if inclusive {
            value >= bound
        } else {
            value > bound
        }
    });
    let below_upper = upper.is_none_or(|(bound, inclusive)| {
        if inclusive {
            value <= bound
        } else {
            value < bound
        }
    });
    above_lower && below_upper
}

#[derive(Debug, Clone)]
pub struct NumericRange {
    lower: Option<Filter>,
    upper: Option<Filter>,
    integer_keys: Option<(RangeBound, RangeBound)>,
    float_keys: Option<(RangeBound, RangeBound)>,
}

impl NumericRange {
    #[must_use]
    pub fn from_filters(filters: &[Filter], field: &str) -> Option<Self> {
        let mut lower = None;
        let mut upper = None;
        for filter in filters.iter().filter(|filter| filter.field == field) {
            match filter.op {
                FilterOp::Gt | FilterOp::Gte => lower = Some(filter),
                FilterOp::Lt | FilterOp::Lte => upper = Some(filter),
                _ => {}
            }
        }
        let numeric = |bound: Option<&Filter>| bound.is_none_or(|filter| filter.value.is_number());
        if lower.or(upper).is_none() || !numeric(lower) || !numeric(upper) {
            return None;
        }
        Some(Self {
            integer_keys: integer_keys(lower, upper),
            float_keys: float_keys(lower, upper),
            lower: lower.cloned(),
            upper: upper.cloned(),
        })
    }

    #[must_use]
    pub fn matches(&self, record: &Value) -> bool {
        self.lower
            .iter()
            .chain(&self.upper)
            .all(|bound| bound.matches_document(record))
    }

    fn encoded_ranges(&self) -> impl Iterator<Item = &(RangeBound, RangeBound)> {
        self.integer_keys.iter().chain(&self.float_keys)
    }

    #[must_use]
    pub fn scan_ranges(
        &self,
        entity: &str,
        field: &str,
        prefix: impl AsRef<[u8]>,
    ) -> [Option<(Vec<u8>, Vec<u8>)>; 2] {
        let scan = |range: &Option<(RangeBound, RangeBound)>| {
            range.as_ref().map(|(low, high)| {
                build_range_keys(
                    entity,
                    field,
                    Some((&low.0, low.1)),
                    Some((&high.0, high.1)),
                    prefix.as_ref(),
                )
            })
        };
        match (scan(&self.integer_keys), scan(&self.float_keys)) {
            (Some(first), Some(second)) => {
                let (first, second) = if first <= second {
                    (first, second)
                } else {
                    (second, first)
                };
                if second.0 <= first.1 {
                    let end = first.1.max(second.1);
                    [Some((first.0, end)), None]
                } else {
                    [Some(first), Some(second)]
                }
            }
            (first, second) => [first, second],
        }
    }

    #[must_use]
    pub fn holds_key(&self, key: &[u8], field_prefix: &[u8], id: &str) -> bool {
        self.encoded_ranges().any(|(low, high)| {
            index_value_in_range(
                key,
                field_prefix,
                id,
                Some((&low.0, low.1)),
                Some((&high.0, high.1)),
            )
        })
    }
}

fn admits(bound: Option<&Filter>, value: &Value) -> bool {
    bound.is_none_or(|filter| filter.matches(value))
}

fn first_integer(holds: impl Fn(i64) -> bool) -> Option<i64> {
    if !holds(i64::MAX) {
        return None;
    }
    let mut low = i64::MIN;
    let mut high = i64::MAX;
    while low < high {
        let mid = (low & high) + ((low ^ high) >> 1);
        if holds(mid) {
            high = mid;
        } else {
            low = mid + 1;
        }
    }
    Some(low)
}

fn integer_keys(
    lower: Option<&Filter>,
    upper: Option<&Filter>,
) -> Option<(RangeBound, RangeBound)> {
    let low = first_integer(|n| admits(lower, &Value::from(n)))?;
    let high = match first_integer(|n| !admits(upper, &Value::from(n))) {
        None => i64::MAX,
        Some(above) => above.checked_sub(1)?,
    };
    (low <= high).then(|| {
        (
            (keys::encode_i64_sortable(low).to_vec(), true),
            (keys::encode_i64_sortable(high).to_vec(), true),
        )
    })
}

fn float_edge(bound: &Filter, zero_inclusive: f64, zero_exclusive: f64) -> Option<RangeBound> {
    let inclusive = matches!(bound.op, FilterOp::Gte | FilterOp::Lte);
    let value = bound.value.as_f64()?;
    let edge = match (value.classify(), inclusive) {
        (FpCategory::Zero, true) => zero_inclusive,
        (FpCategory::Zero, false) => zero_exclusive,
        _ => value,
    };
    Some((keys::encode_f64_sortable(edge).to_vec(), inclusive))
}

fn float_keys(lower: Option<&Filter>, upper: Option<&Filter>) -> Option<(RangeBound, RangeBound)> {
    let low = match lower {
        Some(bound) => float_edge(bound, -0.0, 0.0)?,
        None => (keys::encode_f64_sortable(f64::MIN).to_vec(), true),
    };
    let high = match upper {
        Some(bound) => float_edge(bound, 0.0, -0.0)?,
        None => (keys::encode_f64_sortable(f64::MAX).to_vec(), true),
    };
    let nonempty = low.0 < high.0 || (low.0 == high.0 && low.1 && high.1);
    nonempty.then_some((low, high))
}

#[derive(Debug, PartialEq, Eq)]
pub enum IndexKeyIds {
    Exact(String),
    Ambiguous(Vec<String>),
}

#[must_use]
pub fn index_field_prefix(prefix: &str, entity: &str, fields: &[String]) -> Vec<u8> {
    format!("{prefix}/{entity}/{}/", fields.join("_")).into_bytes()
}

#[must_use]
pub fn nests_under(field: &str, other: &str) -> bool {
    other
        .strip_prefix(field)
        .is_some_and(|rest| rest.starts_with('/'))
}

#[must_use]
pub fn index_key_ids(key: &[u8], field_prefix: &[u8], value: Option<&[u8]>) -> Option<IndexKeyIds> {
    let rest = key.strip_prefix(field_prefix)?;
    match value {
        Some(value) => id_after_value(rest, value),
        None => ids_after_any_value(rest),
    }
}

fn id_after_value(rest: &[u8], value: &[u8]) -> Option<IndexKeyIds> {
    let id_bytes = rest.strip_prefix(value)?.strip_prefix(&[keys::SEPARATOR])?;
    let id = String::from_utf8(id_bytes.to_vec()).ok()?;
    if id_bytes.contains(&keys::SEPARATOR) {
        Some(IndexKeyIds::Ambiguous(vec![id]))
    } else {
        Some(IndexKeyIds::Exact(id))
    }
}

fn ids_after_any_value(rest: &[u8]) -> Option<IndexKeyIds> {
    let separators: Vec<usize> = rest
        .iter()
        .enumerate()
        .filter(|(_, byte)| **byte == keys::SEPARATOR)
        .map(|(at, _)| at)
        .collect();
    let ids: Vec<String> = separators
        .iter()
        .rev()
        .filter_map(|at| String::from_utf8(rest[at + 1..].to_vec()).ok())
        .collect();
    match (separators.len(), ids.len()) {
        (_, 0) => None,
        (1, _) => ids.into_iter().next().map(IndexKeyIds::Exact),
        _ => Some(IndexKeyIds::Ambiguous(ids)),
    }
}

#[must_use]
pub fn extract_id_from_data_key(key: &[u8]) -> Option<String> {
    let key_str = std::str::from_utf8(key).ok()?;
    let rest = key_str.strip_prefix("data/")?;
    let slash_pos = rest.find('/')?;
    Some(rest[slash_pos + 1..].to_string())
}

/// # Errors
/// Returns an error if a field value cannot be encoded for index storage.
pub fn build_index_key(
    entity: &str,
    id: &str,
    fields: &[String],
    value: &Value,
    prefix: &str,
) -> Result<Option<Vec<u8>>> {
    let mut encoded_values = Vec::new();
    for field in fields {
        let Some(v) = value.get(field) else {
            return Ok(None);
        };
        let encoded = keys::encode_value_for_index(v)?;
        if !encoded_values.is_empty() {
            encoded_values.push(0x00);
        }
        encoded_values.extend_from_slice(&encoded);
    }

    let field_prefix = index_field_prefix(prefix, entity, fields);
    let mut key = Vec::with_capacity(field_prefix.len() + encoded_values.len() + 1 + id.len());
    key.extend_from_slice(&field_prefix);
    key.extend_from_slice(&encoded_values);
    key.push(b'/');
    key.extend_from_slice(id.as_bytes());
    Ok(Some(key))
}

/// # Errors
/// Returns an error if a field value cannot be encoded for index storage.
pub fn build_unique_index_prefix(
    entity: &str,
    fields: &[String],
    value: &Value,
    prefix: &str,
) -> Result<Option<Vec<u8>>> {
    let mut encoded_values = Vec::new();
    for field in fields {
        let Some(v) = value.get(field) else {
            return Ok(None);
        };
        let encoded = keys::encode_value_for_index(v)?;
        if !encoded_values.is_empty() {
            encoded_values.push(0x00);
        }
        encoded_values.extend_from_slice(&encoded);
    }

    let field_prefix = index_field_prefix(prefix, entity, fields);
    let mut result = Vec::with_capacity(field_prefix.len() + encoded_values.len() + 1);
    result.extend_from_slice(&field_prefix);
    result.extend_from_slice(&encoded_values);
    result.push(b'/');
    Ok(Some(result))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn compare_numbers() {
        assert_eq!(compare_json_values(&json!(1), &json!(2)), Ordering::Less);
        assert_eq!(compare_json_values(&json!(2), &json!(1)), Ordering::Greater);
        assert_eq!(compare_json_values(&json!(1), &json!(1)), Ordering::Equal);
    }

    #[test]
    fn compare_strings() {
        assert_eq!(
            compare_json_values(&json!("a"), &json!("b")),
            Ordering::Less
        );
        assert_eq!(
            compare_json_values(&json!("b"), &json!("a")),
            Ordering::Greater
        );
    }

    #[test]
    fn compare_bools() {
        assert_eq!(
            compare_json_values(&json!(false), &json!(true)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_ranks_types_null_bool_number_string_array_object() {
        let ranked = [
            json!(null),
            json!(true),
            json!(-1),
            json!("a"),
            json!([1]),
            json!({"k": 1}),
        ];
        for (low, high) in ranked.iter().zip(ranked.iter().skip(1)) {
            assert_eq!(
                compare_json_values(low, high),
                Ordering::Less,
                "{low} < {high}"
            );
            assert_eq!(
                compare_json_values(high, low),
                Ordering::Greater,
                "{high} > {low}"
            );
        }
    }

    #[test]
    fn compare_is_transitive_across_types() {
        let values = [
            json!(null),
            json!(false),
            json!(true),
            json!(-2.5),
            json!(0),
            json!(3),
            json!(u64::MAX),
            json!(""),
            json!("x"),
            json!([]),
            json!([2, 1]),
            json!({}),
            json!({"k": "v"}),
        ];
        for a in &values {
            for b in &values {
                assert_eq!(
                    compare_json_values(a, b),
                    compare_json_values(b, a).reverse(),
                    "antisymmetry {a} {b}"
                );
                for c in &values {
                    let ab = compare_json_values(a, b);
                    let bc = compare_json_values(b, c);
                    if ab != Ordering::Greater && bc != Ordering::Greater {
                        assert_ne!(
                            compare_json_values(a, c),
                            Ordering::Greater,
                            "transitivity {a} <= {b} <= {c}"
                        );
                    }
                }
            }
        }
    }

    #[test]
    fn sort_by_number_asc() {
        let mut results = vec![json!({"n": 3}), json!({"n": 1}), json!({"n": 2})];
        sort_results(&mut results, &[SortOrder::asc("n".into())]);
        assert_eq!(results[0]["n"], 1);
        assert_eq!(results[1]["n"], 2);
        assert_eq!(results[2]["n"], 3);
    }

    #[test]
    fn sort_by_string_desc() {
        let mut results = vec![json!({"s": "a"}), json!({"s": "c"}), json!({"s": "b"})];
        sort_results(&mut results, &[SortOrder::desc("s".into())]);
        assert_eq!(results[0]["s"], "c");
        assert_eq!(results[1]["s"], "b");
        assert_eq!(results[2]["s"], "a");
    }

    #[test]
    fn matches_all_filters_passes() {
        let record = json!({"name": "alice", "age": 30});
        let filters = vec![
            Filter::new("name".into(), FilterOp::Eq, json!("alice")),
            Filter::new("age".into(), FilterOp::Gte, json!(18)),
        ];
        assert!(matches_all_filters(&record, &filters));
    }

    #[test]
    fn matches_all_filters_fails() {
        let record = json!({"name": "alice", "age": 16});
        let filters = vec![
            Filter::new("name".into(), FilterOp::Eq, json!("alice")),
            Filter::new("age".into(), FilterOp::Gte, json!(18)),
        ];
        assert!(!matches_all_filters(&record, &filters));
    }

    #[test]
    fn extract_id_from_data_key_works() {
        assert_eq!(
            extract_id_from_data_key(b"data/users/abc123"),
            Some("abc123".into())
        );
        assert_eq!(extract_id_from_data_key(b"other/key"), None);
    }

    #[test]
    fn index_key_ids_takes_the_id_after_the_field_prefix() {
        assert_eq!(
            index_key_ids(
                b"idx/users/email/test@example.com/abc123",
                b"idx/users/email/",
                None
            ),
            Some(IndexKeyIds::Exact("abc123".into()))
        );
    }

    #[test]
    fn index_key_ids_keeps_a_slash_in_the_id() {
        assert_eq!(
            index_key_ids(b"idx/users/tag/x/a/b", b"idx/users/tag/", Some(b"x")),
            Some(IndexKeyIds::Ambiguous(vec!["a/b".into()]))
        );
    }

    #[test]
    fn index_key_ids_lists_every_split_when_the_value_is_unknown() {
        assert_eq!(
            index_key_ids(b"idx/users/tag/x/y/z", b"idx/users/tag/", None),
            Some(IndexKeyIds::Ambiguous(vec!["z".into(), "y/z".into()]))
        );
    }

    #[test]
    fn index_key_ids_keeps_a_slash_in_the_value() {
        assert_eq!(
            index_key_ids(b"idx/users/tag/x/y/z", b"idx/users/tag/", Some(b"x/y")),
            Some(IndexKeyIds::Exact("z".into()))
        );
    }

    #[test]
    fn index_key_ids_skips_keys_for_another_value() {
        assert_eq!(
            index_key_ids(b"idx/users/tag/xy/z", b"idx/users/tag/", Some(b"x")),
            None
        );
        assert_eq!(
            index_key_ids(b"idx/other/tag/x/z", b"idx/users/tag/", None),
            None
        );
    }

    #[test]
    fn build_index_key_with_prefix() {
        let key = build_index_key(
            "users",
            "abc",
            &["email".into()],
            &json!({"email": "test@x.com"}),
            "index",
        )
        .unwrap()
        .unwrap();
        assert_eq!(key, b"index/users/email/test@x.com/abc");
    }

    #[test]
    fn build_index_key_missing_field() {
        let key = build_index_key(
            "users",
            "abc",
            &["missing".into()],
            &json!({"email": "test@x.com"}),
            "index",
        )
        .unwrap();
        assert!(key.is_none());
    }

    #[test]
    fn build_unique_index_prefix_works() {
        let prefix = build_unique_index_prefix(
            "users",
            &["email".into()],
            &json!({"email": "test@x.com"}),
            "index",
        )
        .unwrap()
        .unwrap();
        assert_eq!(prefix, b"index/users/email/test@x.com/");
    }

    #[test]
    fn build_range_keys_start_at_the_lower_value_and_end_past_the_upper_value() {
        let (start, end) = build_range_keys(
            "users",
            "tag",
            Some((b"x", false)),
            Some((b"y", true)),
            "index",
        );
        assert_eq!(start, b"index/users/tag/x");
        assert_eq!(end, b"index/users/tag/y0");
    }

    fn ranges(
        lower: Option<(&[u8], bool)>,
        upper: Option<(&[u8], bool)>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        upper_bound_ranges("users", "tag", lower, upper, "idx").collect()
    }

    #[test]
    fn upper_bound_ranges_cover_each_value_cut_before_a_byte_up_to_the_separator() {
        assert_eq!(
            ranges(None, Some((b"x-1/y z", true))),
            vec![
                (b"idx/users/tag/x/".to_vec(), b"idx/users/tag/x0".to_vec()),
                (
                    b"idx/users/tag/x-1/".to_vec(),
                    b"idx/users/tag/x-10".to_vec()
                ),
                (
                    b"idx/users/tag/x-1/y/".to_vec(),
                    b"idx/users/tag/x-1/y0".to_vec()
                ),
            ]
        );
        assert!(ranges(None, Some((b"xy", false))).is_empty());
        assert!(ranges(None, None).is_empty());
    }

    #[test]
    fn build_range_keys_unbounded_cover_only_the_field() {
        let (start, end) = build_range_keys("users", "age", None, None, "idx");
        assert_eq!(start, b"idx/users/age/");
        assert_eq!(end, b"idx/users/age0");
    }

    #[test]
    fn upper_bound_ranges_skip_cuts_that_fail_the_lower_bound() {
        assert_eq!(
            ranges(Some((b"x-", false)), Some((b"x-1/y z", true))),
            vec![
                (
                    b"idx/users/tag/x-1/".to_vec(),
                    b"idx/users/tag/x-10".to_vec()
                ),
                (
                    b"idx/users/tag/x-1/y/".to_vec(),
                    b"idx/users/tag/x-1/y0".to_vec()
                ),
            ]
        );
        assert!(ranges(Some((b"x-1/y z", false)), Some((b"x-1/y z", true))).is_empty());
        assert!(ranges(Some((b"y", true)), Some((b"x-1", true))).is_empty());
    }

    #[test]
    fn upper_bound_ranges_merge_the_cuts_from_the_eighth_into_one_range() {
        let bound = b"a         b";
        let mut expected: Vec<(Vec<u8>, Vec<u8>)> = (1..8)
            .map(|cut| {
                let value = &bound[..cut];
                (
                    [b"idx/users/tag/".as_slice(), value, b"/"].concat(),
                    [b"idx/users/tag/".as_slice(), value, b"0"].concat(),
                )
            })
            .collect();
        expected.push((
            b"idx/users/tag/a         b0".to_vec(),
            b"idx/users/tag/a       0".to_vec(),
        ));
        assert_eq!(ranges(None, Some((bound, true))), expected);

        let exact: Vec<(Vec<u8>, Vec<u8>)> = ranges(None, Some((b"a b c d e f g h i", true)));
        assert_eq!(exact.len(), 8);
        assert_eq!(
            exact[7],
            (
                b"idx/users/tag/a b c d e f g h/".to_vec(),
                b"idx/users/tag/a b c d e f g h0".to_vec()
            )
        );

        let long = vec![b' '; 4_000_000];
        assert_eq!(ranges(None, Some((&long, true))).len(), 8);
    }

    #[test]
    fn index_value_in_range_reads_the_value_before_the_id() {
        let prefix = b"idx/users/tag/";
        let key = b"idx/users/tag/x-1/a/b";
        assert!(index_value_in_range(
            key,
            prefix,
            "a/b",
            Some((b"x", false)),
            None
        ));
        assert!(!index_value_in_range(
            key,
            prefix,
            "b",
            Some((b"x-1/a", false)),
            None
        ));
        assert!(index_value_in_range(
            key,
            prefix,
            "a/b",
            None,
            Some((b"x-1", true))
        ));
        assert!(!index_value_in_range(
            key,
            prefix,
            "a/b",
            None,
            Some((b"x-1", false))
        ));
        assert!(!index_value_in_range(key, prefix, "c", None, None));
    }

    #[test]
    fn index_field_prefix_joins_fields() {
        assert_eq!(
            index_field_prefix("index", "users", &["a".into(), "b".into()]),
            b"index/users/a_b/"
        );
    }

    #[test]
    fn matches_document_is_null() {
        let filter = Filter::new("x".into(), FilterOp::IsNull, json!(null));
        assert!(filter.matches_document(&json!({"y": 1})));
        assert!(filter.matches_document(&json!({"x": null})));
        assert!(!filter.matches_document(&json!({"x": 42})));
    }

    #[test]
    fn matches_document_is_not_null() {
        let filter = Filter::new("x".into(), FilterOp::IsNotNull, json!(null));
        assert!(!filter.matches_document(&json!({"y": 1})));
        assert!(!filter.matches_document(&json!({"x": null})));
        assert!(filter.matches_document(&json!({"x": 42})));
    }
}
