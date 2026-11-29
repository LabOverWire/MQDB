// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use crate::error::{Error, Result};
use serde_json::Value;
use std::time::{SystemTime, UNIX_EPOCH};

/// # Errors
///
/// Returns [`Error::SystemTime`] when the payload carries `ttl_secs` and `now`
/// is before the Unix epoch.
pub fn resolve_ttl_expiry(mut data: Value, now: SystemTime) -> Result<Value> {
    if let Value::Object(ref mut obj) = data
        && let Some(ttl_secs) = obj.get("ttl_secs").and_then(Value::as_u64)
    {
        let now_secs = now
            .duration_since(UNIX_EPOCH)
            .map_err(|e| Error::SystemTime(format!("failed to get system time: {e}")))?
            .as_secs();
        let expires_at = now_secs.saturating_add(ttl_secs);
        obj.insert("_expires_at".to_string(), Value::Number(expires_at.into()));
        obj.remove("ttl_secs");
    }
    Ok(data)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::time::Duration;

    #[test]
    fn clock_before_epoch_refuses_ttl_secs() {
        let before_epoch = UNIX_EPOCH - Duration::from_secs(1);
        let result = resolve_ttl_expiry(json!({"id": "a", "ttl_secs": 5}), before_epoch);
        assert!(
            matches!(result, Err(Error::SystemTime(_))),
            "result: {result:?}"
        );
    }
}
