// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! MCP argument redaction before queuing a shared audit event. Record contents
//! never reach the log. Keep only key, value and header sizes.

use serde_json::{Value, json};

/// Tool arguments as logged: record data replaced by its size.
pub fn redact(tool: &str, mut args: Value) -> Value {
    if tool == "produce"
        && let Some(m) = args.as_object_mut()
    {
        for k in ["key", "value"] {
            if let Some(v) = m.get_mut(k)
                && let Some(s) = v.as_str()
            {
                *v = json!({"bytes": s.len()});
            }
        }
        if let Some(Value::Object(h)) = m.get_mut("headers") {
            for v in h.values_mut() {
                *v = json!({"bytes": v.as_str().map_or(0, str::len)});
            }
        }
    }
    args
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn produce_data_is_redacted() {
        let a =
            json!({"topic": "t", "key": "k1", "value": "secret card 4111", "headers": {"h": "abc"}, "partition": 0});
        let r = redact("produce", a);
        assert_eq!(
            r,
            json!({"topic": "t", "key": {"bytes": 2}, "value": {"bytes": 16}, "headers": {"h": {"bytes": 3}}, "partition": 0})
        );
        assert!(!r.to_string().contains("secret"));
        // Other tools are logged as given; a null value stays null.
        assert_eq!(redact("search_messages", json!({"text": "x"})), json!({"text": "x"}));
        assert_eq!(redact("produce", json!({"topic": "t", "value": null})), json!({"topic": "t", "value": null}));
    }
}
