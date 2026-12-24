// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Checks shared by the broker's HTTP servers (admin API, Schema Registry, HTTP Proxy): Host and
//! Origin against DNS rebinding and cross-site requests, and HTTP Basic with SASL users.

use std::sync::Arc;

use base64::Engine;
use hyper::header;

use super::Security;

/// Host header names this server may be reached by (DNS rebinding defense).
pub(crate) fn host_ok(host: &str) -> bool {
    let name = match host.strip_prefix('[') {
        Some(v6) => v6.split(']').next().unwrap_or(""),
        None => host.rsplit_once(':').map_or(host, |(h, _)| h),
    };
    matches!(name, "localhost" | "127.0.0.1" | "::1")
}

/// Origin allowed: absent (non-browser clients) or a loopback page; on a non-loopback bind
/// also the page this server was reached as.
pub(crate) fn origin_ok(origin: Option<&str>, host: &str, remote: bool) -> bool {
    let Some(o) = origin else { return true };
    let Some(rest) = o.strip_prefix("http://").or_else(|| o.strip_prefix("https://")) else { return false };
    host_ok(rest) || (remote && rest == host)
}

/// The SASL user of a valid `Authorization: Basic` header.
pub(crate) async fn basic_login(
    headers: &hyper::HeaderMap,
    ip: std::net::IpAddr,
    sec: &Arc<Security>,
) -> Option<String> {
    let basic = headers.get(header::AUTHORIZATION).and_then(|v| v.to_str().ok()).and_then(|v| v.strip_prefix("Basic "));
    if let Some((u, p)) = basic
        .and_then(|b| base64::engine::general_purpose::STANDARD.decode(b.trim()).ok())
        .and_then(|b| String::from_utf8(b).ok())
        .and_then(|s| s.split_once(':').map(|(u, p)| (u.to_string(), p.to_string())))
        && sec.login(ip, &u, &p).await
    {
        return Some(u);
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn host_and_origin_checks() {
        for h in ["localhost:8080", "127.0.0.1:8592", "[::1]:80", "localhost"] {
            assert!(host_ok(h), "{h}");
        }
        for h in ["evil.com", "evil.com:8080", "localhost.evil.com:80", "127.0.0.1.nip.io:8080", "", "[::2]:80"] {
            assert!(!host_ok(h), "{h}");
        }
        assert!(origin_ok(None, "localhost:1", false));
        assert!(origin_ok(Some("http://127.0.0.1:8592"), "127.0.0.1:8592", false));
        assert!(!origin_ok(Some("http://evil.com"), "localhost:1", false));
        assert!(!origin_ok(Some("null"), "localhost:1", false));
        assert!(!origin_ok(Some("https://localhost.evil.com"), "localhost:1", false));
        assert!(origin_ok(Some("http://10.0.0.5:8080"), "10.0.0.5:8080", true));
        assert!(origin_ok(Some("https://10.0.0.5:8080"), "10.0.0.5:8080", true));
        assert!(!origin_ok(Some("https://evil.com"), "10.0.0.5:8080", true));
        assert!(!origin_ok(Some("http://10.0.0.5:8080"), "10.0.0.5:8080", false));
    }
}
