// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! TLS with rustls (pure Rust, ring provider): listener and client configs from PEM files,
//! optional client certificates (Kafka ssl.client.auth = none | requested | required), and the
//! client certificate's subject DN as the principal, as Kafka's DefaultKafkaPrincipalBuilder
//! does for SSL listeners (default ssl.principal.mapping.rules: the RFC 2253 DN).

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use rustls::RootCertStore;
use rustls::server::WebPkiClientVerifier;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

fn certs(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let v = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("read certificates from {path}"))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parse certificates in {path}"))?;
    if v.is_empty() {
        bail!("no PEM certificate in {path}");
    }
    Ok(v)
}

fn roots(path: &str) -> Result<Arc<RootCertStore>> {
    let mut r = RootCertStore::empty();
    for c in certs(path)? {
        r.add(c).with_context(|| format!("bad CA certificate in {path}"))?;
    }
    Ok(Arc::new(r))
}

fn key(path: &str) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .with_context(|| format!("read private key (PKCS#8, PKCS#1 or SEC1 PEM) from {path}"))
}

/// Kafka ssl.client.auth.
#[derive(Clone, Copy, Debug, PartialEq, Eq, clap::ValueEnum)]
pub enum ClientAuth {
    None,
    Requested,
    Required,
}

/// ring, the only provider compiled in (Cargo.toml rustls features); TLS 1.2 and 1.3.
// ponytail: rustls 0.23.49 deprecates ring for lacking post-quantum key exchange; move to aws-lc-rs
// when PQ matters, at the cost of a C toolchain in every cross-compiled release build.
#[allow(deprecated)]
pub(crate) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

pub fn server_config(
    cert: &str,
    key_path: &str,
    ca: Option<&str>,
    client_auth: ClientAuth,
) -> Result<Arc<rustls::ServerConfig>> {
    let b = rustls::ServerConfig::builder_with_provider(provider()).with_safe_default_protocol_versions()?;
    let b = match (client_auth, ca) {
        (ClientAuth::None, _) => b.with_no_client_auth(),
        (_, None) => bail!("--ssl-client-auth needs --ssl-ca (the CA that signs client certificates)"),
        (auth, Some(ca)) => {
            let v = WebPkiClientVerifier::builder_with_provider(roots(ca)?, provider());
            let v = if auth == ClientAuth::Requested { v.allow_unauthenticated() } else { v };
            b.with_client_cert_verifier(v.build()?)
        }
    };
    let mut c = b.with_single_cert(certs(cert)?, key(key_path)?).context("TLS certificate and key do not match")?;
    c.alpn_protocols.clear();
    Ok(Arc::new(c))
}

/// Client config: trust `ca` (required: no system trust store is bundled), optional client cert.
// Limit: no OS trust store, so --ca is required; add rustls-native-certs if brokers with public CAs matter.
pub fn client_config(ca: &str, cert: Option<&str>, key_path: Option<&str>) -> Result<Arc<rustls::ClientConfig>> {
    let b = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots(ca)?);
    Ok(Arc::new(match (cert, key_path) {
        (Some(c), Some(k)) => b.with_client_auth_cert(certs(c)?, key(k)?)?,
        (None, None) => b.with_no_client_auth(),
        _ => bail!("--cert and --key go together"),
    }))
}

// ---------------------------------------------------------------------------
// Minimal DER walk for the subject of an X.509 certificate.

/// (tag, content, rest)
fn tlv(d: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (&tag, d) = d.split_first()?;
    let (&l0, mut d) = d.split_first()?;
    let len = if l0 < 0x80 {
        l0 as usize
    } else {
        let n = (l0 & 0x7f) as usize;
        if n == 0 || n > 4 || d.len() < n {
            return None;
        }
        let v = d[..n].iter().fold(0usize, |a, b| (a << 8) | *b as usize);
        d = &d[n..];
        v
    };
    (d.len() >= len).then(|| (tag, &d[..len], &d[len..]))
}

fn oid(b: &[u8]) -> String {
    let mut parts = vec![];
    let mut v: u64 = 0;
    for (i, &x) in b.iter().enumerate() {
        v = (v << 7) | (x & 0x7f) as u64;
        if x & 0x80 == 0 {
            if parts.is_empty() && i < b.len() {
                let first = if v < 80 { v / 40 } else { 2 };
                parts.push(first);
                parts.push(v - first * 40);
            } else {
                parts.push(v);
            }
            v = 0;
        }
    }
    parts.iter().map(u64::to_string).collect::<Vec<_>>().join(".")
}

/// RFC 2253 value escaping (as java X500Principal.getName()).
fn escape(s: &str) -> String {
    let mut o = String::new();
    for (i, c) in s.chars().enumerate() {
        if matches!(c, ',' | '+' | '"' | '\\' | '<' | '>' | ';')
            || (i == 0 && matches!(c, '#' | ' '))
            || (i == s.chars().count() - 1 && c == ' ')
        {
            o.push('\\');
        }
        o.push(c);
    }
    o
}

/// The subject DN of a DER certificate in RFC 2253 form, e.g. `CN=alice,OU=eng,O=Acme,C=IN`.
pub fn subject_dn(cert: &[u8]) -> Option<String> {
    let (_, cert, _) = tlv(cert)?; // Certificate
    let (_, mut tbs, _) = tlv(cert)?; // TBSCertificate
    if tbs.first() == Some(&0xa0) {
        tbs = tlv(tbs)?.2; // [0] version
    }
    let tbs = tlv(tbs)?.2; // serial
    let tbs = tlv(tbs)?.2; // signature algorithm
    let tbs = tlv(tbs)?.2; // issuer
    let tbs = tlv(tbs)?.2; // validity
    let (_, mut name, _) = tlv(tbs)?; // subject: SEQUENCE OF RDN
    let mut rdns = vec![];
    while !name.is_empty() {
        let (_, mut set, rest) = tlv(name)?;
        name = rest;
        let mut avas = vec![];
        while !set.is_empty() {
            let (_, ava, rest) = tlv(set)?;
            set = rest;
            let (_, o, val) = tlv(ava)?;
            let (vtag, v, _) = tlv(val)?;
            let key = match oid(o).as_str() {
                "2.5.4.3" => "CN".to_string(),
                "2.5.4.6" => "C".into(),
                "2.5.4.7" => "L".into(),
                "2.5.4.8" => "ST".into(),
                "2.5.4.9" => "STREET".into(),
                "2.5.4.10" => "O".into(),
                "2.5.4.11" => "OU".into(),
                "0.9.2342.19200300.100.1.25" => "DC".into(),
                "0.9.2342.19200300.100.1.1" => "UID".into(),
                other => {
                    let hex: String = val[..val.len() - tlv(val)?.2.len()].iter().map(|b| format!("{b:02x}")).collect();
                    avas.push(format!("{other}=#{hex}"));
                    continue;
                }
            };
            // UTF8String, PrintableString, IA5String, TeletexString; BMPString is UTF-16BE.
            let text = if vtag == 0x1e {
                String::from_utf16_lossy(
                    &v.chunks(2).map(|c| u16::from_be_bytes([c[0], *c.get(1).unwrap_or(&0)])).collect::<Vec<_>>(),
                )
            } else {
                String::from_utf8_lossy(v).into_owned()
            };
            avas.push(format!("{key}={}", escape(&text)));
        }
        rdns.push(avas.join("+"));
    }
    rdns.reverse(); // RFC 2253: last RDN first
    Some(rdns.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dn_from_der() {
        // A tiny hand-built TBSCertificate: version, serial, alg, issuer, validity, subject C=IN,O=Acme\, Inc,CN=alice.
        fn seq(tag: u8, parts: &[Vec<u8>]) -> Vec<u8> {
            let body: Vec<u8> = parts.concat();
            let mut v = vec![tag];
            if body.len() < 128 {
                v.push(body.len() as u8);
            } else {
                v.extend([0x82, (body.len() >> 8) as u8, body.len() as u8]);
            }
            v.extend(body);
            v
        }
        let ava = |oid: &[u8], tag: u8, s: &str| {
            seq(0x31, &[seq(0x30, &[seq(0x06, &[oid.to_vec()]), seq(tag, &[s.as_bytes().to_vec()])])])
        };
        let subject = seq(
            0x30,
            &[
                ava(&[0x55, 4, 6], 0x13, "IN"),
                ava(&[0x55, 4, 10], 0x0c, "Acme, Inc"),
                ava(&[0x55, 4, 3], 0x0c, "alice"),
            ],
        );
        let tbs = seq(
            0x30,
            &[
                seq(0xa0, &[seq(0x02, &[vec![2]])]),
                seq(0x02, &[vec![1]]),
                seq(0x30, &[]),
                seq(0x30, &[]),
                seq(0x30, &[]),
                subject,
            ],
        );
        let cert = seq(0x30, &[tbs, seq(0x30, &[]), seq(0x03, &[vec![0]])]);
        assert_eq!(subject_dn(&cert).as_deref(), Some("CN=alice,O=Acme\\, Inc,C=IN"));
        assert_eq!(subject_dn(&cert[..10]), None);
        assert_eq!(oid(&[0x2a, 0x86, 0x48, 0x86, 0xf7, 0x0d, 0x01, 0x09, 0x01]), "1.2.840.113549.1.9.1");
    }
}
