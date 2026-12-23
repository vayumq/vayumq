// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! TLS client config with rustls (pure Rust, ring provider) from PEM files, and the PEM loaders
//! the broker's listener config (vayumq `auth::tls`) shares with it.

use std::sync::Arc;

use anyhow::{Context, Result, bail};
use rustls::RootCertStore;
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

/// Every certificate in a PEM file (at least one).
pub fn certs(path: &str) -> Result<Vec<CertificateDer<'static>>> {
    let v = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("read certificates from {path}"))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("parse certificates in {path}"))?;
    if v.is_empty() {
        bail!("no PEM certificate in {path}");
    }
    Ok(v)
}

/// A trust store of the CA certificates in a PEM file.
pub fn roots(path: &str) -> Result<Arc<RootCertStore>> {
    let mut r = RootCertStore::empty();
    for c in certs(path)? {
        r.add(c).with_context(|| format!("bad CA certificate in {path}"))?;
    }
    Ok(Arc::new(r))
}

/// The private key in a PEM file.
pub fn key(path: &str) -> Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path)
        .with_context(|| format!("read private key (PKCS#8, PKCS#1 or SEC1 PEM) from {path}"))
}

/// ring, the only provider compiled in (Cargo.toml rustls features); TLS 1.2 and 1.3.
// ponytail: rustls 0.23.49 deprecates ring for lacking post-quantum key exchange; move to aws-lc-rs
// when PQ matters, at the cost of a C toolchain in every cross-compiled release build.
#[allow(deprecated)]
pub fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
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
