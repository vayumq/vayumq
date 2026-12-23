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

/// Client config: trust the CAs in `ca`, or without it the public web CAs (Mozilla's list from
/// webpki-roots, as Kafka clients use the default trust store when ssl.ca.location is unset);
/// optional client certificate.
pub fn client_config(
    ca: Option<&str>,
    cert: Option<&str>,
    key_path: Option<&str>,
) -> Result<Arc<rustls::ClientConfig>> {
    let roots = match ca {
        Some(ca) => roots(ca)?,
        None => Arc::new(RootCertStore { roots: webpki_roots::TLS_SERVER_ROOTS.to_vec() }),
    };
    let b = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(roots);
    Ok(Arc::new(match (cert, key_path) {
        (Some(c), Some(k)) => b.with_client_auth_cert(certs(c)?, key(k)?)?,
        (None, None) => b.with_no_client_auth(),
        _ => bail!("--cert and --key go together"),
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    const CA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/src/test-ca.pem");

    #[test]
    fn client_config_with_and_without_ca() {
        // A given CA is the only root; without one, the public web CAs.
        assert_eq!(roots(CA).unwrap().len(), 1);
        client_config(Some(CA), None, None).unwrap();
        assert!(webpki_roots::TLS_SERVER_ROOTS.len() > 100);
        client_config(None, None, None).unwrap();
        // A missing CA file is an error, not a fallback to the public CAs.
        assert!(client_config(Some("/nonexistent/ca.pem"), None, None).is_err());
        assert!(client_config(None, Some(CA), None).is_err()); // --cert without --key
    }
}
