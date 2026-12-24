// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Client side of SASL/SCRAM-SHA-256/512 (RFC 5802, RFC 7677), as Kafka's `ScramSaslClient`,
//! and the primitives the broker's server side (vayumq `auth::scram`) shares with it.

use std::num::NonZeroU32;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use ring::rand::SecureRandom;
use ring::{digest, hmac, pbkdf2};
use serde::{Deserialize, Serialize};

/// Kafka ScramMechanism: 4096 is RFC 7677's minimum, 16384 Kafka's maximum (ScramControlManager.MAX_ITERATIONS).
pub const MIN_ITERATIONS: u32 = 4096;
pub const MAX_ITERATIONS: u32 = 16384;

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub enum Mechanism {
    #[serde(rename = "SCRAM-SHA-256")]
    Sha256,
    #[serde(rename = "SCRAM-SHA-512")]
    Sha512,
}

impl Mechanism {
    pub const ALL: [Mechanism; 2] = [Mechanism::Sha256, Mechanism::Sha512];

    pub fn name(self) -> &'static str {
        match self {
            Mechanism::Sha256 => "SCRAM-SHA-256",
            Mechanism::Sha512 => "SCRAM-SHA-512",
        }
    }
    pub fn from_name(s: &str) -> Option<Mechanism> {
        Self::ALL.into_iter().find(|m| m.name() == s)
    }
    /// Wire value in Alter/DescribeUserScramCredentials (Kafka ScramMechanism.type()).
    pub fn wire(self) -> i8 {
        match self {
            Mechanism::Sha256 => 1,
            Mechanism::Sha512 => 2,
        }
    }
    pub fn from_wire(t: i8) -> Option<Mechanism> {
        Self::ALL.into_iter().find(|m| m.wire() == t)
    }
    fn hmac(self) -> hmac::Algorithm {
        match self {
            Mechanism::Sha256 => hmac::HMAC_SHA256,
            Mechanism::Sha512 => hmac::HMAC_SHA512,
        }
    }
}

pub fn mac(m: Mechanism, key: &[u8], data: &[u8]) -> Vec<u8> {
    hmac::sign(&hmac::Key::new(m.hmac(), key), data).as_ref().to_vec()
}

pub fn hash(m: Mechanism, data: &[u8]) -> Vec<u8> {
    let alg = match m {
        Mechanism::Sha256 => &digest::SHA256,
        Mechanism::Sha512 => &digest::SHA512,
    };
    digest::digest(alg, data).as_ref().to_vec()
}

pub fn xor(a: &[u8], b: &[u8]) -> Vec<u8> {
    a.iter().zip(b).map(|(x, y)| x ^ y).collect()
}

/// Constant-time equality (lengths are not secret).
pub fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && std::hint::black_box(a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y))) == 0
}

pub fn random(n: usize) -> Vec<u8> {
    let mut v = vec![0u8; n];
    ring::rand::SystemRandom::new().fill(&mut v).expect("system RNG");
    v
}

/// Hi(password, salt, i) = PBKDF2 with the mechanism's HMAC and output of one hash length.
pub fn salted_password(m: Mechanism, password: &[u8], salt: &[u8], iterations: u32) -> Vec<u8> {
    let alg = match m {
        Mechanism::Sha256 => pbkdf2::PBKDF2_HMAC_SHA256,
        Mechanism::Sha512 => pbkdf2::PBKDF2_HMAC_SHA512,
    };
    let mut out = vec![0u8; hash(m, b"").len()];
    pbkdf2::derive(
        alg,
        NonZeroU32::new(iterations.max(1)).expect("invariant: max(1) is non-zero"),
        salt,
        password,
        &mut out,
    );
    out
}

pub fn encode_name(s: &str) -> String {
    s.replace('=', "=3D").replace(',', "=2C")
}

/// Client side of SCRAM (for `vayu` commands, `vayu mcp` and `vayu bench`).
pub struct ScramClient {
    m: Mechanism,
    password: String,
    first_bare: String,
    cnonce: String,
    server_sig: Vec<u8>,
}

impl ScramClient {
    pub fn new(m: Mechanism, user: &str, password: &str) -> (ScramClient, Vec<u8>) {
        Self::with_nonce(m, user, password, &B64.encode(random(24)))
    }

    /// Log in with a delegation token: its id and base64 HMAC, with the `tokenauth=true`
    /// extension (Kafka ScramLoginModule tokenauth).
    pub fn new_token(m: Mechanism, token_id: &str, hmac_b64: &str) -> (ScramClient, Vec<u8>) {
        Self::with_nonce_ext(m, token_id, hmac_b64, &B64.encode(random(24)), ",tokenauth=true")
    }

    fn with_nonce(m: Mechanism, user: &str, password: &str, cnonce: &str) -> (ScramClient, Vec<u8>) {
        Self::with_nonce_ext(m, user, password, cnonce, "")
    }

    fn with_nonce_ext(m: Mechanism, user: &str, password: &str, cnonce: &str, ext: &str) -> (ScramClient, Vec<u8>) {
        let first_bare = format!("n={},r={cnonce}{ext}", encode_name(user));
        let msg = format!("n,,{first_bare}").into_bytes();
        (
            ScramClient {
                m,
                password: password.to_string(),
                first_bare,
                cnonce: cnonce.to_string(),
                server_sig: vec![],
            },
            msg,
        )
    }

    /// server-first in, client-final out.
    pub fn final_message(&mut self, server_first: &[u8]) -> Result<Vec<u8>, String> {
        let s = std::str::from_utf8(server_first).map_err(|_| "bad SCRAM server-first message")?;
        let get = |k: &str| {
            s.split(',').find_map(|f| f.strip_prefix(k)).ok_or_else(|| format!("SCRAM server-first lacks {k}"))
        };
        let nonce = get("r=")?;
        let salt = B64.decode(get("s=")?).map_err(|_| "bad SCRAM salt")?;
        let iterations: u32 = get("i=")?.parse().map_err(|_| "bad SCRAM iteration count")?;
        if !nonce.starts_with(&self.cnonce) || nonce.len() == self.cnonce.len() {
            return Err("SCRAM server nonce does not extend ours".into());
        }
        // A hostile server could ask for billions of rounds; Kafka's ceiling is 16384.
        if !(MIN_ITERATIONS..=MAX_ITERATIONS * 16).contains(&iterations) {
            return Err(format!("SCRAM iteration count {iterations} out of range"));
        }
        let salted = salted_password(self.m, self.password.as_bytes(), &salt, iterations);
        let without_proof = format!("c=biws,r={nonce}");
        let auth = format!("{},{s},{without_proof}", self.first_bare);
        let client_key = mac(self.m, &salted, b"Client Key");
        let sig = mac(self.m, &hash(self.m, &client_key), auth.as_bytes());
        self.server_sig = mac(self.m, &mac(self.m, &salted, b"Server Key"), auth.as_bytes());
        Ok(format!("{without_proof},p={}", B64.encode(xor(&client_key, &sig))).into_bytes())
    }

    /// server-final: must carry the signature only the real credential can produce.
    pub fn verify(&self, server_final: &[u8]) -> Result<(), String> {
        let s = String::from_utf8_lossy(server_final);
        if let Some(e) = s.strip_prefix("e=") {
            return Err(format!("SCRAM error from server: {e}"));
        }
        let v = s.split(',').next().and_then(|f| f.strip_prefix("v=")).and_then(|v| B64.decode(v).ok());
        if v.is_some_and(|v| ct_eq(&v, &self.server_sig)) {
            Ok(())
        } else {
            Err("SCRAM server signature mismatch (not the real broker?)".into())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// RFC 7677 section 3 example, as in Kafka's ScramFormatterTest.rfc7677Example.
    #[test]
    fn rfc7677_vector_client() {
        let s1 = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let c2 = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        let (mut cl, first) = ScramClient::with_nonce(Mechanism::Sha256, "user", "pencil", "rOprNGfwEbeRWgbNEkqO");
        assert_eq!(first, b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO");
        assert_eq!(cl.final_message(s1.as_bytes()).unwrap(), c2.as_bytes());
        cl.verify(b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=").unwrap();
        assert!(cl.verify(b"v=AAAA").is_err());
    }
}
