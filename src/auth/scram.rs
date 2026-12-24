// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! SASL/PLAIN (RFC 4616) and SASL/SCRAM-SHA-256/512 (RFC 5802, RFC 7677), both sides.
//!
//! Mirrors Kafka's `ScramFormatter`, `ScramMessages`, `ScramSaslServer` and `PlainSaslServer`
//! (clients/src/main/java/org/apache/kafka/common/security/{scram,plain}/internals/), and the
//! PLAIN parsing rules of Iggy's `core/kafka_wire/src/sasl.rs` (Apache-2.0). Credentials are
//! only ever stored as SCRAM (salt, StoredKey, ServerKey, iterations); PLAIN logins are checked
//! by deriving StoredKey from the offered password, so no password is ever kept. The client side
//! and the primitives both sides share live in the vayumq-client crate.

use std::sync::OnceLock;

use base64::Engine;
use base64::engine::general_purpose::STANDARD as B64;
use serde::{Deserialize, Serialize};
#[cfg(test)]
pub use vayumq_client::scram::ScramClient;
pub use vayumq_client::scram::{MAX_ITERATIONS, MIN_ITERATIONS, Mechanism, ct_eq, random, salted_password};
use vayumq_client::scram::{hash, mac, xor};

mod b64 {
    use super::*;
    pub fn serialize<S: serde::Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        s.serialize_str(&B64.encode(v))
    }
    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let s = String::deserialize(d)?;
        B64.decode(s).map_err(serde::de::Error::custom)
    }
}

/// What the server keeps per user and mechanism (Kafka ScramCredential).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Credential {
    #[serde(with = "b64")]
    pub salt: Vec<u8>,
    #[serde(with = "b64")]
    pub stored_key: Vec<u8>,
    #[serde(with = "b64")]
    pub server_key: Vec<u8>,
    pub iterations: u32,
}

/// Keys stay out of logs and panic messages.
impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "Credential {{ iterations: {}, .. }}", self.iterations)
    }
}

/// ScramFormatter.generateCredential(salt, saltedPassword, iterations).
pub fn credential_from_salted(m: Mechanism, salt: &[u8], salted: &[u8], iterations: u32) -> Credential {
    Credential {
        salt: salt.to_vec(),
        stored_key: hash(m, &mac(m, salted, b"Client Key")),
        server_key: mac(m, salted, b"Server Key"),
        iterations,
    }
}

pub fn new_credential(m: Mechanism, password: &str, iterations: u32) -> Credential {
    let salt = random(32);
    credential_from_salted(m, &salt, &salted_password(m, password.as_bytes(), &salt, iterations), iterations)
}

/// PLAIN check against a SCRAM credential: derive StoredKey from the password and compare.
pub fn verify_password(m: Mechanism, c: &Credential, password: &str) -> bool {
    let salted = salted_password(m, password.as_bytes(), &c.salt, c.iterations);
    ct_eq(&hash(m, &mac(m, &salted, b"Client Key")), &c.stored_key)
}

/// A stand-in credential for unknown users, stable per name within this process, so a probe
/// can't tell "no such user" from "wrong password" (Kafka ScramSaslServer.unknownUserCredential).
pub fn unknown_user_credential(m: Mechanism, user: &str) -> Credential {
    static KEY: OnceLock<Vec<u8>> = OnceLock::new();
    let k = mac(m, KEY.get_or_init(|| random(32)), user.as_bytes());
    Credential {
        salt: k[..16].to_vec(),
        stored_key: hash(m, &mac(m, &k, b"stored-key")),
        server_key: mac(m, &k, b"server-key"),
        iterations: MIN_ITERATIONS,
    }
}

/// Parses PLAIN `authzid NUL authcid NUL passwd`: exactly three fields, non-empty user and
/// password, authzid empty or equal to the user (PlainSaslServer.extractTokens / Iggy parse_plain).
pub fn parse_plain(b: &[u8]) -> Option<(String, String)> {
    let s = std::str::from_utf8(b).ok()?;
    let mut it = s.split('\0');
    let (Some(authz), Some(user), Some(pass), None) = (it.next(), it.next(), it.next(), it.next()) else { return None };
    if user.is_empty() || pass.is_empty() || (!authz.is_empty() && authz != user) {
        return None;
    }
    Some((user.to_string(), pass.to_string()))
}

/// SCRAM saslname decoding: `=2C` is `,`, `=3D` is `=`, any other `=` is invalid (ScramFormatter.username).
pub fn decode_name(s: &str) -> Option<String> {
    let u = s.replace("=2C", ",");
    if u.replace("=3D", "").contains('=') {
        return None;
    }
    Some(u.replace("=3D", "="))
}

fn printable(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|c| (0x21..=0x7e).contains(&c) && c != b',')
}

/// Server state between client-first and client-final.
pub struct ScramPending {
    m: Mechanism,
    user: String,
    known: bool,
    cred: Credential,
    gs2: String,
    client_first_bare: String,
    server_first: String,
    nonce: String,
    /// The client asked for delegation token authentication (`tokenauth=true` extension).
    pub token: bool,
}

/// Handles client-first: returns server-first and the state for the final step.
/// `lookup(name, token)` returns the credential of the user (or, with `token`, the delegation
/// token id) for this mechanism.
pub fn server_first(
    m: Mechanism,
    msg: &[u8],
    lookup: impl Fn(&str, bool) -> Option<Credential>,
) -> Result<(Vec<u8>, ScramPending), &'static str> {
    server_first_with(m, msg, lookup, &B64.encode(random(24)))
}

fn server_first_with(
    m: Mechanism,
    msg: &[u8],
    lookup: impl Fn(&str, bool) -> Option<Credential>,
    server_nonce: &str,
) -> Result<(Vec<u8>, ScramPending), &'static str> {
    const BAD: &str = "Invalid SCRAM client first message";
    let s = std::str::from_utf8(msg).map_err(|_| BAD)?;
    // gs2-header: only "n" (no channel binding), as Kafka's ClientFirstMessage.
    let rest = s.strip_prefix("n,").ok_or(BAD)?;
    let (authz, bare) = rest.split_once(',').ok_or(BAD)?;
    let gs2 = format!("n,{authz},");
    // Optional reserved "m=..." extension before the user name: ignored, like Kafka.
    let bare_fields = bare.strip_prefix("m=").map_or(Some(bare), |r| r.split_once(',').map(|x| x.1)).ok_or(BAD)?;
    let mut f = bare_fields.split(',');
    let name = f.next().and_then(|x| x.strip_prefix("n=")).ok_or(BAD)?;
    let cnonce = f.next().and_then(|x| x.strip_prefix("r=")).filter(|n| printable(n)).ok_or(BAD)?;
    let user = decode_name(name).filter(|u| !u.is_empty()).ok_or(BAD)?;
    // ScramExtensions after the nonce; only tokenauth is used (Boolean.parseBoolean), others ignored.
    let token = f.any(|x| x.split_once('=').is_some_and(|(k, v)| k == "tokenauth" && v.eq_ignore_ascii_case("true")));
    if !authz.is_empty() && authz.strip_prefix("a=").and_then(decode_name).as_deref() != Some(user.as_str()) {
        return Err("Authentication failed: Client requested an authorization id that is different from username");
    }
    let (cred, known) = match lookup(&user, token) {
        Some(c) => (c, true),
        None => (unknown_user_credential(m, &user), false),
    };
    let nonce = format!("{cnonce}{server_nonce}");
    let server_first = format!("r={nonce},s={},i={}", B64.encode(&cred.salt), cred.iterations);
    let reply = server_first.clone().into_bytes();
    Ok((
        reply,
        ScramPending { m, user, known, cred, gs2, client_first_bare: bare.to_string(), server_first, nonce, token },
    ))
}

/// Handles client-final: verifies the proof and returns (user, server-final).
pub fn server_final(p: ScramPending, msg: &[u8]) -> Result<(String, Vec<u8>), &'static str> {
    const BAD: &str = "Invalid SCRAM client final message";
    let s = std::str::from_utf8(msg).map_err(|_| BAD)?;
    let (without_proof, proof) = s.rsplit_once(",p=").ok_or(BAD)?;
    let mut f = without_proof.split(',');
    let cb = f.next().and_then(|x| x.strip_prefix("c=")).ok_or(BAD)?;
    let nonce = f.next().and_then(|x| x.strip_prefix("r=")).ok_or(BAD)?;
    if B64.decode(cb).ok().as_deref() != Some(p.gs2.as_bytes()) {
        return Err(BAD);
    }
    if nonce != p.nonce {
        return Err("Invalid client nonce in the final client message.");
    }
    let proof = B64.decode(proof).map_err(|_| BAD)?;
    let auth = format!("{},{},{}", p.client_first_bare, p.server_first, without_proof);
    let sig = mac(p.m, &p.cred.stored_key, auth.as_bytes());
    let ok = proof.len() == sig.len() && ct_eq(&hash(p.m, &xor(&proof, &sig)), &p.cred.stored_key);
    if !ok || !p.known {
        return Err("Invalid user credentials");
    }
    let server_sig = mac(p.m, &p.cred.server_key, auth.as_bytes());
    Ok((p.user, format!("v={}", B64.encode(server_sig)).into_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vayumq_client::scram::encode_name;

    /// RFC 7677 section 3 example, as in Kafka's ScramFormatterTest.rfc7677Example
    /// (the client side is tested in vayumq-client).
    #[test]
    fn rfc7677_vector_server() {
        let c1 = "n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
        let s1 = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let c2 = "c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        let s2 = "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=";
        let m = Mechanism::Sha256;
        let salt = B64.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let cred = credential_from_salted(m, &salt, &salted_password(m, b"pencil", &salt, 4096), 4096);

        // Server: same server-first, accepts the proof, same server-final.
        let (reply, p) = server_first_with(
            m,
            c1.as_bytes(),
            |u, _| (u == "user").then(|| cred.clone()),
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap();
        assert_eq!(reply, s1.as_bytes());
        assert_eq!(server_final(p, c2.as_bytes()).unwrap(), ("user".to_string(), s2.as_bytes().to_vec()));

        // Wrong password, wrong nonce, unknown user, tampered channel binding: rejected.
        let bad = new_credential(m, "other", 4096);
        let (_, p) = server_first_with(
            m,
            c1.as_bytes(),
            |_, _| Some(Credential { salt: salt.clone(), ..bad.clone() }),
            "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
        )
        .unwrap();
        assert!(server_final(p, c2.as_bytes()).is_err());
        let (_, p) = server_first_with(m, c1.as_bytes(), |_, _| Some(cred.clone()), "X").unwrap();
        assert!(server_final(p, c2.as_bytes()).is_err());
        let (r, p) = server_first_with(m, c1.as_bytes(), |_, _| None, "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0").unwrap();
        assert!(String::from_utf8(r).unwrap().contains(",i=4096"));
        assert!(server_final(p, c2.as_bytes()).is_err());
        let (_, p) =
            server_first_with(m, c1.as_bytes(), |_, _| Some(cred.clone()), "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0").unwrap();
        assert!(server_final(p, c2.replace("c=biws", "c=eSws").as_bytes()).is_err());
    }

    #[test]
    fn sha512_roundtrip_and_plain_check() {
        let m = Mechanism::Sha512;
        let cred = new_credential(m, "s3cret", 4096);
        assert_eq!(cred.stored_key.len(), 64);
        assert!(verify_password(m, &cred, "s3cret"));
        assert!(!verify_password(m, &cred, "s3cre"));
        let (mut cl, first) = ScramClient::new(m, "al,i=ce", "s3cret");
        let (sf, p) = server_first(m, &first, |u, _| (u == "al,i=ce").then(|| cred.clone())).unwrap();
        let cf = cl.final_message(&sf).unwrap();
        let (user, fin) = server_final(p, &cf).unwrap();
        assert_eq!(user, "al,i=ce");
        cl.verify(&fin).unwrap();
        // Unknown users get a stable fake salt (no enumeration by salt changes).
        assert_eq!(unknown_user_credential(m, "x"), unknown_user_credential(m, "x"));
        // authzid must match the user.
        assert!(server_first(m, b"n,a=bob,n=alice,r=abc", |_, _| None).is_err());
        assert!(server_first(m, b"n,a=alice,n=alice,r=abc", |_, _| None).is_ok());
        // Channel binding ("p=") is not supported; garbage is rejected.
        for bad in [&b"p=tls-unique,,n=a,r=b"[..], b"n,,n=,r=b", b"n,,n=a", b"n,,n=a,r=", b"\xff", b""] {
            assert!(server_first(m, bad, |_, _| None).is_err(), "{bad:?}");
        }
    }

    /// Kafka ScramFormatterTest.saslName.
    #[test]
    fn sasl_name_encoding() {
        for u in ["user1", "123", "1,2", "user=A", "user==B", "user,1", "user 1", ",", "=", ",=", "=="] {
            let n = encode_name(u);
            assert!(!n.contains(','));
            assert!(!n.replace("=2C", "").replace("=3D", "").contains('='));
            assert_eq!(decode_name(&n).as_deref(), Some(u));
        }
        assert_eq!(decode_name("a=b"), None);
    }

    /// PlainSaslServerTest / Iggy parse_plain cases.
    #[test]
    fn plain_parsing() {
        assert_eq!(parse_plain(b"\0alice\0s3cret"), Some(("alice".into(), "s3cret".into())));
        assert_eq!(parse_plain(b"alice\0alice\0s3cret"), Some(("alice".into(), "s3cret".into())));
        assert_eq!(parse_plain(b"root\0alice\0s3cret"), None);
        assert_eq!(parse_plain(b"\0alice\0s3c\0ret"), None);
        assert_eq!(parse_plain(b"\0\0s3cret"), None);
        assert_eq!(parse_plain(b"\0alice\0"), None);
        assert_eq!(parse_plain(b"alice"), None);
        assert_eq!(parse_plain(b"\0al\xffice\0pw"), None);
    }

    /// Kafka ScramSaslServer with `tokenauth=true`: the extension after the nonce selects the
    /// token lookup and is part of the signed client-first-bare.
    #[test]
    fn token_auth_extension() {
        let m = Mechanism::Sha256;
        let cred = new_credential(m, "hmac-b64", 4096);
        let (mut cl, first) = ScramClient::new_token(m, "token-id", "hmac-b64");
        assert!(String::from_utf8_lossy(&first).ends_with(",tokenauth=true"));
        let (sf, p) = server_first(m, &first, |u, token| (u == "token-id" && token).then(|| cred.clone())).unwrap();
        assert!(p.token);
        let (id, fin) = server_final(p, &cl.final_message(&sf).unwrap()).unwrap();
        assert_eq!(id, "token-id");
        cl.verify(&fin).unwrap();
        let (_, p) = server_first(m, b"n,,n=u,r=abc,tokenauth=false,x=1", |_, t| (!t).then(|| cred.clone())).unwrap();
        assert!(!p.token && p.known);
    }
}
