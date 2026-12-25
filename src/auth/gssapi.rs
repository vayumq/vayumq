// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! SASL GSSAPI (Kerberos V5, RFC 4752) on the broker side, through the system MIT krb5 library
//! (cargo feature `gssapi`). Follows Kafka's SaslServerAuthenticator.createSaslKerberosServer
//! (the service principal names the acceptor), SaslServerCallbackHandler.handleAuthorizeCallback
//! (the authenticated client name is the identity; a requested authorization ID is ignored) and
//! DefaultKafkaPrincipalBuilder.applyKerberosShortNamer (User:<short name>).
//! Only the "no security layer" option is offered, as Kafka's default javax.security.sasl.qop
//! "auth": Kafka frames its own traffic, TLS (SASL_SSL) protects it.

use std::ffi::CString;
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result, ensure};
use libgssapi::context::{SecurityContext, ServerCtx};
use libgssapi::credential::Cred;

use super::kerberos::{Name, ShortNamer};

pub const MECHANISM: &str = "GSSAPI";
/// RFC 4752 section 3.1 security layer bit: none.
const NO_SECURITY_LAYER: u8 = 1;
/// Largest security-layer message the client may send; unused without a layer.
const MAX_BUFFER: u32 = 65536;

/// The broker's Kerberos identity and principal mapping (Kafka: the JAAS keyTab and principal,
/// sasl.kerberos.principal.to.local.rules).
pub struct Kerberos {
    cred: Cred,
    principal: String,
    namer: ShortNamer,
}

impl Kerberos {
    /// `principal` e.g. kafka/broker1.example.com@EXAMPLE.COM: its realm is the default realm
    /// that the DEFAULT rule strips (Kafka uses krb5.conf default_realm, normally the same).
    pub fn new(keytab: &str, principal: &str, rules: &[String]) -> Result<Kerberos> {
        let name = Name::parse(principal)?;
        let realm = name.realm.context("--sasl-kerberos-principal needs a realm, e.g. kafka/host@EXAMPLE.COM")?;
        ensure!(!name.service.is_empty(), "--sasl-kerberos-principal has no service name");
        std::fs::File::open(keytab).with_context(|| format!("--sasl-kerberos-keytab {keytab}"))?;
        let namer = ShortNamer::new(realm, rules).context("--sasl-kerberos-principal-to-local-rules")?;
        Ok(Kerberos { cred: acceptor_cred(keytab)?, principal: principal.to_owned(), namer })
    }

    pub fn acceptor(self: &Arc<Self>) -> Acceptor {
        let ctx = Mutex::new(ServerCtx::new(Some(self.cred.clone())));
        Acceptor { ctx, krb: self.clone(), stage: Stage::Context }
    }
}

/// gss_acquire_cred_from with a keytab store (MIT krb5 1.11+): no process-wide KRB5_KTNAME.
/// No desired name: the service principal is checked once the context is established.
fn acceptor_cred(keytab: &str) -> Result<Cred> {
    use libgssapi_sys as sys;
    let key = c"keytab";
    let value = CString::new(keytab).context("keytab path")?;
    let mut element = sys::gss_key_value_element_desc { key: key.as_ptr(), value: value.as_ptr() };
    let store = sys::gss_key_value_set_desc { count: 1, elements: &mut element };
    let (mut minor, mut cred) = (0, std::ptr::null_mut());
    // SAFETY: every pointer outlives the call; on success `cred` is a new credential handle that
    // Cred owns and releases.
    let major = unsafe {
        sys::gss_acquire_cred_from(
            &mut minor,
            std::ptr::null_mut(),
            sys::_GSS_C_INDEFINITE,
            std::ptr::null_mut(),
            sys::GSS_C_ACCEPT as sys::gss_cred_usage_t,
            &store,
            &mut cred,
            std::ptr::null_mut(),
            std::ptr::null_mut(),
        )
    };
    let err = libgssapi::error::Error { major: libgssapi::error::MajorFlags::from_bits_retain(major), minor };
    ensure!(major == sys::GSS_S_COMPLETE, "cannot use keytab {keytab}: {err}");
    // SAFETY: a valid handle from gss_acquire_cred_from, owned from here on.
    Ok(unsafe { Cred::from_c(cred) })
}

enum Stage {
    /// gss_accept_sec_context until the context is established.
    Context,
    /// Context established and its last token sent: the client's (empty) reply comes next.
    Established,
    /// Security layer offer sent: the client's wrapped choice comes next.
    Offered,
}

pub enum Step {
    /// Send these bytes and wait for the next SaslAuthenticate.
    Reply(Vec<u8>),
    /// Logged in as this short name (User:<name>).
    Done(String),
}

/// One GSSAPI exchange (Java's GssKrb5Server role). Blocking: the replay cache is a file.
pub struct Acceptor {
    /// A GSS context is Send, not Sync; the Session holding this is shared across awaits.
    /// Only `get_mut` is used, which never locks.
    ctx: Mutex<ServerCtx>,
    krb: Arc<Kerberos>,
    stage: Stage,
}

impl Acceptor {
    /// One client token. Errors carry a GSS reason for the broker log, no secrets.
    pub fn step(&mut self, token: &[u8]) -> Result<Step, String> {
        let ctx = self.ctx.get_mut().unwrap_or_else(PoisonError::into_inner);
        match self.stage {
            Stage::Context => {
                let out = ctx.step(token, None).map_err(|e| format!("GSSAPI context: {e}"))?;
                if !ctx.is_complete() {
                    return Ok(Step::Reply(out.map(|b| b.to_vec()).unwrap_or_default()));
                }
                let target = ctx.target_name().and_then(|n| n.display_name()).map_err(|e| e.to_string())?;
                let target = String::from_utf8_lossy(&target);
                if target != self.krb.principal {
                    return Err(format!("ticket is for {target}, not this broker"));
                }
                match out {
                    // Mutual authentication: the client checks this token, then replies empty.
                    Some(out) if !out.is_empty() => {
                        self.stage = Stage::Established;
                        Ok(Step::Reply(out.to_vec()))
                    }
                    _ => self.offer(),
                }
            }
            Stage::Established => self.offer(),
            Stage::Offered => {
                let msg = ctx.unwrap(token).map_err(|e| format!("GSSAPI unwrap: {e}"))?;
                // [layer, max size (3 bytes), authorization ID]: only "none" was offered.
                if msg.len() < 4 || msg[0] != NO_SECURITY_LAYER {
                    return Err("client chose a security layer that was not offered".into());
                }
                let peer = ctx.source_name().and_then(|n| n.display_name()).map_err(|e| e.to_string())?;
                let peer = String::from_utf8_lossy(&peer);
                let name = Name::parse(&peer).map_err(|e| e.to_string())?;
                self.krb.namer.short_name(&name).map(Step::Done).map_err(|e| format!("{peer}: {e}"))
            }
        }
    }

    /// RFC 4752 3.1: the supported layers and max buffer, wrapped without confidentiality.
    fn offer(&mut self) -> Result<Step, String> {
        let mut offer = MAX_BUFFER.to_be_bytes();
        offer[0] = NO_SECURITY_LAYER;
        let ctx = self.ctx.get_mut().unwrap_or_else(PoisonError::into_inner);
        let wrapped = ctx.wrap(false, &offer).map_err(|e| format!("GSSAPI wrap: {e}"))?;
        self.stage = Stage::Offered;
        Ok(Step::Reply(wrapped.to_vec()))
    }
}
