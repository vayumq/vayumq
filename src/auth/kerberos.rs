// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Kerberos principal names and sasl.kerberos.principal.to.local.rules: Kafka's KerberosName,
//! KerberosShortNamer and KerberosRule (Apache-2.0). Pure Rust, built with or without the
//! `gssapi` feature, so the rules are checked at startup either way.

use anyhow::{Context, Result, bail, ensure};
use regex_automata::meta::Regex;

use super::principal::{Piece, expand, pattern_classes, replacement};

/// KerberosName: `service[/host]@REALM`, or a simple name without a realm.
#[derive(Debug, PartialEq)]
pub struct Name<'a> {
    pub service: &'a str,
    pub host: Option<&'a str>,
    pub realm: Option<&'a str>,
}

impl<'a> Name<'a> {
    /// KerberosName.parse: NAME_PARSER `([^/@]*)(/([^/@]*))?@([^/@]*)` must match the whole name
    /// when it has an `@`; without one the whole string is a simple name.
    pub fn parse(s: &'a str) -> Result<Name<'a>> {
        let Some((left, realm)) = s.split_once('@') else {
            return Ok(Name { service: s, host: None, realm: None });
        };
        let (service, host) = match left.split_once('/') {
            Some((svc, host)) => (svc, Some(host)),
            None => (left, None),
        };
        ensure!(!realm.contains(['/', '@']) && !host.is_some_and(|h| h.contains('/')), "Malformed Kerberos name: {s}");
        Ok(Name { service, host, realm: Some(realm) })
    }
}

enum Rule {
    Default,
    Rule {
        components: usize,
        format: String,
        /// The `(regex)` part, anchored: Matcher.matches().
        matches: Option<Regex>,
        /// `s/from/to/[g]`.
        subst: Option<(Regex, Vec<Piece>, bool)>,
        lower: bool,
        upper: bool,
    },
}

/// KerberosShortNamer with its default realm (Kafka: krb5.conf default_realm).
pub struct ShortNamer {
    realm: String,
    rules: Vec<Rule>,
}

/// KerberosShortNamer.RULE_PARSER, matched against the whole rule.
const RULE_PARSER: &str =
    r"\A(?:(DEFAULT)|(?:RULE:\[(\d*):([^\]]*)\](?:\(([^)]*)\))?(?:s/([^/]*)/([^/]*)/(g)?)?/?(L|U)?))\z";

fn java_regex(pattern: &str, anchored: bool) -> Result<Regex> {
    let expr = pattern_classes(pattern);
    Regex::new(&expr).with_context(|| format!("invalid pattern {pattern:?}"))?;
    let expr = if anchored { format!(r"\A(?:{expr})\z") } else { expr };
    Regex::new(&expr).with_context(|| format!("invalid pattern {pattern:?}"))
}

impl ShortNamer {
    /// KerberosShortNamer.fromUnparsedRules / parseRules.
    pub fn new(realm: &str, rules: &[String]) -> Result<ShortNamer> {
        let parser = Regex::new(RULE_PARSER).expect("valid rule parser");
        let mut out = Vec::new();
        for rule in rules {
            let mut c = parser.create_captures();
            parser.captures(rule.as_str(), &mut c);
            ensure!(c.is_match(), "Invalid rule: {rule}");
            let g = |i| c.get_group(i).map(|s| &rule[s.range()]);
            if g(1).is_some() {
                out.push(Rule::Default);
                continue;
            }
            let components = g(2).unwrap_or_default().parse().with_context(|| format!("Invalid rule: {rule}"))?;
            let subst = match g(5) {
                Some(from) => {
                    let re = java_regex(from, false).with_context(|| format!("Invalid rule: {rule}"))?;
                    let to =
                        replacement(&re, g(6).unwrap_or_default()).with_context(|| format!("Invalid rule: {rule}"))?;
                    Some((re, to, g(7).is_some()))
                }
                None => None,
            };
            out.push(Rule::Rule {
                components,
                format: g(3).unwrap_or_default().to_owned(),
                matches: g(4)
                    .map(|m| java_regex(m, true))
                    .transpose()
                    .with_context(|| format!("Invalid rule: {rule}"))?,
                subst,
                lower: g(8) == Some("L"),
                upper: g(8) == Some("U"),
            });
        }
        Ok(ShortNamer { realm: realm.to_owned(), rules: out })
    }

    /// KerberosShortNamer.shortName: the first rule that applies wins; none is an error.
    pub fn short_name(&self, name: &Name) -> Result<String> {
        // Already simple (parse gives a host only with a realm).
        let Some(realm) = name.realm else { return Ok(name.service.to_owned()) };
        let mut params = vec![realm, name.service];
        params.extend(name.host);
        for rule in &self.rules {
            if let Some(s) = self.apply(rule, &params)? {
                return Ok(s);
            }
        }
        bail!("No rules apply to {}@{realm}", params[1..].join("/"))
    }

    /// KerberosRule.apply: `params` is [realm, component...].
    fn apply(&self, rule: &Rule, params: &[&str]) -> Result<Option<String>> {
        let (result, lower, upper) = match rule {
            Rule::Default => ((self.realm == params[0]).then(|| params[1].to_owned()), false, false),
            Rule::Rule { components, format, matches, subst, lower, upper } => {
                let mut result = None;
                if params.len() - 1 == *components {
                    let base = replace_parameters(format, params)?;
                    if matches.as_ref().is_none_or(|m| m.is_match(base.as_str())) {
                        result = Some(match subst {
                            None => base,
                            Some((from, to, all)) => replace_substitution(&base, from, to, *all),
                        });
                    }
                }
                (result, *lower, *upper)
            }
        };
        let Some(r) = result else { return Ok(None) };
        ensure!(!r.contains(['/', '@']), "Non-simple name {r} after auth_to_local rule");
        Ok(Some(if lower {
            r.to_lowercase()
        } else if upper {
            r.to_uppercase()
        } else {
            r
        }))
    }
}

/// KerberosRule.replaceParameters: `$n` becomes params[n]; other text is copied.
fn replace_parameters(format: &str, params: &[&str]) -> Result<String> {
    let mut out = String::new();
    let mut parts = format.split('$');
    out.push_str(parts.next().unwrap_or_default());
    for part in parts {
        let digits = part.len() - part.trim_start_matches(|c: char| c.is_ascii_digit()).len();
        let num: usize =
            part[..digits].parse().with_context(|| format!("bad format in username mapping in {format}"))?;
        let p = params.get(num).with_context(|| {
            format!("index {num} from {format} is outside of the valid range 0 to {}", params.len() - 1)
        })?;
        out.push_str(p);
        out.push_str(&part[digits..]);
    }
    Ok(out)
}

/// KerberosRule.replaceSubstitution: Matcher.replaceFirst / replaceAll.
fn replace_substitution(base: &str, from: &Regex, to: &[Piece], all: bool) -> String {
    let mut out = String::new();
    let mut last = 0;
    for caps in from.captures_iter(base) {
        let m = caps.get_match().expect("a match");
        out.push_str(&base[last..m.start()]);
        expand(to, &caps, base, &mut out);
        last = m.end();
        if !all {
            break;
        }
    }
    out.push_str(&base[last..]);
    out
}

#[cfg(test)]
mod tests {
    //! Apache Kafka KerberosNameTest (Apache-2.0).
    use super::*;

    fn namer(rules: &[&str]) -> Result<ShortNamer> {
        ShortNamer::new("REALM.COM", &rules.iter().map(|r| r.to_string()).collect::<Vec<_>>())
    }

    fn short(n: &ShortNamer, name: &str) -> String {
        n.short_name(&Name::parse(name).unwrap()).unwrap()
    }

    #[test]
    fn parse() {
        let n = namer(&[r"RULE:[1:$1](App\..*)s/App\.(.*)/$1/g", r"RULE:[2:$1](App\..*)s/App\.(.*)/$1/g", "DEFAULT"])
            .unwrap();
        let name = Name::parse("App.service-name/example.com@REALM.COM").unwrap();
        assert_eq!(name, Name { service: "App.service-name", host: Some("example.com"), realm: Some("REALM.COM") });
        assert_eq!(n.short_name(&name).unwrap(), "service-name");
        let name = Name::parse("App.service-name@REALM.COM").unwrap();
        assert_eq!(name, Name { service: "App.service-name", host: None, realm: Some("REALM.COM") });
        assert_eq!(n.short_name(&name).unwrap(), "service-name");
        let name = Name::parse("user/host@REALM.COM").unwrap();
        assert_eq!(name, Name { service: "user", host: Some("host"), realm: Some("REALM.COM") });
        assert_eq!(n.short_name(&name).unwrap(), "user");
    }

    #[test]
    fn to_lower_case() {
        let n = namer(&[
            "RULE:[1:$1]/L",
            "RULE:[2:$1](Test.*)s/ABC///L",
            "RULE:[2:$1](ABC.*)s/ABC/XYZ/g/L",
            r"RULE:[2:$1](App\..*)s/App\.(.*)/$1/g/L",
            "RULE:[2:$1]/L",
            "DEFAULT",
        ])
        .unwrap();
        assert_eq!(short(&n, "User@REALM.COM"), "user");
        assert_eq!(short(&n, "TestABC/host@FOO.COM"), "test");
        assert_eq!(short(&n, "ABC_User_ABC/host@FOO.COM"), "xyz_user_xyz");
        assert_eq!(short(&n, "App.SERVICE-name/example.com@REALM.COM"), "service-name");
        assert_eq!(short(&n, "User/root@REALM.COM"), "user");
    }

    #[test]
    fn to_upper_case() {
        let n = namer(&[
            "RULE:[1:$1]/U",
            "RULE:[2:$1](Test.*)s/ABC///U",
            "RULE:[2:$1](ABC.*)s/ABC/XYZ/g/U",
            r"RULE:[2:$1](App\..*)s/App\.(.*)/$1/g/U",
            "RULE:[2:$1]/U",
            "DEFAULT",
        ])
        .unwrap();
        assert_eq!(short(&n, "User@REALM.COM"), "USER");
        assert_eq!(short(&n, "TestABC/host@FOO.COM"), "TEST");
        assert_eq!(short(&n, "ABC_User_ABC/host@FOO.COM"), "XYZ_USER_XYZ");
        assert_eq!(short(&n, "App.SERVICE-name/example.com@REALM.COM"), "SERVICE-NAME");
        assert_eq!(short(&n, "User/root@REALM.COM"), "USER");
    }

    #[test]
    fn invalid_rules() {
        for r in [
            "default",
            "DEFAUL",
            "DEFAULT/L",
            "DEFAULT/g",
            "rule:[1:$1]",
            "rule:[1:$1]/L/U",
            "rule:[1:$1]/U/L",
            "rule:[1:$1]/LU",
            "RULE:[1:$1/L",
            "RULE:[1:$1]/l",
            "RULE:[2:$1](ABC.*)s/ABC/XYZ/L/g",
            // Not in KerberosNameTest: an empty component count fails Integer.parseInt.
            "RULE:[:$1]",
        ] {
            assert!(namer(&[r]).is_err(), "{r}");
        }
    }

    // Beyond KerberosNameTest: DEFAULT only strips the default realm, no rule is an error (never
    // a fallback to the full name), and the realm is $0.
    #[test]
    fn default_realm_and_errors() {
        let n = namer(&["DEFAULT"]).unwrap();
        assert_eq!(short(&n, "alice@REALM.COM"), "alice");
        assert_eq!(short(&n, "kafka/broker1@REALM.COM"), "kafka");
        assert!(n.short_name(&Name::parse("alice@OTHER.COM").unwrap()).is_err());
        assert_eq!(short(&n, "plain"), "plain");
        assert!(Name::parse("a/b/c@R").is_err() && Name::parse("a@b@c").is_err());
        let n = namer(&["RULE:[1:$1@$0](.*@OTHER\\.COM)s/@.*//", "RULE:[2:$1/$2]", "DEFAULT"]).unwrap();
        assert_eq!(short(&n, "bob@OTHER.COM"), "bob");
        // A rule producing a name with / or @ fails the login (NoMatchingRule).
        assert!(n.short_name(&Name::parse("svc/host@REALM.COM").unwrap()).is_err());
        assert!(namer(&["RULE:[1:$3]"]).unwrap().short_name(&Name::parse("a@R").unwrap()).is_err());
    }
}
