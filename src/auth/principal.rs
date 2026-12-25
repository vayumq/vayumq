// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Kafka's SslPrincipalMapper (Apache-2.0). Compile both the expression and the
//! replacement at startup. A failed match must never fall back to anonymous.

use anyhow::{Context, Result, bail, ensure};
use regex_automata::{PatternID, meta::Regex, util::captures::Captures};

#[derive(Clone)]
pub struct Mapper(Vec<Rule>);

#[derive(Clone)]
enum Rule {
    Default,
    Map(Regex, Vec<Piece>, Option<char>),
}

#[derive(Clone)]
pub(super) enum Piece {
    Text(String),
    Group(usize),
}

impl Default for Mapper {
    fn default() -> Self {
        Self(vec![Rule::Default])
    }
}

// Commas (even ", DEFAULT, ") belong to the pattern or replacement until
// the second unescaped slash. Preserve whitespace and escapes in both.
fn field<'a>(rest: &mut &'a str) -> Result<&'a str> {
    let mut chars = rest.char_indices();
    while let Some((i, c)) = chars.next() {
        match c {
            '\\' => {
                chars.next();
            }
            '/' => {
                let field = &rest[..i];
                *rest = &rest[i + 1..];
                return Ok(field);
            }
            _ => {}
        }
    }
    bail!("missing / delimiter")
}

type Fields<'a> = (&'a str, &'a str, Option<char>);

fn split_rules(input: &str) -> Result<Vec<Option<Fields<'_>>>> {
    let mut rules = Vec::new();
    for mut line in input.lines() {
        loop {
            line = line.trim_start_matches(|c: char| c == ',' || c.is_whitespace());
            if line.is_empty() {
                break;
            }
            if let Some(rest) = line.strip_prefix("DEFAULT") {
                rules.push(None);
                line = rest;
            } else {
                line =
                    line.strip_prefix("RULE:").with_context(|| format!("expected RULE: or DEFAULT near {line:?}"))?;
                let pattern = field(&mut line).context("invalid rule pattern")?;
                let replacement = field(&mut line).context("invalid rule replacement")?;
                let case = line.chars().next().filter(|c| matches!(c, 'L' | 'U'));
                if case.is_some() {
                    line = &line[1..];
                }
                rules.push(Some((pattern, replacement, case)));
            }
            line = line.trim_start();
            ensure!(line.is_empty() || line.starts_with(','), "unexpected rule suffix {line:?}");
        }
    }
    Ok(rules)
}

// Matcher.appendReplacement and SslPrincipalMapper.escapeLiteralBackReferences.
// $123 takes the longest valid group prefix. An out-of-range first digit
// with capturing groups present is literal. Backslash quotes the next character.
pub(super) fn replacement(re: &Regex, value: &str) -> Result<Vec<Piece>> {
    let groups = re.group_info();
    let count = groups.group_len(PatternID::ZERO);
    let mut parts = vec![];
    let mut literal = String::new();
    let mut chars = value.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\\' => literal.push(chars.next().context("dangling replacement escape")?),
            '$' => {
                let group = if chars.next_if_eq(&'{').is_some() {
                    let mut name = String::new();
                    loop {
                        let c = chars.next().context("missing } in group reference")?;
                        if c == '}' {
                            break;
                        }
                        name.push(c);
                    }
                    groups.to_index(PatternID::ZERO, &name).with_context(|| format!("unknown group {name:?}"))?
                } else {
                    let first = chars.next().filter(char::is_ascii_digit).context("expected a group after $")?;
                    let mut n = first as usize - '0' as usize;
                    if n >= count {
                        ensure!(count > 1, "no capturing group ${first}");
                        literal.extend(['$', first]);
                        continue;
                    }
                    while let Some(d) = chars.peek().and_then(|c| c.to_digit(10)) {
                        let next = n * 10 + d as usize;
                        if next >= count {
                            break;
                        }
                        chars.next();
                        n = next;
                    }
                    n
                };
                if !literal.is_empty() {
                    parts.push(Piece::Text(std::mem::take(&mut literal)));
                }
                parts.push(Piece::Group(group));
            }
            _ => literal.push(c),
        }
    }
    if !literal.is_empty() {
        parts.push(Piece::Text(literal));
    }
    Ok(parts)
}

/// Matcher.appendReplacement: the replacement with the groups of `caps` (a match in `hay`) filled in.
pub(super) fn expand(parts: &[Piece], caps: &Captures, hay: &str, out: &mut String) {
    for part in parts {
        match part {
            Piece::Text(s) => out.push_str(s),
            Piece::Group(i) => {
                if let Some(span) = caps.get_group(*i) {
                    out.push_str(&hay[span.range()]);
                }
            }
        }
    }
}

// java.util.regex.Pattern uses ASCII predefined classes by default. Keep
// Unicode enabled for the rest of the pattern, including dots and literals.
pub(super) fn pattern_classes(pattern: &str) -> String {
    let mut chars = pattern.chars();
    let mut out = String::new();
    while let Some(c) = chars.next() {
        if c != '\\' {
            out.push(c);
            continue;
        }
        match chars.next() {
            Some('w') => out.push_str("[a-zA-Z_0-9]"),
            Some('W') => out.push_str("[^a-zA-Z_0-9]"),
            Some('d') => out.push_str("[0-9]"),
            Some('D') => out.push_str("[^0-9]"),
            Some('s') => out.push_str(r"[\x09-\x0d ]"),
            Some('S') => out.push_str(r"[^\x09-\x0d ]"),
            Some(other) => out.extend(['\\', other]),
            None => out.push('\\'),
        }
    }
    out
}

impl Mapper {
    pub fn parse(input: &str) -> Result<Self> {
        let mut rules = vec![];
        for rule in split_rules(input)? {
            let Some((pattern, value, case)) = rule else {
                rules.push(Rule::Default);
                continue;
            };
            let expr = pattern_classes(pattern);
            // Reject unmatched parentheses before adding the anchoring group.
            Regex::new(&expr).with_context(|| format!("invalid pattern {pattern:?}"))?;
            // Matcher.matches() anchors the whole alternation, including lazy groups.
            // Limit: regex-automata doesn't implement Java lookaround or pattern backreferences.
            let re = Regex::new(&format!(r"\A(?:{expr})\z")).with_context(|| format!("invalid pattern {pattern:?}"))?;
            let parts = replacement(&re, value).with_context(|| format!("invalid replacement {value:?}"))?;
            rules.push(Rule::Map(re, parts, case));
        }
        Ok(Self(rules))
    }

    fn name(&self, dn: &str) -> Result<String> {
        for rule in &self.0 {
            let Rule::Map(re, parts, case) = rule else { return Ok(dn.to_owned()) };
            let mut caps = re.create_captures();
            re.captures(dn, &mut caps);
            if !caps.is_match() {
                continue;
            }
            let mut out = String::new();
            expand(parts, &caps, dn, &mut out);
            return Ok(match case {
                Some('L') => out.to_lowercase(),
                Some('U') => out.to_uppercase(),
                _ => out,
            });
        }
        bail!("no ssl.principal.mapping.rules match the client certificate subject")
    }

    pub fn principal(&self, certificate: &[u8]) -> Result<String> {
        let dn = super::tls::subject_dn(certificate).context("no client certificate subject")?;
        Ok(format!("User:{}", self.name(&dn)?))
    }
}

#[cfg(test)]
mod tests {
    //! Apache Kafka SslPrincipalMapperTest (Apache-2.0).
    use super::*;

    #[test]
    fn valid_and_invalid_rules() {
        for rules in [
            "DEFAULT",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/$1/",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/$1/L, DEFAULT",
            "RULE:^CN=(.*?),OU=(.*?),O=(.*?),L=(.*?),ST=(.*?),C=(.*?)$/$1@$2/",
            "RULE:^.*[Cc][Nn]=([a-zA-Z0-9.]*).*$/$1/L",
            "RULE:^cn=(.?),ou=(.?),dc=(.?),dc=(.?)$/$1@$2/U",
            "RULE:^CN=([^,ADEFLTU,]+)(,.*|$)/$1/",
            "RULE:^CN=([^,DEFAULT,]+)(,.*|$)/$1/",
        ] {
            assert!(Mapper::parse(rules).is_ok(), "{rules}");
        }
        for rules in [
            "default",
            "DEFAUL",
            "DEFAULT/L",
            "DEFAULT/U",
            "RULE:CN=(.*?),OU=ServiceUsers.*/$1",
            "rule:^CN=(.*?),OU=ServiceUsers.*$/$1/",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/$1/L/U",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/L",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/U",
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/LU",
            "RULE:[/$1/",
            "RULE:foo/bar/X",
            "RULE:(.*)/${oops/",
            "RULE:abc/$/",
            "RULE:CN=a)|(?:b/name/",
        ] {
            assert!(Mapper::parse(rules).is_err(), "{rules}");
        }
    }

    #[test]
    fn rules_splitting() {
        for (expected, rules) in [
            ("[]", ""),
            ("[DEFAULT]", "DEFAULT"),
            ("[RULE:/]", "RULE://"),
            ("[RULE:/.*]", "RULE:/.*/"),
            ("[RULE:/.*/L]", "RULE:/.*/L"),
            ("[RULE:/, DEFAULT]", "RULE://,DEFAULT"),
            ("[RULE:/, DEFAULT]", "  RULE:// ,  DEFAULT  "),
            ("[RULE:   /     , DEFAULT]", "  RULE:   /     / ,  DEFAULT  "),
            ("[RULE:  /     /U, DEFAULT]", "  RULE:  /     /U   ,DEFAULT  "),
            (
                "[RULE:([A-Z]*)/$1/U, RULE:([a-z]+)/$1, DEFAULT]",
                "  RULE:([A-Z]*)/$1/U   ,RULE:([a-z]+)/$1/,   DEFAULT  ",
            ),
            ("[]", ",   , , ,      , , ,   "),
            ("[RULE:/, DEFAULT]", ",,RULE://,,,DEFAULT,,"),
            ("[RULE: /   , DEFAULT]", ",  , RULE: /   /    ,,,   DEFAULT, ,   "),
            ("[RULE:   /  /U, DEFAULT]", "     ,  , RULE:   /  /U    ,,  ,DEFAULT, ,"),
            ("[RULE:\\/\\\\\\(\\)\\n\\t/\\/\\/]", "RULE:\\/\\\\\\(\\)\\n\\t/\\/\\//"),
            ("[RULE:\\**\\/+/*/L, RULE:\\/*\\**/**]", "RULE:\\**\\/+/*/L,RULE:\\/*\\**/**/"),
            (
                "[RULE:,RULE:,/,RULE:,\\//U, RULE:,/RULE:,, RULE:,RULE:,/L,RULE:,/L, RULE:, DEFAULT, /DEFAULT, DEFAULT]",
                "RULE:,RULE:,/,RULE:,\\//U,RULE:,/RULE:,/,RULE:,RULE:,/L,RULE:,/L,RULE:, DEFAULT, /DEFAULT/,DEFAULT",
            ),
        ] {
            Mapper::parse(rules).unwrap();
            let got = split_rules(rules)
                .unwrap()
                .into_iter()
                .map(|rule| match rule {
                    None => "DEFAULT".into(),
                    Some((p, r, None)) => format!("RULE:{p}/{r}"),
                    Some((p, r, Some(c))) => format!("RULE:{p}/{r}/{c}"),
                })
                .collect::<Vec<_>>()
                .join(", ");
            assert_eq!(format!("[{got}]"), expected);
        }
    }

    #[test]
    fn ssl_principal_mapper() {
        let rules = [
            "RULE:^CN=(.*?),OU=ServiceUsers.*$/$1/L",
            "RULE:^CN=(.*?),OU=(.*?),O=(.*?),L=(.*?),ST=(.*?),C=(.*?)$/$1@$2/L",
            "RULE:^cn=(.*?),ou=(.*?),dc=(.*?),dc=(.*?)$/$1@$2/U",
            "RULE:^.*[Cc][Nn]=([a-zA-Z0-9.]*).*$/$1/U",
            "DEFAULT",
        ]
        .join(", ");
        let mapper = Mapper::parse(&rules).unwrap();
        assert_eq!(mapper.name("CN=Duke,OU=ServiceUsers,O=Org,C=US").unwrap(), "duke");
        assert_eq!(mapper.name("CN=Duke,OU=SME,O=mycp,L=Fulton,ST=MD,C=US").unwrap(), "duke@sme");
        assert_eq!(mapper.name("cn=duke,ou=sme,dc=mycp,dc=com").unwrap(), "DUKE@SME");
        assert_eq!(mapper.name("cN=duke,OU=JavaSoft,O=Sun Microsystems").unwrap(), "DUKE");
        assert_eq!(mapper.name("OU=JavaSoft,O=Sun Microsystems,C=US").unwrap(), "OU=JavaSoft,O=Sun Microsystems,C=US");
    }

    #[test]
    fn full_match_and_replacement() {
        for (rules, dn, expected) in [
            ("RULE:^CN=((\\\\, *|\\w)+)(,.*|$)/$1/,DEFAULT", "CN=Tkac\\, Adam,OU=ITZ,DC=geodis,DC=cz", "Tkac\\, Adam"),
            ("RULE:CN=([^,]+),O=corp|CN=([^,]+),O=corp,C=US/$2/, DEFAULT", "CN=bob,O=corp,C=US", "bob"),
            ("RULE:CN=(.*?),OU=(.*?)/$1/, DEFAULT", "CN=bob,OU=eng", "bob"),
            ("RULE:(.*)/$1@EXAMPLE.COM/, DEFAULT", "CN=bob", "CN=bob@EXAMPLE.COM"),
            ("RULE:^.*[Cc][Nn]=([a-zA-Z0-9.]*).*$/$1/L, DEFAULT", "CN=_svc,OU=Eng,O=Corp", ""),
            ("RULE:CN=(.*)/$123@$4:$0:$01/", "CN=Bob", "Bob23@$4:CN=Bob:Bob"),
            (r"RULE:CN=(?<user>.*)/${user}\/\$1/", "CN=Bob", "Bob/$1"),
            ("RULE:CN=admin/root/\nRULE:CN=(.*)/$1/L", "CN=Bob", "bob"),
            (r"RULE:CN=(\w+)/$1/,DEFAULT", "CN=René", "CN=René"),
            (r"RULE:CN=([\w-]+)\s(\D+)/$2@$1/", "CN=org-1 René", "René@org-1"),
        ] {
            assert_eq!(Mapper::parse(rules).unwrap().name(dn).unwrap(), expected);
        }
        for rules in ["", "RULE:CN=bob/bob/"] {
            assert!(Mapper::parse(rules).unwrap().name("CN=bob,O=Acme").is_err());
        }
    }
}
