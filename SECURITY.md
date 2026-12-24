# Security policy

## Supported versions

VayuMQ is pre-1.0. Security fixes land on `main` and ship in the next release; older
releases are not patched. Please upgrade to the latest release.

| Version | Supported |
|---|---|
| latest release / `main` | yes |
| anything older | no |

## Reporting a vulnerability

**Please do not open a public issue, pull request or discussion for a security problem.**

- Use GitHub private vulnerability reporting: the repository's **Security** tab, then
  **[Report a vulnerability](https://github.com/vayumq/vayumq/security/advisories/new)**. Only the
  maintainers see it until a fix is out.

Include what you can: the version or commit, how VayuMQ was started (flags, listeners, TLS/SASL,
admin API, Schema Registry, HTTP Proxy or `vayu mcp`), steps to reproduce or a proof of concept, and the impact you see.
A partial report is still welcome.

## What happens next

- We acknowledge your report within **3 working days**.
- We confirm the problem, agree on a fix and a disclosure date with you, and aim to release a
  fix within **90 days** (much sooner for anything that loses data or bypasses authentication).
- We credit you in the release notes and the advisory, unless you prefer not to be named.

## Scope notes

The defaults are for a trusted network: with no `--listen` security settings the broker accepts
PLAINTEXT connections without authentication, like Apache Kafka®. For anything reachable from an
untrusted network enable TLS, SASL and ACLs (see the security guide). Reports that only show
that an unauthenticated default listener is unauthenticated are not vulnerabilities, but
anything that gets past an *enabled* control (TLS, SASL, ACLs, admin API login, MCP read-only mode,
data masking) is, as is any way to crash the broker or lose acknowledged data from the network.
