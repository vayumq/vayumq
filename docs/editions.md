# Community and Enterprise

VayuMQ comes as two programs built from the same code.

| | `vayu` — VayuMQ Community | `vayu-enterprise` — VayuMQ Enterprise |
|---|---|---|
| Licence | AGPL-3.0, free | Commercial, with a licence file from the customer portal |
| Limits | None: no keys, no node or core limits, no trial that ends | As many brokers as the licence covers |
| Broker | Everything in this repository | The same broker, plus the features below |
| Encryption at rest (AES-256-GCM, also in tiered storage) | | ✓ |
| Leader pinning to racks or zones | | ✓ |
| Broker-side schema validation | | ✓ |
| Apache Iceberg tables from topics (raw or typed Avro columns) | | ✓ |
| Enterprise console: single sign-on (OIDC), roles, approvals, activity log, alerts | | ✓ |
| Support | Community (GitHub, Discord) | Commercial support |

How to tell them apart: `vayu --version` prints `VayuMQ Community <version>`, `vayu-enterprise
--version` prints `VayuMQ Enterprise <version>`. The startup banner and the admin API
(`/v1/overview`: `edition`, `licence`) say the same.

Enterprise never takes anything away. If its licence ends or is missing, everything that exists
keeps working, encrypted topics included; only turning a feature on for a topic needs a valid
licence. It needs no network: the licence is a file checked on the machine.

Every broker of a cluster runs the same program. Moving to Enterprise is a rolling restart onto
`vayu-enterprise` on the same data. Once a topic is encrypted, `vayu` refuses to start on that data,
since it can't read it.

The split between the two is described in [DESIGN.md](../DESIGN.md#community-and-enterprise).
Builds with extra features use the extension points in `src/ext.rs`.
