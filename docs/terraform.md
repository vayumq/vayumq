# Terraform

VayuMQ works with the community Terraform provider for Apache Kafka®,
[Mongey/kafka](https://registry.terraform.io/providers/Mongey/kafka/latest). Topics, ACLs, quotas
and SCRAM users are managed the same way as on Kafka. OpenTofu works the same.

Tested with OpenTofu 1.13.13 and provider 0.13.2, on one node without SASL, on one SASL/SCRAM
node, and on three nodes. `tests/terraform.sh` repeats the check.

## Example

Start a broker that enforces ACLs, with an admin user for Terraform:

```sh
VAYU_USER_PASSWORD=admin-pw vayu user add admin --data-dir ./data
vayu start --listen SASL_PLAINTEXT://0.0.0.0:9092 --data-dir ./data \
  --authorizer --super-users User:admin
```

`main.tf`:

```hcl
terraform {
  required_providers {
    kafka = {
      source  = "Mongey/kafka"
      version = "~> 0.13"
    }
  }
}

provider "kafka" {
  bootstrap_servers = ["localhost:9092"]
  tls_enabled       = false
  sasl_mechanism    = "scram-sha512"
  sasl_username     = "admin"
  sasl_password     = "admin-pw"
}

resource "kafka_topic" "orders" {
  name               = "orders"
  partitions         = 6
  replication_factor = 1 # 3 on a three-node cluster
  config = {
    "retention.ms"   = "604800000"
    "cleanup.policy" = "delete"
  }
}

resource "kafka_user_scram_credential" "app" {
  username        = "app"
  scram_mechanism = "SCRAM-SHA-512"
  password        = "app-pw"
}

resource "kafka_acl" "app_write" {
  resource_name       = kafka_topic.orders.name
  resource_type       = "Topic"
  acl_principal       = "User:app"
  acl_host            = "*"
  acl_operation       = "Write"
  acl_permission_type = "Allow"
}

resource "kafka_quota" "app" {
  entity_name = "app"
  entity_type = "user"
  config = {
    "producer_byte_rate" = "1048576"
  }
}
```

```sh
terraform init
terraform apply
terraform plan     # No changes.
```

Keep passwords out of `main.tf` in real use: the provider also reads `KAFKA_SASL_USERNAME`,
`KAFKA_SASL_PASSWORD` and `KAFKA_SASL_MECHANISM`.

## What was checked

Each of these was created, changed where the provider allows it, read back with no drift on the
next plan, and destroyed:

| Resource | Checked |
| --- | --- |
| `kafka_topic` | create, change config, remove a config key, add partitions, change replication factor (cluster), import, destroy |
| `kafka_acl` | literal and prefixed patterns, import, destroy |
| `kafka_quota` | `user`, `client-id` and `ip` entities, change and remove keys, destroy |
| `kafka_user_scram_credential` | SCRAM-SHA-512 and SCRAM-SHA-256, change password, import, destroy; the new user can log in |
| `data.kafka_topic`, `data.kafka_topics` | read |

A topic or ACL deleted outside Terraform shows up in the next plan and is created again on apply.

## Limits

- The provider uses TLS by default. Set `tls_enabled = false` for a plaintext listener.
- `kafka_acl` needs `--authorizer`. Without it the broker answers `Security features are
  disabled`, as Kafka does. On a listener without SASL, clients are `User:ANONYMOUS`, so add
  `--super-users User:ANONYMOUS` (or ACLs for it) to manage ACLs there.
- `kafka_quota` cannot be imported with provider 0.13.2 (`resource kafka_quota doesn't support
  import`). This is a provider limit. Apply the same quota instead; it overwrites the existing one.
- Fewer partitions, or a new name, makes the provider delete and recreate the topic, which
  deletes its data.
- On a cluster, topics created by VayuMQ 0.8.1 and earlier with replication factor 2 or more
  carry `min.insync.replicas=2` as a topic setting, so plan shows it as a change. Add
  `"min.insync.replicas" = "2"` to the topic's `config`, or apply once: the value stays 2 either
  way. Topics created by later releases do not have this.
