# CDC moved to VayuMQ Connect

Since 0.6 the broker no longer runs Postgres CDC. `vayu cdc` is gone; use
[VayuMQ Connect](https://github.com/vayumq/connect) (`vayu-connect`) instead. It works with any
Apache Kafka®-compatible cluster and writes the same events, keys, headers and topic names.

## Moving from `vayu cdc`

Don't run `vayu cdc remove`: it drops the replication slot, and the next start would take a new
snapshot.

1. Upgrade the brokers to 0.6. Connectors stop; their replication slots stay, and the broker
   logs `CDC now runs separately` if it finds any.
2. Write a `vayu-connect.toml` with the same `name`, `url`, `tables` and `topic_prefix` as each
   old connector (`vayu cdc list` on 0.5 shows them):

   ```toml
   [kafka]
   bootstrap = "localhost:9092"

   [[connector]]
   name = "shop"
   url = "postgres://cdc@db:5432/app"
   tables = ["public.orders"]
   ```

3. Start it with the same password setup (`PGPASSWORD`, `password_env` or `password_file`):

   ```sh
   vayu-connect run --config vayu-connect.toml
   ```

   On its first start it imports each connector's position from `__vayu_cdc_state` and
   continues where the broker stopped, without a new snapshot. Changes made in between are not
   lost: the slot kept them.

Consumers of the CDC topics should use `isolation.level=read_committed`. The full list of
differences is in vayu-connect's `docs/DESIGN.md`, section 6.

`__vayu_cdc_connectors` and `__vayu_cdc_state` stay readable. The broker refuses writes and
deletes on them so the import keeps working.
