# Security

Sections: [SSL principal mapping](#ssl-principal-mapping), [SASL/OAUTHBEARER](#sasloauthbearer), [ACLs](#acls), [Connection limits](#connection-limits),
[Audit events](#audit-events).

## SSL principal mapping

On an `SSL` listener, VayuMQ uses the verified client certificate's RFC 2253 subject DN
as the user name. Use `--ssl-principal-mapping-rules` or
`VAYUMQ_SSL_PRINCIPAL_MAPPING_RULES` to change it before ACL, super-user and user quota
checks. For example, this rule maps `CN=alice,OU=eng,O=Acme` to `User:alice`.

```sh
vayu start --listen SSL://0.0.0.0:9093 \
  --ssl-cert broker.pem --ssl-key broker.key --ssl-ca clients.pem \
  --ssl-client-auth required --ssl-principal-mapping-rules 'RULE:^CN=(.*?),OU=.*$/$1/L'
```

Quote the value so the shell leaves `$1` intact. Apache Kafka®'s `SslPrincipalMapper` tries entries
in order. Separate them with commas or newlines. Empty entries are ignored.

- `RULE:pattern/replacement/` matches the **whole** DN. Commas inside either field are
  data. Escape a slash as `\/`. In the replacement, `$0` means the full match, `$1`, `$2`
  and so on select captures, and `\$` quotes a dollar sign. Append `L` or `U` after the
  last slash to lowercase or uppercase the result.
- `DEFAULT` returns the unchanged DN. It is the default setting when no rules are configured.
  The first match wins, even if the resulting name is empty. Without a match the broker
  closes the connection before answering Kafka requests.
- Invalid rules fail startup. Patterns use the broker's Rust regex engine. Java-only
  features such as lookaround and backreferences inside the pattern are unsupported.
  Use a CA and rules that distinguish identities across all trusted organizations.

With `--ssl-client-auth requested`, a client without a certificate remains `User:ANONYMOUS`.
`SASL_SSL` gets its identity from SASL. Kafka's `SslChannelBuilder` also uses the mapper
for inter-broker SSL. VayuMQ therefore applies the same rules to mutual TLS on the
internal cluster port before checking `ClusterAction`. Include a rule for **every broker**
and grant the mapped names access before rolling out the change. For example,
`RULE:^CN=(node-[0-9]+)$/$1/,RULE:^CN=(.*?),OU=.*$/$1/L` maps `CN=node-2` to
`User:node-2`. A missing broker rule can prevent the quorum from forming.

## SASL/OAUTHBEARER

VayuMQ validates JWT access tokens on `SASL_SSL` and `SASL_PLAINTEXT` listeners. Use `SASL_SSL`
for deployed brokers so clients send their bearer tokens over TLS. Each broker in a cluster
needs the OAuth settings for its client listeners. [KIP-255](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/75968876/KIP-255%2BOAuth%2BAuthentication%2Bvia%2BSASL%2BOAUTHBEARER) · [KIP-768](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/186877575/KIP-768%2BExtend%2BSASL%2BOAUTHBEARER%2Bwith%2BSupport%2Bfor%2BOIDC)

## OIDC setup

Use the provider's JWKS URL, issuer, and audience for your Kafka cluster. The issuer and at
least one audience are required in signed mode. Issuer and audience values are matched exactly.

```sh
vayu start --listen SASL_SSL://0.0.0.0:9093 \
  --advertised-host broker.example.com \
  --ssl-cert broker-chain.pem --ssl-key broker-key.pem \
  --sasl-enabled-mechanisms OAUTHBEARER \
  --oauthbearer-jwks-url https://login.example.com/tenant/keys \
  --oauthbearer-expected-issuer https://login.example.com/tenant \
  --oauthbearer-expected-audience kafka-prod \
  --authorizer --super-users User:kafka-admin
```

Configure each Kafka client with `security.protocol=SASL_SSL` and `sasl.mechanism=OAUTHBEARER`.
Configure its OAuth callback or token provider to obtain JWT access tokens for this audience.
Apache Kafka's Java client supports `OAuthBearerLoginModule` with
`org.apache.kafka.common.security.oauthbearer.OAuthBearerLoginCallbackHandler` for client
credentials. The broker verifies the signature with keys from the configured JWKS URL and
accepts RS256 or ES256. The signed JWT header must contain a nonblank `kid` that identifies
one verification key for that algorithm. Signed tokens require `exp`, `iat`, `iss`, `aud`, and
the configured principal claim. Duplicate claim names are rejected. An `aud` array must
contain only strings and match at least
one configured audience. [Kafka client configuration](https://kafka.apache.org/43/security/authentication-using-sasl/)

The principal is `User:<claim>`. For example, a `sub` of `alice` maps to `User:alice` in ACLs
and `--super-users`. Choose a stable, issuer-controlled claim. The broker rejects non-string
values, empty strings, control characters, and leading or trailing whitespace. Existing SCRAM
and PLAIN mechanisms can share these listeners through `--sasl-enabled-mechanisms`.

The encoded JWT can be up to 16 KiB and the SASL initial response up to 32 KiB including
extensions. Duplicate fields and malformed extensions fail authentication. Login failures log
the peer IP, current principal and reason. Clients with an invalid JWT receive the
`{"status":"invalid_token"}` challenge and must acknowledge it with byte `0x01`.

| `vayu start` option | Environment variable | Behavior |
|---|---|---|
| `--oauthbearer-jwks-url` | `VAYUMQ_OAUTHBEARER_JWKS_URL` | HTTPS JWKS URL. The broker uses bundled public CA roots and rejects redirects. |
| `--oauthbearer-allow-http-jwks` | `VAYUMQ_OAUTHBEARER_ALLOW_HTTP_JWKS` | Allow HTTP on literal `127.0.0.1` or `[::1]` for local tests. Signature checks still apply. |
| `--oauthbearer-jwks-refresh-ms` | `VAYUMQ_OAUTHBEARER_JWKS_REFRESH_MS` | Periodic refresh interval, default `3600000` (one hour). |
| `--oauthbearer-expected-issuer` | `VAYUMQ_OAUTHBEARER_EXPECTED_ISSUER` | Expected `iss`. |
| `--oauthbearer-expected-audience` | `VAYUMQ_OAUTHBEARER_EXPECTED_AUDIENCE` | Comma-separated accepted `aud` values. |
| `--oauthbearer-principal-claim` | `VAYUMQ_OAUTHBEARER_PRINCIPAL_CLAIM` | Principal claim, default `sub`. |
| `--oauthbearer-clock-skew-seconds` | `VAYUMQ_OAUTHBEARER_CLOCK_SKEW_SECONDS` | Maximum clock skew for `iat` and `nbf`, from 0 to 300 seconds. Defaults to `30` in signed mode and `0` in unsecured mode. |
| `--oauthbearer-allow-unsecured` | `VAYUMQ_OAUTHBEARER_ALLOW_UNSECURED` | Enable unsigned tokens for local development. |
| `--connections-max-reauth-ms` | `VAYUMQ_CONNECTIONS_MAX_REAUTH_MS` | Broker session limit. `0` leaves the OAuth session capped at token expiry. |

Each broker loads JWKS before opening the listener and needs at least one supported key with
a key ID at startup. An unknown `kid` can trigger an immediate refresh, limited to one such
fetch per second per broker. The endpoint must respond within five seconds and the response
body may be up to 1 MiB. A successful refresh replaces the entire key set, including when the
new set is empty. A failed fetch leaves cached keys in use until the next successful refresh
or restart. Publish old and new signing keys together with distinct IDs while clients rotate.

A session ends at the earlier of token expiry and a positive `--connections-max-reauth-ms`.
Both `iat` and any `nbf` must precede `exp`. Clock skew never extends `exp`. Compatible clients
receive the session lifetime and can re-authenticate as the same principal. After expiry, the
broker closes the connection on the next non-SASL request before dispatching it.
[KIP-368](https://cwiki.apache.org/confluence/spaces/KAFKA/pages/89068981/KIP-368%2BAllow%2BSASL%2BConnections%2Bto%2BPeriodically%2BRe-Authenticate)

## Unsecured development mode

`--oauthbearer-allow-unsecured` accepts JWTs with `alg: none` and an empty signature. Anyone who
can reach the listener can impersonate any principal in this mode. Use a loopback listener for
isolated tests. The broker prints a startup warning. The flag is mutually exclusive with the JWKS
URL, HTTP test flag, expected issuer, and expected audience.

```sh
vayu start --listen SASL_PLAINTEXT://127.0.0.1:9093 \
  --sasl-enabled-mechanisms OAUTHBEARER --oauthbearer-allow-unsecured
```

For example, Kafka's default local `OAuthBearerLoginModule` can generate a test token with
`unsecuredLoginStringClaim_sub="alice"` in `sasl.jaas.config`.

## Kerberos (GSSAPI)

Kafka clients with `sasl.mechanism=GSSAPI` log in with Kerberos. Use the Kerberos builds:
the `vayu-<target>-kerberos.tar.gz` Linux archives on each release (they need MIT krb5's
`libgssapi_krb5.so.2`: `apt install libgssapi-krb5-2` or `dnf install krb5-libs`), or the
`ghcr.io/vayumq/vayumq:<version>-kerberos` image, with krb5.conf and the keytab mounted. To
build it yourself: `cargo build --release --features gssapi` (needs `libkrb5-dev` and libclang).
The standard binaries and image don't include it.

```sh
vayu start --listen SASL_SSL://0.0.0.0:9093 --advertised-host broker1.example.com \
  --ssl-cert broker-chain.pem --ssl-key broker-key.pem \
  --sasl-enabled-mechanisms GSSAPI,SCRAM-SHA-512 \
  --sasl-kerberos-keytab /etc/vayumq/kafka.keytab \
  --sasl-kerberos-principal kafka/broker1.example.com@EXAMPLE.COM \
  --authorizer --super-users User:admin
```

- The principal is the broker's own (Kafka's JAAS `principal`), and the keytab holds its key.
  Clients ask for a ticket to `<sasl.kerberos.service.name>/<broker host>`, so the first part
  (`kafka`) is their service name and the host is the advertised host. Each broker in a
  cluster has its own principal and keytab. Keep the keytab readable by the broker user only.
- `--sasl-kerberos-principal-to-local-rules` (Kafka `sasl.kerberos.principal.to.local.rules`,
  default `DEFAULT`) turns the Kerberos name into the user name for ACLs and quotas.
  `DEFAULT` drops the realm when it is the broker principal's realm (Kafka uses krb5.conf's
  `default_realm`, normally the same): `alice@EXAMPLE.COM` and `alice/host@EXAMPLE.COM` are
  `User:alice`. `RULE:[n:format](match)s/from/to/g/L` rules work as in Kafka, for example
  `RULE:[1:$1@$0](.*@PARTNER\.COM)s/@.*//,DEFAULT`. A name no rule matches cannot log in.
- No SASL security layer is offered (as Kafka's default `auth` QOP); use `SASL_SSL` to
  encrypt traffic. Re-authentication (`--connections-max-reauth-ms`) works as for SCRAM.
- MIT krb5 settings come from the environment as usual: `KRB5_CONFIG`, and `KRB5RCACHEDIR`
  for the replay cache. The broker needs no KDC access; clients do.
- Broker-to-broker traffic does not use Kerberos.

## ACLs

`--authorizer` enforces Kafka ACLs, as Kafka's `StandardAuthorizer` does. `--super-users` (Kafka
`super.users`) bypass them and `--allow-everyone-if-no-acl-found` allows an action on a resource
that has no ACL at all. Manage ACLs with `kafka-acls.sh`, the Admin API or `vayu acl`.

- Resource types: `TOPIC`, `GROUP`, `CLUSTER` (named `kafka-cluster`), `TRANSACTIONAL_ID`,
  `DELEGATION_TOKEN` and `USER` (see [Delegation tokens](#delegation-tokens)).
- Patterns: `LITERAL` (including `*`) and `PREFIXED`. `MATCH` and `ANY` work in DescribeAcls and
  DeleteAcls filters.
- Operations: every Kafka operation, including `CREATE_TOKENS`, `DESCRIBE_TOKENS` and
  `TWO_PHASE_COMMIT`. An ALLOW of `READ`, `WRITE`, `DELETE` or `ALTER` implies `DESCRIBE`, and an ALLOW
  of `ALTER_CONFIGS` implies `DESCRIBE_CONFIGS`. A DENY implies nothing. A DENY wins over any ALLOW.
- Principals: an exact principal or `User:*`.
- Hosts: `*`, an IP address or a CIDR range such as `10.0.0.0/8` or `2001:db8::/32`
  (KIP-1276, Kafka 4.4). An IPv4 client on an IPv6 socket matches its IPv4 address. A malformed
  CIDR is rejected with `INVALID_REQUEST`.

Each API checks the same operations on the same resources as Kafka's `KafkaApis`. For example,
CreateTopics needs `CREATE` on the cluster or on the topic, Metadata lists only topics the
client may `DESCRIBE`, and an idempotent producer needs `IDEMPOTENT_WRITE` on the cluster or
`WRITE` on some topic that no DENY covers. Produce checks `WRITE` on the transactional ID only
for transactional records. Requests that ask for authorized operations get them: Metadata,
DescribeCluster, DescribeGroups and ConsumerGroupDescribe.

```sh
kafka-acls.sh --bootstrap-server localhost:9093 --command-config admin.properties \
  --add --allow-principal User:alice --allow-host 10.1.0.0/16 --producer --topic orders- \
  --resource-pattern-type prefixed
```

Differences from Kafka:

- Kafka compares exact hosts as strings, in Java's long IPv6 form (`0:0:0:0:0:0:0:1`). VayuMQ compares
  addresses, so `::1` and `0:0:0:0:0:0:0:1` are the same host.
- Kafka accepts CIDR hosts only once the cluster's metadata version is 4.4. VayuMQ always accepts them.

## HTTP admin API

`vayu start --admin [ADDR]` (default `127.0.0.1:9644`) serves read-only `GET /metrics`
(Prometheus) and JSON `/v1/overview`, `/v1/schedule` and `/v1/live`. Access rules:

- A non-loopback address needs `--ssl-cert` and `--ssl-key` (HTTPS) and a login, unless
  `--admin-insecure-no-auth` (trusted networks only). On loopback, the Host and Origin headers
  must name a loopback address (DNS rebinding).
- Once SASL users exist, or on a non-loopback address, every request needs HTTP Basic with a
  SASL user. Failed logins count toward the broker's IP rate limit.
- With `--authorizer`, the caller needs `DESCRIBE` on the cluster, as for Kafka's
  DescribeCluster. Without a login the caller is `User:ANONYMOUS`.

## Client quotas

Set them with `kafka-configs.sh` or the Admin API (AlterClientQuotas) for a user, a client id,
both, or their defaults. Kafka's precedence applies. In a cluster they are replicated, and each
broker enforces them for its own connections, as Kafka does. A throttled client gets
`throttle_time_ms` and the connection reads nothing more until that time has passed (KIP-219).

| Quota | Counts |
|---|---|
| `producer_byte_rate` | produce request bytes per second |
| `consumer_byte_rate` | fetch response bytes per second |
| `request_percentage` | request handling time, in percent of one thread (KIP-124) |
| `controller_mutation_rate` | partitions created or deleted per second by CreateTopics, CreatePartitions and DeleteTopics (KIP-599) |

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type users --entity-name alice \
  --add-config request_percentage=50
```

Kafka charges the time a request handler thread spends on a request. VayuMQ has no handler
threads. It charges the time tokio spends running the request's tasks until the response is
built: decoding, authorization and the handler. Waiting for replication, a long poll or Raft is
not counted, like Kafka's purgatory. Encoding and sending the response are not counted either.
`request_percentage=200` is two cores' worth. The throttle is at most one second, as in Kafka.
Produce with `acks=0` is exempt. `vayu_request_handler_seconds_total`,
`vayu_quota_throttled_total` and `vayu_quota_throttle_time_ms_total` are on `/metrics`.

`controller_mutation_rate` is a token bucket that holds 11 seconds of quota, as in Kafka. Each
topic is charged its partition count after validation, `validate_only` requests too. Clients
that know `THROTTLING_QUOTA_EXCEEDED` (CreateTopics v6+, DeleteTopics v5+, CreatePartitions
v3+) get it for every topic asked for while the bucket is below zero, and the Java admin client
retries after the throttle. Older versions are always served and only throttled.

Differences from Kafka:

- Kafka counts `controller_mutation_rate` on the active controller, for the whole cluster. VayuMQ
  counts it on the broker that receives the request, so a client that spreads its requests over
  N brokers gets up to N times the rate.
- Byte and request rates are token buckets that hold one second of quota. Kafka averages over 11 one-second
  samples, with the same long-run rate.
- A fetch over its byte or request quota is still answered with its records, then throttled.
  Kafka answers it empty.
- A cluster takes `request_percentage` and `controller_mutation_rate` only once every node runs 0.7 and the upgrade is
  finalized (metadata level 9).

## Delegation tokens

Delegation tokens (KIP-48) let a client log in with SCRAM using a short-lived token instead of
a password, as in Kafka. They are off until every node has the same secret:

| Flag | Environment variable | Kafka setting | Default |
|---|---|---|---|
| `--delegation-token-secret-key` | `VAYUMQ_DELEGATION_TOKEN_SECRET_KEY` | `delegation.token.secret.key` | none (tokens off) |
| `--delegation-token-max-lifetime-ms` | `VAYUMQ_DELEGATION_TOKEN_MAX_LIFETIME_MS` | `delegation.token.max.lifetime.ms` | 7 days |
| `--delegation-token-expiry-time-ms` | `VAYUMQ_DELEGATION_TOKEN_EXPIRY_TIME_MS` | `delegation.token.expiry.time.ms` | 1 day |
| `--delegation-token-expiry-check-interval-ms` | `VAYUMQ_DELEGATION_TOKEN_EXPIRY_CHECK_INTERVAL_MS` | `delegation.token.expiry.check.interval.ms` | 1 hour |

Set the secret with the environment variable: a flag shows in the process list. Changing it
invalidates every token.

```sh
kafka-delegation-tokens.sh --bootstrap-server localhost:9092 --command-config alice.properties \
  --create --max-life-time-period -1 --renewer-principal User:bob
```

A client logs in with the token id as username, the HMAC as password and `tokenauth="true"` in
its `ScramLoginModule` options, over any SCRAM mechanism. It acts as the token's owner until the
token expires. Renew, expire and describe work as in Kafka:

- Tokens can be requested only over SASL, or SSL with a client certificate, and never over a
  connection that logged in with a token (`DELEGATION_TOKEN_REQUEST_NOT_ALLOWED`).
- A user may create tokens for itself. Creating one for another owner needs `CREATE_TOKENS` on
  that `USER` resource (e.g. `User:alice`).
- The owner and renewers can renew, expire and describe a token. Others need `DESCRIBE` on the
  `DELEGATION_TOKEN` (its id) or `DESCRIBE_TOKENS` on the owner's `USER` resource to describe it.
- Tokens are kept in the cluster metadata without their HMAC. Each node computes the HMAC from
  the secret. The controller (or a single node) removes expired tokens every check interval.
- A cluster accepts tokens once every node runs 0.7 and the upgrade is finalized (metadata
  level 9). Before that, token requests get `UNSUPPORTED_VERSION`.

Difference from Kafka: a token past its expiry is refused at login right away. Kafka still
accepts it until the next expiry check removes it.

## Connection limits

Like Kafka's `ConnectionQuotas`:

| Flag | Kafka setting | Over the limit |
|---|---|---|
| `--max-connections` | `max.connections` | the new connection is closed |
| `--max-connections-per-ip` | `max.connections.per.ip` | the new connection is closed |
| `--max-connections-per-ip-overrides 10.0.0.5:500,::1:0` | `max.connections.per.ip.overrides` | the new connection is closed |
| `connection_creation_rate` client quota on an IP | KIP-612 IP quota | the connection is held, unread, for its throttle time, then closed |
| `--queued-max-request-bytes` (default 512 MiB, at least 100 MiB) | `queued.max.request.bytes` | no connection reads its next request until replies free memory |
| `--connections-max-idle-ms` (default 600000, 10 min; -1 never) | `connections.max.idle.ms` | a connection with no request or reply for that long is closed |

Fetch responses are capped at 55 MiB whatever the client asks (Kafka's broker
`fetch.max.bytes`); a first batch bigger than that still goes out whole. The connection limits
are unlimited by default. The counts cover client listeners. Node-to-node cluster
traffic has its own port and does not count. Set or remove the rate for one IP or for every IP
with the Admin API (DescribeClientQuotas and AlterClientQuotas) or `kafka-configs.sh`. In a cluster
the quota is replicated, and each broker enforces it for its own connections.

```sh
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type ips --entity-name 10.0.0.7 \
  --add-config connection_creation_rate=20
kafka-configs.sh --bootstrap-server localhost:9092 --alter --entity-type ips --entity-default \
  --add-config connection_creation_rate=100
```

Each connection holds a file descriptor, and a broker that runs out of them stops: like Kafka,
a segment that cannot be rolled ends the process. Raise the open-file limit (the broker warns
at startup when it is low) or set `--max-connections`. An accept that fails for lack of file
descriptors is retried, and the listener keeps serving.

The HTTP servers (admin API, Schema Registry, HTTP Proxy, MCP) close a connection whose request
headers take over 30 seconds (an idle keep-alive connection included) or that sends and receives
nothing for 2 minutes. Each holds at most 1,024 connections; past that a new one is closed.

Differences from Kafka:

- At `max.connections`, Kafka stops accepting until a connection closes. VayuMQ never stalls its
  accept loop. It closes the new connection instead.
- The rate is a token bucket that holds one second of quota. Kafka averages over 11 one-second samples.
  The long-run rate is the same, and bursts are smaller.
- IP quota entities must be IP addresses. Kafka also accepts host names and resolves them. There
  is no broker-wide `max.connection.creation.rate` and no per-listener limit.
- VayuMQ forgets idle per-IP rate state, so memory stays bounded when many addresses connect.

## Audit events

Auditing is off by default. Choose one destination per broker. For example, run one of
these commands in a directory the broker can write to.

```sh
vayu start --audit-log events.jsonl
vayu start --audit-topic
```

| Option on `vayu start` | Environment variable | Destination |
|---|---|---|
| `--audit-log FILE` | `VAYUMQ_AUDIT_LOG` | Append one JSON object per line. New files use mode 0600 on Unix. Existing files keep their permissions. |
| `--audit-topic` | `VAYUMQ_AUDIT_TOPIC=true` | One JSON object per record value on `__vayu_audit`, partition 0. |

Enable topic auditing on **every broker** in a cluster. The first event creates the topic
with the default replication factor and normal topic retention. The writer resolves its
leader for each event. Reserve the topic name for auditing. Clients cannot produce to it
directly or schedule deliveries to it while the option is enabled. Reads, configuration
changes and deletion are subject to normal ACLs. Restrict access to the topic, the internal
broker ports and any audit files. On a broker without ACL enforcement, anyone with Kafka
access can read the events.

A denied permission check produces a line like this one.

```json
{"ts_ms":1775030400000,"principal":"User:alice","client_address":"192.0.2.17","action":"WRITE","resource":"TOPIC:orders","outcome":"denied","reason":"authorization"}
```

- `ts_ms` is Unix time in milliseconds. The address is the peer IP as seen by the broker,
  which can be loopback for forwarded requests.
- `sasl_login` records success or failure, including reauthentication. The resource is
  the negotiated mechanism or `unknown`. Failures use the established principal
  (`User:ANONYMOUS` before login) and a broker-defined reason. SASL credentials, proofs
  and bearer tokens are excluded.
- A denial names the Kafka operation and resource. A request can check several permissions.
  For example, a denied cluster CREATE check can be followed by an allowed topic CREATE.
  Computing authorized operations, and CreateTopics deciding whether to return a new topic's
  configs, are not attempts and produce no denial, as in Kafka.
- Successful admin operations use `create_topic` (including automatic creation), `delete_topic`,
  `alter_configs`, `create_acl`, `delete_acl`, `alter_user`, `alter_quota`, `create_token`,
  `renew_token` or `expire_token` (the resource is the token id). Validation-only
  requests and failed resources produce no change event. Configuration and credential
  values are omitted. Offline edits to a stopped broker are outside this stream.

`vayu mcp` runs outside the broker and writes its tool calls only to its own
`--audit-log FILE` (`VAYU_MCP_AUDIT_LOG`), never to the broker's destination. Tool events
have `reason` set to `mcp` and keep `tool`, `transport`, `args`, `ok`, `error`, `ms` and
`result_bytes`. Calls over stdio have `client_address` set to `stdio`. Produce keys, values
and header values are replaced by sizes. Other tool arguments, including search text, are
logged. A tool call can also cause a broker change or permission check.

Delivery is best effort. Each destination has a 1,024-event queue and a background writer.
Requests never wait for space or storage. A full queue or write failure increments
`vayu_audit_events_dropped_total` on the broker's admin API `/metrics` endpoint. The broker
logs at most one drop warning per minute. The topic sink drops JSON events over 1 MiB.
A leader change can lose an in-flight event.
The file writer does not fsync. A crash can lose the file tail and queued events.
