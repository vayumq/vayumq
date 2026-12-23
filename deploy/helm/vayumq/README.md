<!-- SPDX-License-Identifier: AGPL-3.0-only
     Copyright (c) 2026 Cubiconix Technologies Private Limited -->

# VayuMQ Helm chart

## Install

Use Helm 3 and Kubernetes 1.28 or later with the StatefulSet pod index label enabled.
Choose a release name that starts with a letter and contains only lowercase letters, digits
and hyphens. Use a StorageClass that supports ReadWriteOnce volumes and fsGroup.

From the repo root, install one broker:

```sh
helm install vayumq ./deploy/helm/vayumq -n streaming --create-namespace
```

Or start a new three-node cluster on empty volumes:

```sh
helm install vayumq ./deploy/helm/vayumq -n streaming --create-namespace --set replicas=3
```

Bootstrap clients inside the cluster at `vayumq.streaming.svc.cluster.local:9092`.
Kafka clients also need to reach the broker pod addresses returned in metadata.
For a three-node cluster, use `affinity.podAntiAffinity` or `topologySpreadConstraints`
to spread the pods across nodes. Match `app.kubernetes.io/name: vayumq` and
`app.kubernetes.io/instance: vayumq` in the scheduling selector for this release.

## Values

| Value | Default | Description |
| --- | --- | --- |
| `replicas` | `1` | Initial broker count. Multiple brokers start in cluster mode with a default replication factor of min(3, replicas). |
| `clusterDomain` | `cluster.local` | Kubernetes DNS suffix. |
| `image.repository`, `image.tag`, `image.pullPolicy` | `ghcr.io/vayumq/vayumq`, chart appVersion, `IfNotPresent` | Broker and bootstrap user image. |
| `persistence.size`, `persistence.storageClass` | `10Gi`, `null` | Per-pod PVC size and class. `null` uses the cluster default. Use `""` for a classless volume. |
| `broker.defaultPartitions`, `broker.minFreeDiskBytes` | `1`, `268435456` | Default partition count and minimum free disk bytes. |
| `rollingUpdate.partition` | `0` | Lowest ordinal eligible for a pod template update. |
| `tls.existingSecret` | `""` | Broker TLS Secret containing `tls.crt` and `tls.key`. |
| `tls.caEnabled`, `tls.clientAuth` | `false`, `none` | Load `ca.crt` from the broker Secret and set client certificate policy. |
| `tls.clusterExistingSecret` | `""` | Cluster mTLS Secret containing `tls.crt`, `tls.key` and `ca.crt`. |
| `sasl.enabled`, `sasl.mechanisms` | `false`, `SCRAM-SHA-256,SCRAM-SHA-512` | Enable a SASL Kafka listener and choose offered mechanisms. |
| `sasl.authorizer`, `sasl.superUsers` | `false`, `""` | Enable ACL enforcement and set semicolon-separated principals such as `User:admin`. |
| `sasl.bootstrap.username`, `sasl.bootstrap.existingSecret`, `sasl.bootstrap.passwordKey` | `""`, `""`, `password` | Seed a SCRAM user using a password in an existing Secret. |
| `admin.enabled`, `admin.insecureNoAuth` | `false`, `false` | Serve the read-only admin API (`/metrics`, JSON node facts) on port 9644 of each broker. Enable unauthenticated access only inside a trusted cluster network. |
| `metrics.serviceMonitor.enabled`, `metrics.serviceMonitor.interval` | `false`, `30s` | Scrape `/metrics` on each broker's admin port with Prometheus Operator. Requires the ServiceMonitor CRD and `admin.enabled`. |
| `metrics.serviceMonitor.labels`, `metrics.serviceMonitor.basicAuth`, `metrics.serviceMonitor.tlsConfig` | `{}` | Monitor discovery labels, Secret selectors for HTTP Basic credentials, and TLS settings. |
| `resources`, `nodeSelector`, `affinity`, `podAnnotations` | `{}` | Container resources, scheduling and pod annotations. |
| `tolerations`, `topologySpreadConstraints` | `[]` | Pod tolerations and topology spread rules. |
| `extraEnv`, `extraArgs` | `[]` | Kubernetes env entries and arguments appended to `vayu start`. Use `valueFrom.secretKeyRef` for sensitive env values. |

## TLS, SASL and metrics

Create the referenced Secrets in the release namespace. Broker TLS files are mounted at
`/etc/vayumq/tls/broker` and cluster TLS files at `/etc/vayumq/tls/cluster`. Include
the bootstrap and per-pod DNS names in the broker certificate SANs. Cluster certificates
need to cover the peer DNS names and support both client and server authentication.
With ACL enforcement, give the cluster certificate principal `ClusterAction` or add
it to `sasl.superUsers`. When the broker certificate, key and CA are all configured,
VayuMQ uses those for cluster mTLS unless a separate cluster Secret is set.

Enable `sasl.enabled` and configure broker TLS for a `SASL_SSL` listener. To seed the first
user on a fresh install, set `sasl.bootstrap.username` and `sasl.bootstrap.existingSecret`.
If enabling ACLs, also grant that principal superuser access. The init container runs
`vayu user add --data-dir /data` each time a pod is created. After verifying login, remove
the bootstrap Secret reference in a Helm upgrade before rotating or deleting that user.
Manage subsequent users with `vayu user` through the Kafka listener.

On a non-loopback address the admin API needs the broker TLS certificate and a SASL user
for login. Use `admin.insecureNoAuth=true` only inside a trusted cluster network.
With admin login enabled, configure the monitor with `basicAuth.username` and
`basicAuth.password`, each holding a Secret `name` and `key`. If ACLs are enabled,
the scrape user needs Describe on the cluster. For HTTPS, set `tlsConfig.serverName`
to a name on the broker certificate, since Prometheus connects to pod endpoints, and
configure `tlsConfig.ca.secret` for a private CA. The admin API uses the broker's TLS
settings, including `tls.clientAuth`.

The web console no longer runs in the broker and is not part of this chart.

## Upgrade

Keep the release name, namespace and cluster DNS stable. Preserve each pod's PVC.
For example, use your install values file with the new image tag:

```sh
helm upgrade vayumq ./deploy/helm/vayumq -n streaming -f values-production.yaml --set-string image.tag=v0.3.0 --wait
```

The OrderedReady StatefulSet rolls from the highest ordinal down, one pod at a time.
For a three-node canary, set `rollingUpdate.partition=2`, then lower it to 1 and 0
in separate upgrades. Check `vayu cluster status` and verify clients after each step.
The probes check that the Kafka port accepts TCP connections. A single broker is
unavailable during its restart. To expand storage, resize existing PVCs using a
StorageClass that supports expansion. The StatefulSet claim template is immutable.

## Cluster membership and limits

Scheduled topics (`vayu.schedule`) and built-in Postgres CDC run in both modes. In a
cluster, the leaders of their internal state partitions run delivery and connectors.
Converting an existing single-node data directory to cluster mode is unsupported.
Start a new cluster on empty volumes.

The chart builds the initial Raft membership from `replicas`. After bootstrap, the
Raft log stores membership. To grow an existing cluster, start the new pods with empty
data directories and `--join` (for example via `extraArgs: ["--join"]` with
`rollingUpdate.partition` set to the old replica count to hold existing pods).
Then run `vayu cluster add-node ID HOST:9193 --bootstrap BROKER:9092` once per new pod,
using its ordinal and full internal pod DNS name. The new node joins as a learner and
becomes a voter after catch-up. Check cluster status before adding the next node.
After admission, lower the partition to roll the existing pods onto the new template.

To shrink, use `vayu cluster remove-node` on the highest ordinal first, then reduce
the StatefulSet count after the command drains replicas and removes the voter. Keep at
least two replicas to stay in the chart's cluster mode. A removed node's retained PVC
has stale Raft state. Re-adding that ordinal requires an empty data directory, `--join`,
and `add-node`. A voter that loses its disk also needs removal and re-addition.
See [replication](../../../docs/replication.md) for the broker's membership and quorum rules.

## External access

Create one LoadBalancer or NodePort Service per broker, selecting
`statefulset.kubernetes.io/pod-name: vayumq-<ordinal>` and targeting Kafka port 9092.
Each broker must advertise the reachable host and port of its own Service, since
clients use the broker addresses returned in Kafka metadata after bootstrapping.
Configure `VAYUMQ_ADVERTISED_HOST` and `VAYUMQ_ADVERTISED_PORT` for those endpoints
in a customized pod template. For example, with per-pod LoadBalancer DNS names built
from the pod name and a shared external port, pass `--advertised-host` with
`$(POD_NAME)` in `extraArgs` and set `--advertised-port` to that port. NodePorts
with different port numbers require per-broker advertised ports. Ensure internal
clients can also reach the advertised addresses if they use this listener.
Keep the Raft port and headless peer DNS internal.

## Uninstall

```sh
helm uninstall vayumq -n streaming
kubectl get pvc -n streaming
```

Uninstall retains the PVCs (`data-vayumq-0`, `data-vayumq-1`, etc.).
Delete them only when you intend to discard the broker data.
