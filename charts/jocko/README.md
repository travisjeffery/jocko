# Jocko Helm Chart

Deploys Jocko, a Kafka-compatible commit log broker with an embedded Raft
controller, as a Kubernetes StatefulSet. The default install is a
three-broker cluster. There is no ZooKeeper and no operator: the chart is
plain Helm templates over a StatefulSet, two Services, and a
PodDisruptionBudget.

## What gets created

| Resource | Purpose |
| --- | --- |
| StatefulSet | One pod per broker, `OrderedReady`, with a per-pod data volume |
| Headless Service (`<release>-headless`) | Stable per-pod DNS for Raft peer discovery and advertised Kafka addresses |
| Client Service (`<release>`) | Kafka bootstrap port for in-cluster clients (metrics stay per-pod on the headless Service) |
| PodDisruptionBudget | `maxUnavailable: 1`, so voluntary disruptions keep a Raft quorum |
| Test Pod (`helm test`) | Runs `jocko cluster describe` over the Kafka protocol from inside the cluster |

## How the cluster forms

Broker IDs and advertised addresses are per-pod, so the startup script
derives them from the pod name at boot:

- Broker ID is the StatefulSet ordinal + 1, so `jocko-0` is broker 1.
- The advertised Kafka address is
  `<pod>.<headless-service>.<namespace>.svc.cluster.local:9092` and the
  advertised Raft address is the same host on port 9093.
- Ordinal 0 starts with `--bootstrap`. Every other ordinal starts with
  `--join <ordinal-0-host>:9093`, the same join pattern as
  `docker-compose.yml`.
- `podManagementPolicy: OrderedReady` starts ordinal 0 first and waits
  for its readiness probe before starting the joiners.

On restart the broker finds its existing Raft state in the data directory
and skips both bootstrap and join, rejoining the quorum by replication.
That is why persistence matters: treat each pod's PVC as that broker's
identity.

## Install

From a checkout of this repository:

```bash
helm install jocko charts/jocko --namespace jocko --create-namespace
kubectl get pods -n jocko -w
helm test jocko -n jocko
```

The chart defaults to the published multi-architecture image
`ghcr.io/travisjeffery/jocko:v0.3.0` (chart `appVersion` 0.3.0). To pin
an exact image digest as well (replace `<digest>` with the published
multi-arch digest for the tag from GHCR):

```bash
helm install jocko charts/jocko --namespace jocko --create-namespace \
  --set image.digest=sha256:<digest>
```

## Connect a client

Bootstrap address for clients running inside the cluster:

```text
jocko.jocko.svc.cluster.local:9092
```

Kafka clients bootstrap there, then follow broker metadata to the
per-pod advertised DNS names, for example
`jocko-0.jocko-headless.jocko.svc.cluster.local:9092`. Clients must
resolve and reach those names, so run them in the cluster. In
particular, `kubectl port-forward` of the client Service is not enough
for a laptop client, and switching the client Service to `LoadBalancer`
does not by itself make external clients work: metadata still redirects
them to the in-cluster pod names. External access would need per-broker
advertised addresses and routing that this chart does not try to fake.

Quick check with the bundled CLI in a throwaway pod:

```bash
kubectl run jocko-client --rm -it -n jocko \
  --image=ghcr.io/travisjeffery/jocko:v0.3.0 --restart=Never -- \
  cluster describe --broker-addr jocko:9092
```

## Health and metrics

Every broker serves `/metrics`, `/healthz`, and `/readyz` on port 9095.
The chart points the startup and liveness probes at `/healthz` and the
readiness probe at `/readyz`. Both endpoints return the same JSON
payload today and report the process as up once the metrics listener
binds, which happens after the Raft node has started. They confirm the
process is serving; they do not check quorum health.

## Persistence

Each pod gets a 10 GiB `ReadWriteOnce` PVC from a `volumeClaimTemplate`
mounted at `/var/lib/jocko`, holding partition segments and Raft
WAL/state. Set `persistence.storageClass` to pick a StorageClass;
empty means the cluster default. Helm does not delete these PVCs on
uninstall, so data survives `helm uninstall` until you delete the PVCs
yourself.

Do not wipe one pod's PVC and let it rejoin as a fresh broker while the
others keep their state, especially ordinal 0: a fresh ordinal 0 would
try to bootstrap a new quorum. `persistence.enabled=false` switches to
an `emptyDir` for throwaway clusters and has the same caveat on pod
restarts.

## Scaling

`replicaCount` fixes the broker ID set (1..replicaCount) and the Raft
voter set formed at first install. Keep
`broker.defaultReplicationFactor` at or below `replicaCount`; the chart
fails to render otherwise. Scaling from three brokers to five joins the
new ordinals to the existing quorum, but existing topics keep their
replica assignments until they are reassigned. Scaling down is not a
safe in-place operation for a Raft quorum and is not automated.

## Common values

| Value | Default | Purpose |
| --- | --- | --- |
| `replicaCount` | `3` | Brokers in the cluster |
| `image.repository` | `ghcr.io/travisjeffery/jocko` | Broker image |
| `image.tag` | chart `appVersion` with `v` prefix | Image tag |
| `image.digest` | `""` | Optional immutable digest pin; wins over the tag |
| `broker.kafkaPort` / `raftPort` / `metricsPort` | `9092` / `9093` / `9095` | Kafka, Raft, and HTTP metrics ports |
| `broker.clusterId` | `""` (generated) | Explicit cluster ID |
| `broker.defaultPartitions` | `3` | Partitions for auto-created topics |
| `broker.defaultReplicationFactor` | `3` | Replication for auto-created topics |
| `broker.extraArgs` | `[]` | Extra `jocko broker` flags, one list item per argument |
| `persistence.size` | `10Gi` | Per-broker data volume size |
| `persistence.storageClass` | `""` (cluster default) | StorageClass for the PVCs |
| `resources` | 250m CPU / 512 MiB requests, 1 GiB memory limit | Pod resources |
| `clusterDomain` | `cluster.local` | DNS suffix for advertised addresses |

See `values.yaml` for the full list, including probes, security
contexts, affinity, and extra volumes.

TLS, SASL, and ACLs are broker flags, so enable them with
`broker.extraArgs` plus certificate mounts from `extraVolumes` and
`extraVolumeMounts`, for example `--security-protocol=SASL_SSL`,
`--tls-cert=...`, and `--tls-key=...`. The full flag list is in
`jocko broker --help` and `docs/configuration.md`.

## Validate the chart

The same checks the chart CI workflow runs:

```bash
helm lint charts/jocko
helm template jocko charts/jocko --namespace jocko >/dev/null
```

To validate the rendered manifests against the Kubernetes schemas:

```bash
helm template jocko charts/jocko --namespace jocko | kubeconform -strict -summary -
```

## Not included

There is deliberately no Kubernetes operator or CRD. The broker needs
nothing from the Kubernetes API (pods mount no ServiceAccount token by
default), and install, upgrade, and rollback are covered by Helm and
StatefulSet rolling updates. An operator only becomes necessary if a
future feature needs active reconciliation, such as automated
rebalancing after scaling.
