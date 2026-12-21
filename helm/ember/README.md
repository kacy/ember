# Ember Helm chart

Deploy [Ember](https://github.com/kacy/ember) on Kubernetes.

## Installation

```bash
helm repo add ember https://charts.emberdb.com
helm install ember ember/ember
```

With custom values:

```bash
helm install ember ember/ember \
  --set ember.maxMemory=256mb \
  --set ember.requirepass=secret \
  --set resources.limits.memory=512Mi
```

## Uninstall

```bash
helm uninstall ember
```

## Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `replicaCount` | Number of pod replicas | `1` |
| `image.repository` | Container image name | `ghcr.io/kacy/ember` |
| `image.tag` | Image tag | `latest` |
| `image.pullPolicy` | Image pull policy | `IfNotPresent` |
| `service.type` | Kubernetes service type | `ClusterIP` |
| `service.port` | Service port | `6379` |
| `ember.port` | Ember listen port | `6379` |
| `ember.metricsPort` | Prometheus metrics port | `9100` |
| `ember.maxMemory` | Max memory limit (e.g. `256mb`) | `""` (unlimited) |
| `ember.evictionPolicy` | Eviction policy when memory is full | `noeviction` |
| `ember.appendonly` | Enable AOF persistence | `false` |
| `ember.appendfsync` | AOF fsync policy (`always`, `everysec`, `no`) | `everysec` |
| `ember.requirepass` | Client auth password; stored in a Secret and mounted as `EMBER_REQUIREPASS_FILE` (never a plaintext env var) | `""` (disabled) |
| `ember.existingSecret` | Existing Secret (with a `requirepass` key) used instead of `ember.requirepass` | `""` |
| `ember.protectedMode` | `"yes"` refuses clients from other addresses when no password is set. Clients and probes connect over the pod network, so enable it only together with a password | `"no"` |
| `resources` | CPU and memory resource requests and limits | `{}` |
| `serviceAccount.create` | Create a Kubernetes ServiceAccount | `true` |
| `serviceAccount.name` | Override the ServiceAccount name | `""` |
| `persistence.enabled` | Enable a PVC for `/data` (otherwise uses an ephemeral `emptyDir`) | `false` |
| `persistence.existingClaim` | Existing PVC name to mount instead of creating a new claim | `""` |
| `persistence.size` | Persistent volume size | `10Gi` |
| `persistence.accessMode` | PVC access mode (`ReadWriteOnce` requires `replicaCount: 1`) | `ReadWriteOnce` |
| `persistence.storageClass` | Storage class name (empty uses the cluster default) | `""` |

## Examples

### Production with memory limits and authentication

```yaml
# values-prod.yaml
replicaCount: 1

ember:
  maxMemory: 1gb
  evictionPolicy: allkeys-lru
  appendonly: true
  appendfsync: everysec
  requirepass: "my-secret-password"

persistence:
  enabled: true
  size: 10Gi

resources:
  limits:
    cpu: "4"
    memory: 2Gi
  requests:
    cpu: "1"
    memory: 1Gi
```

```bash
helm install ember-prod ember/ember -f values-prod.yaml
```

### Development (no persistence, no authentication)

```bash
helm install ember-dev ember/ember \
  --set resources.limits.memory=256Mi
```
