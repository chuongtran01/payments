# Kubernetes

Compose runs the stack on one machine, for development and CI. Kubernetes runs it across many: replicas, rolling updates, self-healing, and Secrets. Here it runs on this machine, in kind, to practise what production needs before it gets there.

## From nothing

```mermaid
flowchart TD
    subgraph mac["On this machine, once"]
        keys["1 · make keys<br/>secrets/auth_ed25519*.pem"]
        certs["2 · make certs<br/>secrets/tls/&lt;svc&gt;/"]
    end
    subgraph cluster["Into the cluster"]
        kind["3 · kind create cluster<br/>control plane + 2 workers"]
        ns["4 · namespace payments<br/>and make it the default"]
        sec["5 · make k8s-secrets<br/>13 Secrets"]
        cm["6 · configmap postgres-init<br/>deploy/postgres"]
        infra["7 · kubectl apply infra.yaml<br/>Postgres, Redis, NATS, Mailpit"]
        helm["8 · make images deploy<br/>our 6 services"]
    end
    keys --> sec
    certs --> sec
    kind --> ns --> sec --> cm --> infra --> helm
```

1. **`make keys`**: auth's Ed25519 key pair, in `secrets/`. Auth signs users' tokens with the private key; the other services check them with the public one. Once per machine: a new key would sign everyone out.
2. **`make certs`**: our development CA, and an mTLS certificate for each service, in `secrets/tls/<svc>/`. A service's certificate is its identity to the others.
3. **`kind create cluster --config deploy/kind/kind-config.yaml`**: the cluster, as three Docker containers: a control plane, two workers, and the gateway's NodePort on `127.0.0.1:8080`.
4. **`kubectl create namespace payments`**, then **`kubectl config set-context --current --namespace payments`**: a folder in the cluster for everything of ours, and the default for every `kubectl` after.
5. **`make k8s-secrets`**: copies steps 1 and 2's files, and the database URLs, into 13 Secrets. Pods mount them; the cluster no longer needs `secrets/`. Run it again after new keys or certificates.
6. **`kubectl create configmap postgres-init --from-file=deploy/postgres`**: copies the SQL scripts into the cluster. Postgres runs them on its first start, creating the roles and databases the URLs in step 5 log in as. Before step 7, or Postgres waits for it.
7. **`kubectl apply -f deploy/kind/infra.yaml`**: Postgres, Redis, NATS and Mailpit, each behind a Service, so `postgres:5432` and the rest resolve.
8. **`make images deploy`**: builds our six images, loads them into kind's nodes, and installs the chart: Deployments, Services, ConfigMaps, disruption budgets, with Secrets mounted and migrations run first. Needs everything before it. See [Building and deploying](#building-and-deploying).

## The cluster

`deploy/kind/kind-config.yaml` makes three nodes, each a Docker container:

| Node | Runs |
| --- | --- |
| `payments-control-plane` | Kubernetes itself: the API server `kubectl` talks to, etcd where the cluster's state is kept, the scheduler, the controllers |
| `payments-worker`, `payments-worker2` | our pods. Two, so a service's replicas land on different nodes, and one node can go away |

```mermaid
sequenceDiagram
    actor You
    participant API as API server + etcd
    participant C as Controllers
    participant S as Scheduler
    participant K as kubelet, on a worker
    You->>API: kubectl apply / helm install: a Deployment, 2 replicas
    API-->>C: a Deployment with no pods
    C->>API: create 2 pods, with no node yet
    API-->>S: pods without a node
    S->>API: pod 1 on worker, pod 2 on worker2
    API-->>K: a pod assigned to this node
    K->>K: pull the image, mount Secrets, start it, run its probes
    K->>API: running, and ready
    Note over C,K: if a pod dies, the controller sees 1 of 2, and it starts again from "create"
```

Nobody tells a worker what to do. You `kubectl apply` what you want; the API server stores it; controllers create pods for it; the scheduler picks a node for each; that node's kubelet sees a pod assigned to it, and starts it. Each keeps comparing what was asked for with what runs, and fixes the difference: a pod that dies is replaced.

A namespace is a folder in the cluster. Everything of ours is in `payments`; `set-context` makes it the default, so `kubectl get pods` means `-n payments`.

## Secrets

A Secret holds what must not be in git or an image: keys, certificates, passwords. `make k8s-secrets` creates them from `secrets/` and the development passwords in `deploy/postgres`:

| Secret | Keys | From |
| --- | --- | --- |
| `postgres` | `password` | the literal `payments` |
| `auth-private-key` | `private.pem` | `secrets/auth_ed25519.pem` |
| `auth-public-key` | `public.pem` | `secrets/auth_ed25519.pub.pem` |
| `<svc>-tls`, for gateway, wallet, auth, transfer, notification | `ca.pem`, `cert.pem`, `key.pem` | `secrets/tls/<svc>/` |
| `<svc>-db`, for wallet, auth, transfer, notification, webhook | `url` as `<svc>_app`, `owner-url` as `<svc>_owner` | built from the role names in `deploy/postgres/00-roles.sql` |

Each line is `kubectl create ... --dry-run=client -o yaml | kubectl apply -f -` (`KUBE_APPLY`): create would fail on a Secret that exists, so it only prints one, and apply creates it the first time and updates it after. Run it again after new keys or certificates.

The values are copied into the Secret, in etcd: after that, the cluster doesn't need `secrets/`. They're base64, not encrypted: anyone who may read Secrets may read them.

In production, none of this comes from a laptop. The values are generated by the platform and kept in a secrets manager; External Secrets Operator creates the Kubernetes Secrets from them, and cert-manager issues and renews the certificates. The Secrets keep the same names, so the chart doesn't change.

## Infrastructure

`deploy/kind/infra.yaml`: what our services need, one of each. In production, a managed database and charts of their own.

| | Runs as | Why |
| --- | --- | --- |
| Postgres | StatefulSet, with a 2 Gi disk | its data must survive the pod |
| NATS | StatefulSet, with a 1 Gi disk | so must the stream |
| Redis | Deployment | a cache and counters: losing them is fine |
| Mailpit | Deployment | a test inbox |

A **Deployment**'s pods are interchangeable: random names, no disk of their own, any node. A **StatefulSet**'s keep a fixed name, `postgres-0`, and their own disk (`volumeClaimTemplates`), which outlives the pod and comes back with it. Our six services are Deployments: their state is in Postgres and NATS.

Each has a **Service** in front: a stable name and address for whichever pods match its selector, today. Pods come and go with new IPs; `postgres:5432` always works. A Service sends traffic only to pods passing their readiness probe.

Postgres runs `deploy/postgres` from the `postgres-init` ConfigMap, once, when its disk is new: the same roles and databases as in Compose.

## The chart

`deploy/helm/payments`: our six services, rendered from templates and values.

| File | Says |
| --- | --- |
| `templates/` | **how** a service runs: the shape of its objects, written once |
| `values.yaml` | **what** runs, the same everywhere: each service's ports, env, Secrets, replicas, resources |
| `values-kind.yaml` | **what's different** on this machine: development mode, a NodePort, raised limits |

```sh
helm template payments deploy/helm/payments -f deploy/helm/payments/values-kind.yaml --set image.tag=dev   # print the YAML
helm install  payments deploy/helm/payments -f deploy/helm/payments/values-kind.yaml --set image.tag=dev   # install it
```

`payments` is the release name, `.Release.Name` in templates. Later `-f` files and `--set` win over `values.yaml`, key by key.

### Helpers

`templates/_helpers.tpl` renders nothing itself: it defines snippets the other templates `include`, like functions. Each takes one map, built per service in the loop: `dict "root" $ "name" $name "svc" $svc`. `$` is the chart's top level, with `.Values` and `.Release`; inside a `range`, `.` is the current item instead, so it's passed as `root`.

| Snippet | Gives |
| --- | --- |
| `payments.selector` | `app.kubernetes.io/name` and `instance`: what finds a service's pods. Selectors, pods and Services must all match |
| `payments.labels` | the selector's, plus `part-of`, `version` (the image tag) and `managed-by`. Version isn't in the selector: a Deployment's selector can't change |
| `payments.env` | the shared `env` and the service's own, merged, the service's winning; and `<SVC>_DRAIN_DELAY`. Every value quoted: env values must be strings |

### ConfigMaps

`templates/configmap.yaml` loops over `services:`, and makes a ConfigMap per service, named after it, from `payments.env`. Each service gets only its own settings and the shared ones. Nothing secret: the database URL comes from a Secret.

### Deployments

`templates/deployment.yaml`, a Deployment per service:

- **Image** `payments/<svc>:<tag>`; no tag, no install.
- **Rollout**: one new pod at a time, and an old one goes only once a new one is ready (`maxSurge: 1, maxUnavailable: 0`). A hash of the env in the pod's annotations rolls the pods when the ConfigMap changes.
- **Migrations**: services with a database run `-migrate` in an init container first, as the owner role (`owner-url`); the service itself runs as the app role (`url`). golang-migrate's lock keeps replicas from migrating twice.
- **Probes**: startup (up to a minute to start), liveness (`/healthz`: restart a stuck process), readiness (`/readyz`: traffic only while it can do its job).
- **Shutdown**: up to 30 s after SIGTERM: the drain delay, then in-flight work.
- **Resources**: requests reserve room on a node; a memory limit kills a pod that crosses it. No CPU limit, which would throttle. `GOMEMLIMIT` is set from the memory limit, so Go's GC works harder before the kernel steps in.
- **Security**: user 65532, the distroless image's `nonroot`; a read-only filesystem; no capabilities; no Kubernetes API token.
- **Spread**: replicas on different nodes, where there's room.

### Files from Secrets

A service's `files:` in `values.yaml` maps a folder to a Secret:

```yaml
transfer:
  files: { tls: transfer-tls, auth: auth-public-key }
  env:
    TRANSFER_TLS_DIR: /run/secrets/tls
    TRANSFER_AUTH_PUBLIC_KEY_FILE: /run/secrets/auth/public.pem
```

The template turns each entry into two parts of the pod, joined by the folder's name:

```yaml
volumes:                                    # WHAT: the volume tls holds the Secret transfer-tls
  - name: tls
    secret: {secretName: transfer-tls, defaultMode: 0440}
containers:
  - volumeMounts:                           # WHERE: the volume tls, at /run/secrets/tls
      - {name: tls, mountPath: /run/secrets/tls, readOnly: true}
```

```mermaid
flowchart LR
    file["secrets/tls/transfer/<br/>ca.pem, cert.pem, key.pem<br/><i>this machine</i>"]
    secret["Secret transfer-tls<br/>keys ca.pem, cert.pem, key.pem<br/><i>etcd</i>"]
    vol["volume tls<br/>secretName: transfer-tls<br/><i>a folder in memory, on the node</i>"]
    mount["/run/secrets/tls/<br/>volumeMounts: name tls<br/><i>in the container</i>"]
    code["the transfer service<br/>reads TRANSFER_TLS_DIR"]
    file -- "1 · make k8s-secrets: copied in" --> secret
    secret -- "2 · kubelet, when the pod starts: fetched, one file per key" --> vol
    vol -- "3 · mounted, matched by the name tls" --> mount
    mount -- "4 · opened" --> code
```

`secretName` must be a Secret's name in the cluster (`kubectl get secrets`); `name` is only a label inside the pod. When the pod starts, the kubelet fetches the Secret, writes each of its keys as a file in a folder in memory on the node, and mounts that folder in the container. In the transfer pod:

```
/run/secrets/
├── tls/     ca.pem, cert.pem, key.pem    ← transfer-tls: transfer's own certificate
└── auth/    public.pem                   ← auth-public-key: to check users' tokens
```

Every pod has its own filesystem, so every service has its own `/run/secrets/tls`, with its own certificate: the paths are the same, the Secrets aren't. A container can't see another's files, so only pods given `wallet-tls` can be the wallet. The env paths must match the folder names in `files:`.

Files, not env vars, for keys and certificates: the code reads files, one Secret holds several, mounted files update when the Secret does, and env vars leak more easily.

### Services

`templates/service.yaml` makes, from the same loop:

| Service | Type | For |
| --- | --- | --- |
| one per service, named after it: `wallet`, `auth`… | ClusterIP | every port of it, for the others: `http://wallet:8081`, `https://auth:9082` |
| `wallet-grpc`, for any service with a `grpc` port | headless (`clusterIP: None`) | gRPC: its name resolves to every ready pod |
| `gateway-public`, for any service with `public:` | NodePort here, LoadBalancer in production | the only way in from outside: port 80 to the gateway's `http`, nothing else |

`targetPort` names the container's port, like `http`, never its number. `with $svc.public` renders its block only if `public` is set, with `.` as that map; `with .nodePort` adds the line only when there's one.

A pod is a running copy of a service, with a new IP every time; a Service is the fixed name in front of whichever pods match its selector, ready, right now. The gateway never knows a wallet pod's address.

### Disruption budgets

`templates/pbd.yaml`, a PodDisruptionBudget per service: `maxUnavailable: 1`. Evictions, like `kubectl drain` for a node upgrade or the cluster autoscaler removing a node, ask it first, and wait while a pod of the service is already missing. Replicas say "have two", spreading says "on different nodes", the budget says "don't take both away for maintenance".

It's never asked by a rolling update (the Deployment's strategy), `kubectl delete pod`, scaling down, or a crash. `maxUnavailable` rather than `minAvailable: 1`, which would block every drain of a service with one replica.

## Reaching the cluster

Services find each other by Service name, as in Compose: `http://wallet:8081`, `nats://nats:4222`.

From this machine, the gateway's public Service is a **NodePort** in `values-kind.yaml`: port 30080, opened on every node. `kind-config.yaml` maps `127.0.0.1:8080` to it, so `curl localhost:8080` works as with Compose; stop Compose's gateway first, which holds the same port. In production it's a `LoadBalancer`, which the cloud provides.

The gateway and transfer call the wallet over gRPC at `dns:///wallet-grpc:9081`. gRPC keeps one connection for every call, so behind a normal Service it would reach one wallet pod only. `wallet-grpc` is a **headless** Service (`clusterIP: None`), whose name resolves to every ready wallet pod; gRPC connects to each, and `round_robin` in `walletclient` spreads the calls. Both are needed: `wallet:9081` would also answer, every call to one pod; `pick_first`, gRPC's default, would use one address of the many.

## Building and deploying

```sh
make images            # docker build each service, at TAG, and kind load the images into the nodes
make deploy            # helm upgrade --install, at TAG, and wait until every pod is ready
make images deploy TAG=v2
```

- **`TAG`** is the commit, from `git describe --always --dirty`, unless you set it: an image's tag says what's in it, never `latest`.
- **One Dockerfile**: `--build-arg SERVICE` picks the program, `VERSION` is stamped into it. Images are `payments/<svc>:<tag>`, the name the Deployment template builds.
- **`kind load`** copies the images from this machine's Docker into each node: there's no registry, so `pullPolicy: IfNotPresent`.
- **`upgrade --install`** installs the first time and upgrades after. **`--wait --timeout 5m`** returns only when every Deployment has rolled out; a pod that never gets ready holds it, and fails it after five minutes.

CI builds the same images, but only from main, after every test, pushed to GHCR. These are for the code on this disk: uncommitted, a branch, offline, in a minute.

A `-dirty` tag hides changes: built twice with uncommitted edits, it's the same tag, the pod template doesn't change, and nothing rolls. Commit first, or `kubectl rollout restart deployment/<svc>`.

## Rollouts and self-healing

A new version, or a changed env, rolls one pod at a time (`maxSurge: 1, maxUnavailable: 0`):

```
v1 ✓  v1 ✓
v1 ✓  v1 ✓  v2 …     a new pod first; its init container migrates, then it must pass /readyz
v1 ✓  v1 ⨯  v2 ✓     only then does an old one go: SIGTERM, the drain delay, in-flight work, out
v1 ✓  v2 ✓  v2 …
v2 ✓  v2 ✓
```

A v2 pod that never gets ready stops the rollout there, with the v1 pods still serving. For a while both versions run: migrations must work for the old one too (add, then stop using, then drop, in three releases), and so must gRPC messages, APIs and events between them. `helm rollback payments` goes back to the last release's images and env, not its migrations.

A pod that goes away is replaced at once. Deleting a wallet pod:

```
kubectl delete pod wallet-…-tdsx6 --wait=false
wallet-…-gmc95   0/1   Running       a replacement, before the old one is gone: starting, no traffic yet
wallet-…-tdsx6   1/1   Terminating   draining: still serving what's on its way
wallet-…-vfzpr   1/1   Running       untouched
… ten seconds later: gmc95 1/1, tdsx6 gone
```

The Deployment counts only pods not marked for deletion, so it starts the new one straight away, and the two overlap. A StatefulSet waits instead: the new `postgres-0` has the same name and disk as the old, and two can't run at once.

## Checking it

```sh
kubectl get pods -o wide                       # every pod Running, 1/1, and on which node
kubectl get deploy                             # 2/2 each
helm status payments                           # deployed
curl localhost:8080/healthz                    # the gateway, through the NodePort
```

When something's wrong:

```sh
kubectl describe pod <pod>                     # Events at the bottom: a missing Secret, an image, a probe
kubectl logs deploy/<svc>                      # one of its pods; --previous for the run that crashed
kubectl logs deploy/<svc> -c migrate           # its migrations
kubectl get events --sort-by=.lastTimestamp
```

What went wrong here once:

- **`make deploy` waits, and nothing happens**: a pod isn't getting ready. `kubectl get pods` shows which, and its logs say why. Notification was crash-looping on `nats://localhost:4222`: `NOTIFICATION_NATS_URL` was missing from `values.yaml`, so it took its default. In a pod, localhost is the pod.
- **`localhost:8080` hangs up**: kind sets port mappings only when it creates a cluster, so a cluster made before `kind-config.yaml` said 30080 still sends 8080 elsewhere. `docker ps` shows the mapping. Recreate the cluster, or meanwhile `kubectl port-forward svc/gateway-public 8090:80`.
- **`kubectl get pods -w` prints nothing**: `-w` watches until you stop it, and nothing matched yet.

## Still to do

- Autoscaling: a HorizontalPodAutoscaler by CPU, which needs metrics-server in the cluster.
- A NetworkPolicy, so Postgres, Redis and NATS take connections only from our services' pods.
- Traces: there's no Jaeger in the cluster, so `OTEL_EXPORTER_OTLP_ENDPOINT` isn't set, and tracing is off.
