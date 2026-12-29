# Kubernetes

Compose runs the stack on one machine. Kubernetes runs it across many, with replicas, rolling updates, self-healing and Secrets. Here it runs locally in kind, to practise for production.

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

1. **`make keys`**: auth's Ed25519 key pair. Auth signs tokens with the private key; the others check them with the public one. Once per machine: a new key signs everyone out.
2. **`make certs`**: a development CA and an mTLS certificate per service, each service's identity to the others.
3. **`kind create cluster --config deploy/kind/kind-config.yaml`**: three Docker containers (a control plane, two workers), with `127.0.0.1:8080` mapped to the gateway's NodePort.
4. **`kubectl create namespace payments`**, then **`kubectl config set-context --current --namespace payments`**: a folder for everything of ours, made the default.
5. **`make k8s-secrets`**: copies steps 1 and 2's files, and the database URLs, into Secrets.
6. **`kubectl create configmap postgres-init --from-file=deploy/postgres`**: the SQL that creates the roles and databases step 5's URLs use. Before step 7, or Postgres waits for it.
7. **`kubectl apply -f deploy/kind/infra.yaml`**: Postgres, Redis, NATS and Mailpit, each behind a Service.
8. **`make images deploy`**: builds our images, loads them into kind, and installs the chart.

## The cluster

| Node | Runs |
| --- | --- |
| `payments-control-plane` | Kubernetes itself: the API server `kubectl` talks to, etcd where state is kept, the scheduler, the controllers |
| `payments-worker`, `payments-worker2` | our pods; two, so replicas land on different nodes |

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

Nobody tells a worker what to do. You store what you want; each component keeps comparing it with what runs, and fixes the difference.

## Secrets

`make k8s-secrets` creates them from `secrets/` and the development passwords in `deploy/postgres`:

| Secret | Keys | From |
| --- | --- | --- |
| `postgres` | `password` | the literal `payments` |
| `auth-private-key` | `private.pem` | `secrets/auth_ed25519.pem` |
| `auth-public-key` | `public.pem` | `secrets/auth_ed25519.pub.pem` |
| `<svc>-tls`, for gateway, wallet, auth, transfer, notification | `ca.pem`, `cert.pem`, `key.pem` | `secrets/tls/<svc>/` |
| `<svc>-db`, for wallet, auth, transfer, notification, webhook | `url` as `<svc>_app`, `owner-url` as `<svc>_owner` | the roles in `deploy/postgres/00-roles.sql` |

Each is `kubectl create ... --dry-run=client -o yaml | kubectl apply -f -`, so running it again updates them. The values are copied into etcd, base64, not encrypted: whoever may read Secrets may read them.

In production nothing comes from a laptop: External Secrets Operator creates the Secrets from a secrets manager, and cert-manager issues the certificates. The names stay the same, so the chart doesn't change.

## Infrastructure

`deploy/kind/infra.yaml`, one of each; in production, managed services.

| | Runs as | Why |
| --- | --- | --- |
| Postgres | StatefulSet, 2 Gi disk | its data must survive the pod |
| NATS | StatefulSet, 1 Gi disk | so must the stream |
| Redis | Deployment | a cache and counters: losing them is fine |
| Mailpit | Deployment | a test inbox |

A **Deployment**'s pods are interchangeable: random names, no disk. A **StatefulSet**'s keep a fixed name, `postgres-0`, and a disk that outlives the pod. Our services are Deployments: their state is in Postgres and NATS.

A **Service** is a fixed name in front of whichever pods match its selector and are ready. Pods get new IPs; `postgres:5432` always works.

### Who may connect

A **NetworkPolicy** at the end of `infra.yaml`: Postgres, Redis and NATS take connections only from our services' pods.

```yaml
podSelector:                        # protects: pods labelled app=postgres, redis or nats
  matchExpressions: [{ key: app, operator: In, values: [postgres, redis, nats] }]
policyTypes: [Ingress]              # incoming connections only
ingress:
  - from:
      - podSelector:                # allows: the label every pod of the chart has
          matchLabels: { app.kubernetes.io/part-of: payments }
```

Once a policy selects a pod, whatever it doesn't allow is denied.

| From | To `postgres:5432` |
| --- | --- |
| a wallet pod, or its `migrate` init container | yes |
| any other pod | no: times out |
| another namespace, even with the label | no: a bare `podSelector` means this namespace |
| `kubectl exec postgres-0 -- psql` | yes: via the API server, not the pod network |

A pod broken into elsewhere can't reach the database at all. It's coarse: any of our pods may reach any port of the three. The network plugin enforces it; kind's does, some don't.

```sh
kubectl run probe --rm -it --image=postgres:18 --restart=Never -- pg_isready -h postgres -t 3   # no response
```

## The chart

`deploy/helm/payments`, our six services:

| File | Says |
| --- | --- |
| `templates/` | **how** a service runs, written once |
| `values.yaml` | **what** runs everywhere: ports, env, Secrets, replicas, resources |
| `values-kind.yaml` | **what's different** here: development mode, a NodePort, raised limits |

```sh
helm template payments deploy/helm/payments -f deploy/helm/payments/values-kind.yaml --set image.tag=dev   # print the YAML
```

`payments` is the release name, `.Release.Name`. Later `-f` files and `--set` win over `values.yaml`, key by key.

### Helpers

`_helpers.tpl` defines snippets the templates `include`, like functions. Each takes `dict "root" $ "name" $name "svc" $svc`: inside a `range`, `.` is the current item, so the top level `$` is passed as `root`.

| Snippet | Gives |
| --- | --- |
| `payments.selector` | `app.kubernetes.io/name` and `instance`: what finds a service's pods |
| `payments.labels` | the selector's, plus `part-of`, `version` and `managed-by`. Version isn't in the selector, which can't change |
| `payments.env` | the shared and the service's own env merged, quoted: env values are strings |

### Per service

Every template loops over `services:`.

- **`configmap.yaml`**: its env, nothing secret.
- **`deployment.yaml`**:
  - image `payments/<svc>:<tag>`; no tag, no install
  - migrations first, in an init container, as the owner role; the service runs as the app role
  - probes: startup, liveness (`/healthz`: restart if stuck), readiness (`/readyz`: traffic only while it can work)
  - up to 30 s after SIGTERM to drain
  - requests reserve room on a node; a memory limit, no CPU limit (it would throttle); `GOMEMLIMIT` from the memory limit
  - non-root, read-only filesystem, no capabilities, no API token
  - replicas spread over nodes; a hash of the env rolls the pods when it changes
- **`service.yaml`**:

  | Service | Type | For |
  | --- | --- | --- |
  | `wallet`, `auth`… | ClusterIP | every port, for the others: `http://wallet:8081` |
  | `wallet-grpc`, for a `grpc` port | headless (`clusterIP: None`) | its name resolves to every ready pod |
  | `gateway-public`, for `public:` | NodePort here, LoadBalancer in production | the only way in: port 80 to the gateway |

- **`pbd.yaml`**: a PodDisruptionBudget, `maxUnavailable: 1`. Evictions (`kubectl drain`, a node being removed) wait while one pod of the service is already missing. Rollouts, deletes and crashes don't ask it.
- **`hpa.yaml`**: an autoscaler, for services with `autoscaling:`. See [Autoscaling](#autoscaling).

### Files from Secrets

`files:` maps a folder to a Secret:

```yaml
transfer:
  files: { tls: transfer-tls, auth: auth-public-key }
  env:
    TRANSFER_TLS_DIR: /run/secrets/tls
    TRANSFER_AUTH_PUBLIC_KEY_FILE: /run/secrets/auth/public.pem
```

Each entry becomes a volume and a mount, joined by name:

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

`secretName` is a Secret in the cluster; `name` is only a label inside the pod. Every pod has its own filesystem, so each service's `/run/secrets/tls` holds its own certificate. Files rather than env vars: one Secret holds several, they update with the Secret, and they leak less.

## Reaching the cluster

Inside, services use Service names, as in Compose. From this machine, `localhost:8080` reaches `gateway-public`'s NodePort 30080 through `kind-config.yaml`'s port mapping. Stop Compose first: it holds the same port.

The gateway and transfer call `dns:///wallet-grpc:9081`. gRPC keeps one connection for all its calls, so behind a normal Service every call would reach one pod. The headless Service resolves to every wallet pod, and `round_robin` in `walletclient` spreads calls over them; gRPC's default, `pick_first`, would use only one.

## Building and deploying

```sh
make images            # docker build each service at TAG, then kind load the images onto the nodes
make deploy            # helm upgrade --install at TAG, waiting until every pod is ready
make images deploy TAG=v2
```

- **`TAG`** defaults to `git describe --always --dirty`: a tag says what's in an image, never `latest`. A `-dirty` tag stays the same across uncommitted edits, so nothing rolls: commit, or `kubectl rollout restart deployment/<svc>`.
- **`kind load`** copies images onto the nodes; there's no registry.
- **`upgrade --install`** installs the first time, upgrades after.
- **`--wait`** returns when every rollout is done, or fails after 5 minutes. Without it, Helm says "deployed" even if no pod will ever start.

CI builds the same images, only from main and after every test, and pushes them to GHCR. These are for the code on this disk.

`make images` doesn't change what runs: until `make deploy`, `make loadtest` tests the old version.

## Rollouts

A new version, or a changed env, rolls one pod at a time (`maxSurge: 1`: at most one pod extra; `maxUnavailable: 0`: never one fewer ready):

```
v1 ✓  v1 ✓
v1 ✓  v1 ✓  v2 …     a new pod first: it migrates, then must pass /readyz
v1 ✓  v1 ⨯  v2 ✓     only then does an old one go: SIGTERM, drain, out
v1 ✓  v2 ✓  v2 …
v2 ✓  v2 ✓
```

A new pod that never gets ready stops the rollout, with the old ones serving. `GATEWAY_IP_LIMIT=0`, which the gateway rejects, did that: one pod in `CrashLoopBackOff`, nothing down.

| Strategy | How | For |
| --- | --- | --- |
| **Rolling**, ours | a few new pods at a time | almost everything |
| **Recreate** | all old pods stop, then new ones start: downtime | versions that can't run together |
| **Blue/green** | a whole new set, then the Service switches | instant switch back; twice the pods meanwhile |
| **Canary** | a small share of traffic first, more as it proves itself | risky changes; needs Argo Rollouts or Flagger |

### Two versions at once

During a rollout, v1 and v2 share the database, the streams and each other, so every change must work for both. A breaking change is split over releases, **expand/contract**. Renaming a column:

1. add `amount_cents`; write both, read `amount`
2. backfill; read `amount_cents`
3. stop writing `amount`
4. drop it

| Where | Safe | Breaks the other version |
| --- | --- | --- |
| migrations, which run while v1 serves | add a column, table, index | rename or drop a column, `NOT NULL` without a default |
| gRPC | add a field | renumber, retype or reuse one; `buf breaking` catches these |
| NATS events, which wait in the stream | add a field, tolerate missing ones | rename or remove one |
| the public API | add fields | remove or rename: add `/v2` instead |

### Revisions

Every install, upgrade and rollback is a numbered revision:

```sh
helm history payments                    # revisions, and which is deployed
helm get values payments --revision 3    # what one was installed with
helm rollback payments 2                 # a new revision, 4, with 2's templates and values
```

A rollback restores images and env, not the database. A failed release keeps its name, so `helm install` refuses (`cannot reuse a name`); `helm upgrade --install` works. Don't Ctrl-C a `--wait`: the release can be left `pending-install`, blocking later commands.

### Self-healing

```
kubectl delete pod wallet-…-tdsx6 --wait=false
wallet-…-gmc95   0/1   Running       its replacement, started at once
wallet-…-tdsx6   1/1   Terminating   still draining
wallet-…-vfzpr   1/1   Running       untouched
```

A Deployment counts only pods not being deleted, so the replacement and the old pod overlap. A StatefulSet waits: the new `postgres-0` needs the old one's name and disk.

## Autoscaling

The wallet's autoscaler: `{min: 2, max: 4, cpu: 70}`. It needs metrics-server:

```sh
helm repo add metrics-server https://kubernetes-sigs.github.io/metrics-server/
helm upgrade --install metrics-server metrics-server/metrics-server -n kube-system \
  --set 'args={--kubelet-insecure-tls}' --wait     # kind's self-signed kubelets; never in production
kubectl top pods
kubectl get hpa                                    # cpu: 78%/70%   2   4   4
```

**CPU is in millicores**: `1000m` is one core, so the wallet's request, `50m`, is 0.05 of one. The autoscaler counts the request as 100%: a pod using 35m is at 70%, one using 60m at 120% (with no CPU limit, a pod may use more than it requested).

**Every 15 seconds:**

```
desired = ceil( replicas now × average usage / target )
```

`replicas × average` is the total work: 4 pods at 78% is 312% of one pod. Divided by 70%, that's 4.46 pods, so 5, capped at 4. The same work on 3 pods is 104% each, and gives the same answer, so it jumps straight to the right size: from 2 pods at over 105%, to 4.

- Within 10% of the target, nothing changes.
- Up fast: at most double, or 4 more, per 15 seconds.
- Down slowly: the highest answer of the last 5 minutes.

The autoscaler sets the Deployment's `replicas`; `replicas: 2` is only the start. But `deployment.yaml` renders `replicas` on every upgrade, which puts the wallet back to 2 until the autoscaler raises it again. Leaving it out for autoscaled services would avoid that.

**More servers:** this adds pods, not machines. When nodes are full by requests, new pods stay `Pending` and a node autoscaler (Cluster Autoscaler, or Karpenter on AWS) adds a server, in a minute or three. Empty nodes are drained and removed, respecting the disruption budgets. kind's nodes are fixed: this needs a cloud cluster.

## Checking it

```sh
kubectl get pods -o wide                       # Running, 1/1, and on which node
helm status payments                           # deployed
kubectl describe pod <pod>                     # Events at the bottom: a missing Secret, an image, a probe
kubectl logs deploy/<svc> --previous           # the run that crashed
kubectl logs deploy/<svc> -c migrate           # its migrations
```

What went wrong here once:

- **`make deploy` waits forever, or a new pod crash-loops**: its config is wrong, and `kubectl logs` says how. Notification used `nats://localhost:4222` because `NOTIFICATION_NATS_URL` was missing, and in a pod, localhost is the pod. metrics-server panicked on a misspelt flag.
- **`localhost:8080` hangs up**: kind sets port mappings only when it creates a cluster, and `docker ps` shows the old one. Recreate the cluster, or `kubectl port-forward svc/gateway-public 8090:80`.

## Still to do

- Traces: there's no Jaeger in the cluster, so tracing is off.
