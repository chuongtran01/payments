# Mutual TLS between services

Being inside our network proves nothing. Every call from one of our services to another is over **mutual TLS**: both sides show a certificate from our CA, with their name in it, and each checks the other's. The name is then what decides who may call what.

The code is in `internal/platform/mtls`: `Load`, `Server` and `Client` (mtls.go) build the TLS configs, `Allow` and `Authorize` (authz.go) check the caller's name. `devca` issues the certificates.

## The files

`make certs` makes a new CA, and a directory for each name in `secrets/tls` (gitignored), valid for a week:

| File | What it is | Who sees it |
| --- | --- | --- |
| `ca.pem` | The CA's certificate: the only issuer we trust | Everyone |
| `cert.pem` | This service's certificate: its name, its public key, signed by the CA | Whoever it talks to |
| `key.pem` | This service's private key: proves the certificate is its own | Only itself (mode 0600) |

The CA's own private key only ever lives in memory. Once `make certs` exits, nobody can issue a certificate our services trust. To renew, run it again and restart the services.

Compose mounts each service's directory as a secret of its own (`wallet_tls` → `/run/secrets/wallet_tls`), so a service holds its own key and no one else's. `<SERVICE>_TLS_DIR` says where to find it.

## A call

```mermaid
sequenceDiagram
    participant T as transfer
    participant W as wallet
    T->>W: hello
    W-->>T: cert.pem (wallet), signed with key.pem
    Note over T: signed by our CA? named wallet?
    T->>W: cert.pem (transfer), signed with key.pem
    Note over W: signed by our CA?
    Note over T,W: encrypted from here
    T->>W: HoldService.Hold
    Note over W: Authorize: may transfer call HoldService?
```

Two checks, in order:

1. **The handshake: who are you?** `Server()` requires a client certificate from our CA (`RequireAndVerifyClientCert`); `Client(name)` requires the server's to be from our CA, and named `name`, whatever address it dialled. No certificate, or one from another CA, and the connection never opens.
2. **Authorization: may you do this?** The caller's name is the one DNS name in its verified certificate (`mtls.Peer`). A known service on the wrong route gets 403, or `PermissionDenied` over gRPC. The name is put in the context (`mtls.PeerFrom`) and on every log line.

TLS 1.3 only: we control both ends.

## Who may call what

| Server | Port | Route | Callers |
| --- | --- | --- | --- |
| wallet (gRPC) | 9081 | `wallet.v1.WalletService` | gateway |
| | | `wallet.v1.HoldService` | transfer |
| | | `grpc.health.v1.Health` | gateway, transfer |
| wallet | 9091 | `/internal/` (trial balance, profiler) | ops |
| transfer | 9083 | `/internal/` (approve, reject, profiler) | ops |
| gateway | 9088 | `/internal/debug/` (profiler) | ops |
| auth | 9082 | `/internal/` (a user, for their email) | notification |

A gRPC service missing from `Authorize`'s map can't be called at all. The internal HTTP routes are served only on the internal port, over TLS: on the public port `r.TLS` is nil, so `Allow` refuses them.

`ops` isn't a service: it's the certificate for people and tools doing operations work, like approving a transfer held for review.

## Calling as ops

```sh
curl --cacert secrets/tls/ops/ca.pem \
     --cert   secrets/tls/ops/cert.pem \
     --key    secrets/tls/ops/key.pem \
     --connect-to wallet::localhost:9091 \
     "https://wallet:9091/internal/trial-balance.csv?date=$(date -u +%F)"
```

`--connect-to` asks for `wallet`, the name in the wallet's certificate, while connecting to localhost.

## In production

`devca` is for development and tests. In production the certificates would come from cert-manager, Vault or a service mesh, and be renewed before they expire, without a restart. The code only reads three files from a directory, so it doesn't care where they came from.
