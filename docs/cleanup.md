# Cleanup: what can be removed

Candidates to review at the end. Nothing here has been removed yet.

Transfers now run as sagas (transfer service → wallet `Hold`/`Capture`/`Release`).
The gateway no longer calls the wallet's direct transfer, and the saga never
did, so the old path is only reachable by calling the wallet service directly.

## 1. The wallet's direct transfer

A back door: it moves money in one transaction, with no transfer record and no
step history.

| Piece | Where |
|---|---|
| `Store.Transfer` (locks both wallets, one ledger transaction, outbox event) | `internal/wallet/transfer.go` |
| `Service.Transfer` and the `Transfer` result type | `internal/wallet/service.go` (~150-210) |
| `GRPCServer.Transfer` | `internal/wallet/grpc.go` (~106) |
| `Transfer` RPC, `TransferRequest`, `TransferResponse` | `proto/wallet/v1/wallet.proto`, then `make generate` |
| `Transfer` entry in the retry policy | `internal/wallet/walletclient/client.go` (~36, and the comment above it) |
| Wallet HTTP transfer route | `internal/wallet/http.go` (~91) |
| Leftover `Transfer` doc comment on `Deposit` | `proto/wallet/v1/wallet.proto` (~38) |

Notes:
- Removing the RPC makes `buf breaking` fail. That is expected here.
- Keep `walletevents.TransferCompleted`: `SettleHold` still enqueues it on capture.
- Keep `Store.Transfer` until the hold tests cover the same ground (see below).

## 2. Part of the wallet's HTTP layer

`internal/wallet/http.go` can't go as a whole: the gateway proxies statements
(`statement.csv`) and FX (`/v1/fx/`) to it, and finance's trial balance is on
its internal port. What the gateway serves over gRPC instead is duplicated
here, and can go, with its cases in `http_test.go`:

- `POST /v1/wallets`, `GET /v1/wallets/{id}`, `/balance`, `/deposits`, `/entries`
- `POST /v1/transfers` (part of section 1)

Check nothing else (scripts, `api/*.http`) calls those on the wallet's port
first.

## 3. Tests

- `internal/wallet/transfer_test.go`: concurrent transfers and deadlock-free
  lock ordering.
- Transfer cases in `grpc_test.go` and `events_test.go`.

Before deleting, port the useful cases to holds. `books_test.go` already
places, captures and releases holds under load, and the books balance, and
reconciliation's `holds_account` check compares the `holds` account with the
`held` rows. Still missing:
- Repeating a capture or release changes nothing.
- Insufficient funds; capture into a frozen or other-currency wallet.
- Capture vs release racing on the same hold.

## 4. Unused settings

- `WalletAddr` in notification and webhook (`cmd/notification/config.go`, `cmd/webhook/config.go`): read, never used. `NOTIFICATION_WALLET_ADDR` is also set in `docker-compose.yml`.

## Not removable, but worth fixing at the same time

- `000005_holds` up migration: add `ON CONFLICT DO NOTHING` on the `holds`
  system accounts so it can be re-run.
- `HoldService` takes `owner_id` from the request. Only the transfer service
  may call it now (mTLS), so it's trusted, but the wallet could check the owner
  itself.
- Capture reads `Frozen` without locking the receiver (`SettleHold`,
  `internal/wallet/holds.go`): a wallet frozen meanwhile can still be paid.
- `GET /internal/users/{id}` on the auth service: a malformed ID returns the
  raw parse error, a 500, not a 400 or 404.
- The chart renders `replicas` for the wallet, which has an autoscaler (`deploy/helm/payments/templates/deployment.yaml`): every `helm upgrade` puts it back to 2 until the autoscaler raises it again. Leave `replicas` out when `autoscaling` is set.
- Typos: "evetns" in the webhook consumer's description (`internal/webhook/fanout.go`, stored in NATS), "transfeer" in `proto/wallet/v1/wallet.proto` (then `make generate`), and "tranfer's", "transfeer", "breeaks" in `cmd/chaos`.
