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
| `GRPCServer.Transfer` | `internal/wallet/grpc.go` (~105) |
| `Transfer` RPC, `TransferRequest`, `TransferResponse` | `proto/wallet/v1/wallet.proto`, then `make generate` |
| `Transfer` entry in the retry policy | `internal/wallet/walletclient/client.go` (~35, and the comment above it) |
| Wallet HTTP transfer route | `internal/wallet/http.go` (~224) |
| Leftover `Transfer` doc comment on `Deposit` | `proto/wallet/v1/wallet.proto` (~35) |

Notes:
- Removing the RPC makes `buf breaking` fail. That is expected here.
- Keep `walletevents.TransferCompleted`: `SettleHold` still enqueues it on capture.
- Keep `Store.Transfer` until the hold tests cover the same ground (see below).

## 2. The wallet's HTTP layer

`internal/wallet/http.go` and `http_test.go`, registered at `cmd/wallet/main.go`
(`wallet.NewHandler(svc, keys).Register(api)`). The gateway's REST layer plus
gRPC replaces it. Check nothing else (scripts, `api/*.http`) calls the wallet's
HTTP port before deleting.

## 3. Possible leftovers in the gateway

- `transferJSON` in `internal/gateway/wallet.go` (~38): likely unused now that
  the transfer handler is gone. Check with `go vet` / a grep.

## 4. Tests

- `internal/wallet/transfer_test.go`: concurrent transfers and deadlock-free
  lock ordering.
- Transfer cases in `grpc_test.go` and `events_test.go`.

Before deleting, port the useful cases to holds. There are no hold tests yet:
- Place, capture and release; repeating each call changes nothing.
- Insufficient funds; capture into a frozen or other-currency wallet.
- Capture vs release racing on the same hold.
- The `holds` account balance equals the sum of `held` rows.

## Not removable, but worth fixing at the same time

- `000005_holds` up migration: add `ON CONFLICT DO NOTHING` on the `holds`
  system accounts so it can be re-run.
- `HoldService` is unauthenticated and takes `owner_id` from the request.
- Capture reads `Frozen` without locking the receiver.
- `GET /internal/users/{id}` on the auth service (`internal/auth/http.go`) has
  no auth check: anyone who can reach the auth service's port can look up any
  user, email included. The gateway doesn't route `/internal/`, so it's closed
  from outside, but nothing stops a caller inside the network. Also, a malformed
  ID returns the raw parse error (likely a 500, not a 404).
