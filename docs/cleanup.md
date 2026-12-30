# Cleanup: what can be removed

Candidates to review at the end.

The wallet's direct transfer is gone: transfers run as sagas, and the hold
tests (`holds_test.go`) cover what its tests did. So are the wallet's HTTP
routes the gateway calls over gRPC: what's left of `http.go` is what the
gateway proxies (entries, statements, FX) and finance's trial balance.

## Not removable, but worth fixing at the same time

- `000005_holds` up migration: add `ON CONFLICT DO NOTHING` on the `holds`
  system accounts so it can be re-run.
- `HoldService` takes `owner_id` from the request. Only the transfer service
  may call it now (mTLS), so it's trusted, but the wallet could check the owner
  itself.
