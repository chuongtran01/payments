# Cleanup: what can be removed

Candidates to review at the end.

The wallet's direct transfer is gone: transfers run as sagas, and the hold
tests (`holds_test.go`) cover what its tests did. So are the wallet's HTTP
routes the gateway calls over gRPC: what's left of `http.go` is what the
gateway proxies (entries, statements, FX) and finance's trial balance.

`HoldService` takes the user from the request's `owner_id`, and holds money
only in a wallet that user owns (`TestHoldNeedsTheOwner`). That `owner_id` is
the right user is up to the transfer service, the only caller mTLS lets in.

## Not removable, but worth fixing at the same time

- `000005_holds` up migration: add `ON CONFLICT DO NOTHING` on the `holds`
  system accounts so it can be re-run.
