# Profiling

Metrics say a service is slow; a profile says where. Go's profiler, `net/http/pprof`, samples a running service: which functions use the CPU, which allocate, what every goroutine is waiting on. The gateway, wallet and transfer serve it from `internal/platform/debug`.

## Where it is

| Service | Port | Profiler |
| --- | --- | --- |
| gateway | 9088 | `https://gateway:9088/internal/debug/pprof/` |
| wallet | 9091 | `https://wallet:9091/internal/debug/pprof/` |
| transfer | 9083 | `https://transfer:9083/internal/debug/pprof/` |

Each service serves its own, on its internal port, over mTLS, for the `ops` certificate only (`mtls.Allow("ops")`). The gateway never routes `/internal/` to the others: a profile shows code paths and can dump memory, so it's never public. Any other certificate gets 403, and so does the public port.

`debug.Handler` is mounted on our own muxes. Importing `net/http/pprof` also registers it on `http.DefaultServeMux`, which none of our servers use, and none ever should.

## Taking a profile

```sh
ops="--cacert secrets/tls/ops/ca.pem --cert secrets/tls/ops/cert.pem --key secrets/tls/ops/key.pem"

# 20 s of CPU: start load first, or it only sees the idle service
curl -s ${=ops} --connect-to ::localhost: -o /tmp/wallet.pprof \
  "https://wallet:9091/internal/debug/pprof/profile?seconds=20"

# every allocation since the service started
curl -s ${=ops} --connect-to ::localhost: -o /tmp/gateway-allocs.pprof \
  "https://gateway:9088/internal/debug/pprof/allocs"

# every goroutine, and what it's waiting on, as text
curl -s ${=ops} --connect-to ::localhost: \
  "https://transfer:9083/internal/debug/pprof/goroutine?debug=2"
```

`${=ops}` splits the flags in zsh; in bash, `$ops`. `--connect-to ::localhost:` asks for the name in the service's certificate while connecting to localhost.

| Profile | Shows |
| --- | --- |
| `profile?seconds=N` | CPU: where time goes, sampled 100 times a second |
| `allocs` | memory allocated, by where, since start: `alloc_space` bytes, `alloc_objects` count |
| `heap` | memory still in use, by where it was allocated |
| `goroutine` | every goroutine's stack: leaks and stuck calls |
| `mutex` · `block` | waiting on locks and channels; empty unless the rates are turned on |
| `trace?seconds=N` | every scheduling event, for `go tool trace` |

## Reading one

```sh
go tool pprof -top -nodecount=10 /tmp/wallet.pprof
go tool pprof -top -cum -show 'payments/internal/wallet\.' /tmp/wallet.pprof
go tool pprof -sample_index=alloc_space -top /tmp/gateway-allocs.pprof

# flame graph and source, in the browser, while it runs
go tool pprof -no_browser -http localhost:8090 /tmp/gateway-allocs.pprof
```

- `flat` is time in the function itself, `cum` with everything it calls. `-cum` sorts by it, so callers like a handler come first.
- `Total samples = 40ms (0.2%)` over 20 s means the service was idle. A profile only shows the load it saw.
- A CPU profile has only `samples` and `cpu`; `alloc_space` needs the `allocs` profile.
- `-show` keeps only matching functions. With no load, ours never ran, so nothing matches.

## Benchmarks

A profile finds a cost; a benchmark proves a fix. The gateway's proxy allocated a 32 KB copy buffer for every response, at the top of its `allocs` profile. `BufferPool` in `internal/gateway/proxy.go` reuses them from a `sync.Pool`:

```sh
go test -short -run '^$' -bench Proxy -benchmem -count 10 ./internal/gateway > /tmp/new.txt
go tool benchstat /tmp/old.txt /tmp/new.txt
```

| | Before | After | |
| --- | --- | --- | --- |
| time per request | 46.24 µs | 41.90 µs | −9.39% |
| memory per request | 48.10 KiB | 16.66 KiB | −65.36% |
| allocations per request | 128 | 127 | |

Run each side 10 times: benchstat reports the change only when it's bigger than the noise, with its p-value.
