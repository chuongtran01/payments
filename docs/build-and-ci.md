# Images, Compose and CI

## The image

One `Dockerfile` builds every service: `docker build --build-arg SERVICE=wallet .`

| Stage | What it does |
|---|---|
| `build` (`golang:alpine`) | Downloads modules (cached while `go.mod` is unchanged), then builds `./cmd/$SERVICE`: static (`CGO_ENABLED=0`), stripped, no local paths (`-trimpath`), stamped with `VERSION` |
| final (`distroless/static:nonroot`) | Only the binary, CA certificates and time zones. No shell, no package manager, not root |

- **Health**: `HEALTHCHECK` runs `/service -healthcheck`, since there's no `curl`
  in the image. Compose's `service_healthy` relies on it.
- **Migrations** are embedded in the binary: `/service -migrate` applies them and
  exits. No `migrate` tool in production.
- **`.dockerignore`** lets in only `go.mod`, `go.sum`, `cmd/`, `db/`, `gen/` and
  `internal/`, minus tests. Secrets never reach the build, and editing a test or
  the README doesn't rebuild anything.

## Compose

`docker compose up` starts the infrastructure only. `--profile app` adds every
service from its image:

```sh
docker compose --profile app up -d --build --wait
```

- **Each service** merges `x-service`: the `app` profile, restart unless stopped,
  read-only filesystem, no Linux capabilities, `no-new-privileges`.
- **Each database service has a `-migrate` job**: its own image with `-migrate`,
  run once Postgres is healthy. The service waits for it to exit 0
  (`service_completed_successfully`). Stopped migrate containers are expected.
- **Addresses use service names** (`postgres:5432`, `wallet:9081`): inside a
  container, `localhost` is the container itself.
- **Keys** are Compose secrets, mounted at `/run/secrets/`: the private key only
  into `auth`, the public one into the services that verify tokens. `make keys`
  creates them.
- **Variables from your shell** reach a container only through `${…}` in the
  file: `GATEWAY_IP_LIMIT` and `WEBHOOK_RETRY_SCHEDULE` are passed that way.

## CI

`.github/workflows/ci.yml` runs on every pull request and every push to main, unless only `docs/`, `README.md`, `api/` or `scripts/` changed, and on main every morning at 06:00 UTC.

```mermaid
flowchart LR
    lint --> images
    test --> loadtest --> images
    test --> images
    integration --> images
```

| Job | Runs |
|---|---|
| `lint` | `go vet`, staticcheck, `go mod verify`, govulncheck, `buf lint`; on pull requests, `buf breaking` against the base branch |
| `test` | `make test` |
| `integration` | `make test-race` (testcontainers on the runner's Docker) |
| `loadtest` | the whole stack in Compose, then k6; prints the Compose logs if it fails |
| `images` | one image per service, in parallel, only after every check passed; not on the morning run |

- **Images**: pull requests only build them. Main pushes them to
  `ghcr.io/<owner>/payments/<service>:<commit sha>`, with the built-in
  `GITHUB_TOKEN`: no secret to manage. Layers are cached in GitHub's cache, per
  service.
- **Permissions**: the token can only read the code, except in `images`, which
  may also write packages.
- **Actions are pinned by commit SHA**, with the version in a comment: a moved
  tag can't change what runs.
- **Concurrency**: a new push to a pull request cancels its running workflow;
  every commit on main gets a full run.

## Vulnerabilities and upgrades

- **Found**: govulncheck fails `lint` if our code calls a known vulnerability.
  New ones are found in code that hasn't changed, so main is checked every
  morning too.
- **Fixed** by hand: `go get <module>@<fixed version>` (govulncheck says which),
  `go mod tidy`, then `go tool govulncheck ./...`.

## Adding a service

What the webhook service needed:

1. `cmd/<service>/` with `-migrate` and `-healthcheck` flags, like the others.
2. `db/<service>/migrations/` and queries, an entry in `sqlc.yaml`, and the
   database in `deploy/postgres/01-create-databases.sql`.
3. In `docker-compose.yml`: the service and its `-migrate` job.
4. Its name in the `images` matrix in `ci.yml`.
5. A `run-<service>` target in the `Makefile`, and a scrape target in
   `deploy/prometheus/prometheus.yml`.
6. A route in the gateway, if it has a public API.

The `Dockerfile` needs nothing.
