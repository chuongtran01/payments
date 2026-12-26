# Scheduled jobs and leader election

Some work should happen on a schedule, once, however many replicas of a service run: the wallet's nightly reconciliation, for one. Every replica **campaigns** to lead; the one that wins runs the jobs, the rest wait. Postgres decides who wins, so the replicas never talk to each other.

The code is in `internal/platform/jobs`: `Elector` (leader.go) picks the leader, `Runner` (jobs.go) runs the jobs.

```go
runner := jobs.NewRunner(pool, logger, jobs.Job{
	Name: "reconcile", Every: 24 * time.Hour, At: 2 * time.Hour,
	Run:  wallet.ReconcileJob(store, logger),
})
elector := jobs.NewElector(cfg.DatabaseURL, "wallet-jobs", logger)
go elector.Run(ctx, runner.Run) // runner.Run is what the leader does
```

## The lock

The leader is the replica whose database session holds an **advisory lock**: `pg_advisory_lock(hashtext('wallet-jobs'))`. It locks a name, not a row.

- One session holds it at a time. Others asking for it wait inside Postgres.
- It belongs to the session. When the session ends, closed, crashed or cut off, Postgres releases it and hands it to the next session waiting.

## A campaign

```mermaid
sequenceDiagram
    participant A as replica A
    participant B as replica B
    participant P as Postgres
    A->>P: pg_advisory_lock('wallet-jobs')
    P-->>A: granted: A leads, runs the jobs
    B->>P: pg_advisory_lock('wallet-jobs')
    Note over B,P: B waits
    loop every Retry
        A->>P: ping
    end
    Note over A: A shuts down: stops its jobs, waits for them, closes its session
    P-->>B: granted: B leads
```

Each replica runs `Elector.Run`, which loops on `campaign`:

1. Open a **connection of its own**, not one from the pool: the pool would hand the session, and the lock with it, to other code.
2. `pg_advisory_lock` blocks until the lock is free. Every replica but the leader sits here, waiting, without polling.
3. Got it: set the `jobs_leader` gauge to 1, and start `lead` (`Runner.Run`) with a context of its own.
4. Every `Retry` (5 s), ping the session. If the ping fails, the lock may be gone: step down.
5. Stepping down, the defers run in reverse: cancel `lead`, **wait for it to return**, then close the connection, which lets the lock go. So in a clean handover, the next leader starts only after this one's jobs have stopped.

If `campaign` fails (no database, a lost session), `Run` logs it, waits `Retry`, and campaigns again, joining the back of the queue.

A leader keeps leading, between runs too, until it shuts down or loses its session. On a healthy system one replica leads for days.

| What happens to the leader | How the lock goes |
|---|---|
| Shuts down (SIGTERM) | `ctx` is cancelled: jobs stop, then the session closes. The next replica leads within milliseconds |
| Crashes | The connection drops, Postgres ends the session |
| Network cut | Postgres notices the dead session and releases the lock. The old leader's ping fails, and it stops its jobs |

## Each slot runs once

A network cut can leave two leaders for a moment: Postgres has given the lock to someone else before the old leader's ping fails. So the lock isn't the only guard. Before running a job, the runner claims its slot:

```sql
INSERT INTO job_runs (job, slot) VALUES ($1, $2)
ON CONFLICT (job, slot) DO NOTHING RETURNING id
```

The first insert wins; anyone else gets no row and skips. The row then records the run: `running`, then `succeeded` or `failed`, with a JSON `summary`.

The lock picks one leader nearly always; `UNIQUE (job, slot)` makes sure of it where it counts.

## The schedule

`Job.Next(t)` is the next slot after `t`: `At` past a multiple of `Every`, counted from midnight UTC. Every replica works out the same slots from the clock alone. `Every` should divide a day (1 h, 6 h, 24 h), or the slots drift from day to day.

A run gets a deadline of the next slot, so runs of one job never overlap.

## Watching it

- `jobs_leader`: 1 on the leader, 0 elsewhere. Summed over replicas it should be 1.
- `job_runs_total{job, status}`: runs, by whether they succeeded.
- `job_runs` in the service's database: every run, and what it found.
- Logs: `waiting to lead`, `leading`, `stepping down`, `job succeeded` / `job failed`.

The wallet's reconcile job also reports `reconciliation_discrepancies`, read from its last run; `make reconciliation` lists what it found. Compose runs it every 15 s (`WALLET_RECONCILE_EVERY`) to watch it work; the default is daily at 02:00 UTC.
