# Database roles

A service needs to read and write its rows. It never needs to change its schema, read another service's data, or rewrite the ledger. So it doesn't connect as a superuser: each database has two roles, and the service runs as the weaker one. If its password leaks, Postgres refuses the rest.

The roles and grants are in `deploy/postgres`, which Postgres runs once, when its data volume is created.

## Two roles per database

| Role | Used by | May |
| --- | --- | --- |
| `wallet_owner` | `wallet-migrate` | Everything in `wallet`: it owns the database, and every table its migrations create |
| `wallet_app` | the wallet service | `SELECT`, `INSERT`, `UPDATE`, `DELETE` on tables in `wallet`; nothing else |
| `payments` | you, and tests | Everything, everywhere: the superuser. No service uses it |

The same goes for `auth`, `transfer`, `notification` and `webhook`. Each `*-migrate` service in Compose connects as the owner; each service as the app.

## The grants

```sql
-- 00-roles.sql
CREATE ROLE wallet_owner LOGIN PASSWORD 'wallet_owner';
CREATE ROLE wallet_app   LOGIN PASSWORD 'wallet_app';

-- 01-create-databases.sql
CREATE DATABASE wallet OWNER wallet_owner;
REVOKE CONNECT ON DATABASE wallet, auth, … FROM PUBLIC;
GRANT CONNECT ON DATABASE wallet TO wallet_app;

\connect wallet
ALTER DEFAULT PRIVILEGES FOR ROLE wallet_owner IN SCHEMA public
    GRANT SELECT, INSERT, UPDATE, DELETE ON TABLES TO wallet_app;
```

- **`REVOKE CONNECT … FROM PUBLIC`**: by default every role may connect to every database. Now `wallet_app` connects to `wallet` only, and `auth_app` can't connect to it at all. An owner can always connect to its own database.
- **Default privileges**: every table `wallet_owner` creates, in this migration or a later one, `wallet_app` may read and write. No migration has to remember a `GRANT`. They only cover tables the owner creates: a table a superuser creates gets none.
- **No `CREATE`, `ALTER`, `DROP` or `TRUNCATE`** for the app role: it changes rows, never the schema.

## Taking more away

A migration can narrow what the app may do on one table:

```sql
-- wallet 000009: the ledger is append-only. The triggers say so, and now
-- the role does too: even with the triggers off, it can't rewrite history.
REVOKE UPDATE, DELETE ON transactions, entries FROM wallet_app;

-- auth 000003: auth_app reads users' roles, and can't grant one.
REVOKE UPDATE ON users FROM auth_app;
```

Switching triggers off (`SET session_replication_role = replica`) needs a superuser too, so `wallet_app` can't do that either. `internal/wallet/role_test.go` connects as `wallet_app` and checks that Postgres refuses each of these, with `insufficient_privilege`.

## Users' roles

Not to be confused with database roles: a user can have roles too, in `auth`'s `users.roles` (only `reviewer`, so far). Auth puts them in the access token, and `authn.RequireRole` checks them. Reviewing a held transfer needs the `ops` certificate and a reviewer's token (see [mtls.md](mtls.md)).

auth_app can't grant one, so an admin does, by hand:

```sh
docker compose exec postgres psql -U payments -d auth \
  -c "UPDATE users SET roles = '{reviewer}' WHERE email = 'dana@example.com'"
```

It takes effect with the user's next access token, from signing in or refreshing: within 15 minutes, by default.

## Starting over

Postgres runs `deploy/postgres` only on an empty volume. To pick up a change there, delete the volume, and with it all local data:

```sh
docker compose down -v
```

Tests start a fresh Postgres each run, with the same scripts and the database's owner running the migrations, as in Compose.

## In production

The passwords would come from a secret manager, or the services would sign in with short-lived credentials (IAM authentication, Vault's database engine) instead of passwords at all. The split stays the same.
