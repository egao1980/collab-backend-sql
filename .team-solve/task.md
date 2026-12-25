---
system: collab-backend-sql
test-system: collab-backend-sql/tests
brief: README.md
---

# collab-backend-sql#3: PostgreSQL and MySQL for sql-store

Implement the "Server brief (#3)" section of README.md in `src/` (store.lisp, schema.lisp, codec.lisp as needed).

Spec: `tests/server-test.lisp` (8 cases) and the collab-protocol conformance suite, run once per server named in the environment (`tests/servers.lisp`, `run-suites` in `tests/support.lisp`). The existing SQLite cases stay green.

The verdict needs a live server. Without `COLLAB_SQL_TEST_POSTGRES` the server cases skip and the run proves nothing.

Slice 1 (now): PostgreSQL. Run every step with

```bash
export COLLAB_SQL_TEST_POSTGRES='(:host "localhost" :port <port> :database-name "postgres" :username "<user>")'
```

A throwaway server: `initdb -D <dir> -U collab --auth=trust -E UTF8`, then `pg_ctl -D <dir> -l <dir>.log -o "-p 54329 -k <dir-parent> -c listen_addresses=localhost" start`; `pg_ctl -D <dir> stop` and delete `<dir>` at the end.

Slice 2 (later): MySQL, the same cases with `COLLAB_SQL_TEST_MYSQL` set. The MySQL test harness (`CREATE DATABASE`, connect with `:database-name`) has not run against a server yet: a harness fix there is shape-only.

Before the contract (main at 0.3.0, PostgreSQL 16 from Homebrew): 110 cases pass with no server set (8 skip); with Postgres set, the 8 server cases and every Postgres conformance case fail on `sql-store-error` ("works on SQLite only").
