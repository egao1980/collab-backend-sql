# collab-backend-sql

A [`collab-protocol`](https://github.com/egao1980/collab-protocol) store in plain SQL tables on [`sql-protocol`](https://github.com/egao1980/sql-protocol), SQLite through `sql-backend-sqlite3`. Hosts, lane announcements, version reservations, the message board and the work queue live in the database file, so they survive a restart, and several store objects (threads, processes) can share one file.

**The store keeps tasks. It never runs one.**

Status: **0.6.0, alpha**. On `collab-protocol` 0.7.0: passes its conformance suite plus 16 SQL-only cases (142 in all). SQLite only for now.

License: MIT.

```lisp
(asdf:load-system "collab-backend-sql")

(collab-backend-sql:with-sql-store (store :database-name "/w/collab.db")
  (collab-protocol:announce store "fix-42" "mac" :repo "json-protocol" :path "/w/json-protocol")
  (collab-protocol:reserve-version store "json-protocol" "0.4.0" "fix-42")
  (collab-protocol:post-task store "Run the suite on Windows." "fix-42" :needs '(:os "windows")))

;; later, in another process on the same file
(collab-backend-sql:with-sql-store (store :database-name "/w/collab.db")
  (collab-protocol:take-task store "win-1" :offers '(:os "windows")))
```

Every op is the protocol's: see the collab-protocol README for what each one does.

## API

- `(make-sql-store &key database-name connection clock lease busy-timeout poll-interval ensure-schema)` → a `sql-store` (a `collab-protocol:collab-store`).
  - `database-name`: a SQLite file, opened here and closed by `close-store`. Or `connection`: an open `sql-protocol` `:sqlite3` connection that the caller keeps. Exactly one of the two.
  - `clock`, `lease`: as for `make-memory-store` (default `get-universal-time`, 300 s).
  - `busy-timeout`: milliseconds a writer waits for another connection's lock (default 5000).
  - `poll-interval`: seconds between board reads while `wait-messages` waits for posts made through other connections (default 1/4).
  - `ensure-schema` (default T): create the tables when they are missing. With NIL the database must have them already; one of schema 4 can be read so, and is left as it is.
- `(close-store store)`, `(with-sql-store (var &rest args) &body body)`.
- `(sql-store-connection store)`, `(sql-store-poll-interval store)`.
- `(ensure-schema connection)` → the version. `(schema-version connection)` → the version in the database or NIL. `+schema-version+` = 5.

## How it stores

- One table per record kind (`collab_host`, `collab_lane`, `collab_reservation`, `collab_published`, `collab_message`, `collab_task`), `collab_counter` with the last cursor and task id handed out, and `collab_schema` with the version. `ensure-schema` is idempotent: run it on every open, from any number of connections. It brings an older file up to date in one transaction.
- Schema 2 (0.2.0): `collab_lane` has one row per (lane, item), as collab-protocol 0.3.0 wants; a schema 1 file keeps its rows. A 0.1 store refuses a schema 2 file (`schema-version-mismatch`).
- Schema 3 (0.3.0): `collab_counter`, seeded from the highest cursor and task id, so `delete-message` and `delete-task` never free a number for reuse. A 0.2 store refuses a schema 3 file.
- Schema 4 (0.4.0): replies, keys and expiry on `collab_message`; `collab_reader` (what each lane on a host has read up to) and `collab_reading` (who got which message). Existing records stay. A 0.3 store refuses a schema 4 file: keep a copy of the file to go back.
- Schema 5 (0.6.0): `bid_call` and `bids` on `collab_task`, for tasks that ask for bids (collab-protocol 0.7.0); NULL for every other task. Existing records stay. A 0.5 store refuses a schema 5 file: keep a copy of the file to go back.
- `delete-message`, `delete-task` and `delete-reservation` (collab-protocol 0.4.0) each check and delete in one transaction.
- Every op that writes runs in one transaction begun IMMEDIATE, so read-check-write ops such as `take-task` and `reserve-version` are atomic against every other connection on the file. Conditions are signalled after the commit.
- Plain data (offers, pids, needs, data, topics) is stored as S-expression text and read back with `sexp-protocol`'s safe reader: nothing is evaluated, and only keywords are read as symbols.
- Times are SQL numbers: integers stay exact, other reals come back as double floats.
- `store-records` (collab-protocol 0.6.0, 0.5.0 here): every record as plain data with cursors, task ids and read marks, in one read transaction, so a server may be writing to the file. Changes nothing. To look into a file without bringing its schema up to date, open it with `:ensure-schema nil`.
- Expired lanes and reservations are filtered out by the queries and replaced by the next write.
- `wait-messages` wakes at once for a post through the same store object, and within `poll-interval` for a post through another one.

## Conditions

- `sql-store-error` (a `collab-protocol:collab-error`, reader `sql-store-error-message`): bad arguments to `make-sql-store`, a driver other than SQLite, a stored value that is not plain data.
- `schema-version-mismatch` (readers `-found`, `-supported`): the database has a newer schema version, or none when `ensure-schema` is NIL. Nothing is changed.
- The collab conditions (`version-held`, `task-not-held`, …) and their restarts are the protocol's own. `sql-protocol` errors from the database pass through.

## Tests

```bash
cl-repo test collab-backend-sql
```
