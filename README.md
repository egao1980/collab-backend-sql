# collab-backend-sql

`collab-protocol` store on `sql-protocol` (SQLite by default): presence, version reservations, the message board and the work queue in plain SQL tables, so they survive a restart.

Status: skeleton. Work starts after the `collab-protocol` slice 1 contract lands; it runs the protocol's conformance suite against its own store.

License: MIT.
