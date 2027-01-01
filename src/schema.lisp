(in-package #:collab-backend-sql)

;;; Schema, version 5. Plain tables, one per record kind. collab_schema
;;; holds the version: ENSURE-SCHEMA runs the steps of +MIGRATIONS+ above the
;;; recorded version and records the new one, so it is safe to run on every
;;; open. A later version adds its steps to +MIGRATIONS+.
;;;
;;; Tables
;;; ------
;;; collab_host         id → os, arch, offers (data), last_seen
;;; collab_lane         (lane, item) → host, repo, path, branch, pids (data),
;;;                     state, expires_at, ttl; item NULL is a key of its own
;;;                     (version 2; version 1 was keyed by lane)
;;; collab_reservation  (repo, version) → lane, expires_at
;;; collab_published    (repo, version) → cursor of the board message
;;; collab_message      cursor → time, topic (data), kind, text, author,
;;;                     host, data
;;; collab_task         id → what, asker, asker_host, item, needs, data,
;;;                     state, taker, taker_host, outcome, log, ref,
;;;                     posted_at; bid_call, bids (data, version 5)
;;; collab_counter      name ('message', 'task') → the last cursor or id
;;;                     handed out, kept when rows are deleted (version 3)
;;;
;;; Rows are never read for anything but their values: no column holds
;;; code, and no op acts on a message's or a task's text or data.

(defconstant +schema-version+ 5
  "The collab schema version this store writes.")

(defconstant +oldest-read-schema+ 4
  "The oldest version whose records a store reads without ENSURE-SCHEMA: what
came after it are columns that are NULL for its records.")

(defparameter +migrations+
  '((1
     "CREATE TABLE IF NOT EXISTS collab_host (
  id TEXT NOT NULL PRIMARY KEY,
  os TEXT,
  arch TEXT,
  offers TEXT,
  last_seen NUMERIC NOT NULL
)"
     "CREATE TABLE IF NOT EXISTS collab_lane (
  lane TEXT NOT NULL PRIMARY KEY,
  host TEXT NOT NULL,
  repo TEXT,
  path TEXT,
  item TEXT,
  branch TEXT,
  pids TEXT,
  state TEXT NOT NULL,
  expires_at NUMERIC NOT NULL,
  ttl NUMERIC NOT NULL
)"
     "CREATE INDEX IF NOT EXISTS collab_lane_host_idx ON collab_lane (host)"
     "CREATE TABLE IF NOT EXISTS collab_reservation (
  repo TEXT NOT NULL,
  version TEXT NOT NULL,
  lane TEXT NOT NULL,
  expires_at NUMERIC NOT NULL,
  PRIMARY KEY (repo, version)
)"
     "CREATE INDEX IF NOT EXISTS collab_reservation_lane_idx ON collab_reservation (lane)"
     "CREATE TABLE IF NOT EXISTS collab_published (
  repo TEXT NOT NULL,
  version TEXT NOT NULL,
  cursor INTEGER NOT NULL,
  PRIMARY KEY (repo, version)
)"
     "CREATE TABLE IF NOT EXISTS collab_message (
  cursor INTEGER NOT NULL PRIMARY KEY,
  time NUMERIC NOT NULL,
  topic TEXT NOT NULL,
  kind TEXT NOT NULL,
  text TEXT NOT NULL,
  author TEXT,
  host TEXT,
  data TEXT
)"
     "CREATE INDEX IF NOT EXISTS collab_message_topic_idx ON collab_message (topic, cursor)"
     "CREATE TABLE IF NOT EXISTS collab_task (
  id INTEGER NOT NULL PRIMARY KEY,
  what TEXT NOT NULL,
  asker TEXT NOT NULL,
  asker_host TEXT,
  item TEXT,
  needs TEXT,
  data TEXT,
  state TEXT NOT NULL,
  taker TEXT,
  taker_host TEXT,
  outcome TEXT,
  log TEXT,
  ref TEXT,
  posted_at NUMERIC NOT NULL
)"
     "CREATE INDEX IF NOT EXISTS collab_task_state_idx ON collab_task (state, id)")
    (2
     ;; announcements per (lane, item): collab-protocol 0.3.0. NIL is an item of
     ;; its own, so the key is kept by the writers (delete, then insert, in one
     ;; transaction), not by a unique index
     "CREATE TABLE collab_lane_2 (
  lane TEXT NOT NULL,
  host TEXT NOT NULL,
  repo TEXT,
  path TEXT,
  item TEXT,
  branch TEXT,
  pids TEXT,
  state TEXT NOT NULL,
  expires_at NUMERIC NOT NULL,
  ttl NUMERIC NOT NULL
)"
     "INSERT INTO collab_lane_2 (lane, host, repo, path, item, branch, pids, state, expires_at, ttl)
 SELECT lane, host, repo, path, item, branch, pids, state, expires_at, ttl FROM collab_lane"
     "DROP TABLE collab_lane"
     "ALTER TABLE collab_lane_2 RENAME TO collab_lane"
     "CREATE INDEX IF NOT EXISTS collab_lane_host_idx ON collab_lane (host)"
     "CREATE INDEX IF NOT EXISTS collab_lane_lane_idx ON collab_lane (lane, item)")
    (3
     ;; deletes by id (collab-protocol 0.4.0): cursors and task ids are never
     ;; reused, so the last one handed out is kept apart from the rows
     "CREATE TABLE collab_counter (
  name TEXT NOT NULL PRIMARY KEY,
  value INTEGER NOT NULL
)"
     "INSERT INTO collab_counter (name, value)
 SELECT 'message', COALESCE(MAX(cursor), 0) FROM collab_message"
     "INSERT INTO collab_counter (name, value)
 SELECT 'task', COALESCE(MAX(id), 0) FROM collab_task")
    (4
     ;; the inbox (collab-protocol 0.5.0): replies, keys, expiry, what each reader has read
     "ALTER TABLE collab_message ADD COLUMN reply_to INTEGER"
     "ALTER TABLE collab_message ADD COLUMN msg_key TEXT"
     "ALTER TABLE collab_message ADD COLUMN expires_at NUMERIC"
     "ALTER TABLE collab_message ADD COLUMN answered_by INTEGER"
     "ALTER TABLE collab_message ADD COLUMN replaced_by INTEGER"
     "CREATE INDEX collab_message_key_idx ON collab_message (topic, msg_key)"
     "CREATE INDEX collab_published_cursor_idx ON collab_published (cursor)"
     "CREATE TABLE collab_reader (
  lane TEXT NOT NULL,
  host TEXT NOT NULL,
  time NUMERIC NOT NULL,
  seen INTEGER NOT NULL,
  releases INTEGER NOT NULL,
  PRIMARY KEY (lane, host)
)"
     "CREATE TABLE collab_reading (
  cursor INTEGER NOT NULL,
  lane TEXT NOT NULL,
  host TEXT NOT NULL,
  time NUMERIC NOT NULL,
  PRIMARY KEY (cursor, lane, host)
)"
     "CREATE INDEX collab_reading_reader_idx ON collab_reading (lane, host)")
    (5
     ;; tasks that ask for bids (collab-protocol 0.7.0): NULL for every other task
     "ALTER TABLE collab_task ADD COLUMN bid_call TEXT"
     "ALTER TABLE collab_task ADD COLUMN bids TEXT"))
  "(VERSION statement…) in order: the statements that bring a database from
the version before to VERSION.")

(defparameter +schema-table-ddl+
  "CREATE TABLE IF NOT EXISTS collab_schema (
  name TEXT NOT NULL PRIMARY KEY,
  version INTEGER NOT NULL
)")

(defun %recorded-version (connection)
  "→ the version in collab_schema, or NIL when none is recorded."
  (getf (%row connection "SELECT version FROM collab_schema WHERE name = 'collab'")
        :version))

(defun %schema-table-p (connection)
  (and (%row connection
             "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'collab_schema'")
       t))

(defun schema-version (connection)
  "→ the collab schema version of the database on CONNECTION (a
SQL-PROTOCOL connection), or NIL when it has none yet."
  (and (%schema-table-p connection)
       (%recorded-version connection)))

(defun ensure-schema (connection)
  "Bring the database on CONNECTION (a SQL-PROTOCOL connection) to
+SCHEMA-VERSION+: create the tables that are missing and record the
version. Safe to run again, from any number of connections. A database
with a newer version signals SCHEMA-VERSION-MISMATCH and is left as it
is. → the version."
  (let ((found
          (sql:with-transaction (connection :mode :immediate)
            (%run connection +schema-table-ddl+)
            (let ((found (or (%recorded-version connection) 0)))
              (when (< found +schema-version+)
                (loop for (version . statements) in +migrations+
                      when (> version found)
                        do (dolist (statement statements)
                             (%run connection statement)))
                (if (zerop found)
                    (%run connection
                          "INSERT INTO collab_schema (name, version) VALUES ('collab', ?)"
                          (list +schema-version+))
                    (%run connection
                          "UPDATE collab_schema SET version = ? WHERE name = 'collab'"
                          (list +schema-version+))))
              found))))
    (when (> found +schema-version+)
      (error 'schema-version-mismatch :found found :supported +schema-version+))
    +schema-version+))
