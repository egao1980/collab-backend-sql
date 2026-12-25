(defpackage #:collab-backend-sql
  (:use #:cl)
  (:local-nicknames (#:c #:collab-protocol)
                    (#:sql #:sql-protocol)
                    (#:cc #:concurrency-protocol))
  (:documentation "A collab-protocol store in plain SQL tables on
sql-protocol (SQLite by default). Every op works on the database, so the
records survive a restart and several store objects (threads, processes)
share one file. The store keeps tasks; it never runs one.")
  (:export
   ;; the store
   #:sql-store
   #:make-sql-store
   #:close-store
   #:with-sql-store
   #:sql-store-connection
   #:sql-store-poll-interval
   ;; schema
   #:+schema-version+
   #:ensure-schema
   #:schema-version
   ;; conditions
   #:sql-store-error
   #:sql-store-error-message
   #:schema-version-mismatch
   #:schema-version-mismatch-found
   #:schema-version-mismatch-supported))
