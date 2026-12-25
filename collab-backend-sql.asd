(defsystem "collab-backend-sql"
  :version "0.3.0"
  :description "collab-protocol store on sql-protocol: presence, reservations, board and work queue in SQL tables"
  :author "Nikolai Matiushev"
  :license "MIT"
  :depends-on ((:version "collab-protocol" "0.4.0")
               (:version "sql-protocol" "0.7.0")
               (:version "sql-backend-sqlite3" "0.2.4")
               (:version "concurrency-protocol" "0.2.0")
               (:version "serdes-protocol" "0.3.0")
               (:version "sexp-protocol" "0.9.1"))
  :pathname "src"
  :serial t
  :components ((:file "package")
               (:file "conditions")
               (:file "codec")
               (:file "schema")
               (:file "store"))
  :in-order-to ((test-op (test-op "collab-backend-sql/tests"))))

(defsystem "collab-backend-sql/tests"
  :depends-on ("collab-backend-sql" "collab-protocol/conformance"
               (:version "sql-backend-postgres" "0.3.0")
               (:version "sql-backend-mysql" "0.3.0")
               (:version "concurrency-protocol" "0.2.0") (:version "rove" "0.15.1"))
  :pathname "tests"
  :serial t
  :components ((:file "package")
               (:file "support")
               (:file "servers")
               (:file "sql-test")
               (:file "server-test"))
  :perform (test-op (o c)
                    (unless (symbol-call :collab-backend-sql/tests :run-suites c)
                      (error "Tests failed: ~A" (component-name c)))))
