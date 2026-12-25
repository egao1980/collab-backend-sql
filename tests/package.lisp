(defpackage #:collab-backend-sql/tests
  (:use #:cl #:rove)
  (:local-nicknames (#:c #:collab-protocol)
                    (#:s #:collab-backend-sql)
                    (#:sql #:sql-protocol)
                    (#:cc #:concurrency-protocol)
                    (#:conformance #:collab-protocol/conformance))
  (:export #:run-suites))
