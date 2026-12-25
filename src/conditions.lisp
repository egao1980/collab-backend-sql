(in-package #:collab-backend-sql)

;;; Conditions of the SQL store. Collab refusals (VERSION-HELD,
;;; TASK-NOT-HELD, …) are collab-protocol's own; sql-protocol errors from
;;; the database pass through as they are.

(define-condition sql-store-error (c:collab-error)
  ((message :initarg :message :initform "collab SQL store error"
            :reader sql-store-error-message
            :documentation "What went wrong, a string."))
  (:report (lambda (condition stream)
             (write-string (sql-store-error-message condition) stream)))
  (:documentation "The SQL store cannot work with this database or driver."))

(define-condition schema-version-mismatch (sql-store-error)
  ((found :initarg :found :reader schema-version-mismatch-found
          :documentation "The schema version recorded in the database.")
   (supported :initarg :supported :reader schema-version-mismatch-supported
              :documentation "The newest schema version this store knows."))
  (:report (lambda (condition stream)
             (format stream "The database has collab schema version ~D; this ~
                             collab-backend-sql knows up to ~D."
                     (schema-version-mismatch-found condition)
                     (schema-version-mismatch-supported condition))))
  (:documentation "The database was written by a newer collab-backend-sql.
Nothing is changed."))

(loop for (reader doc)
        in '((sql-store-error-message "→ what went wrong, a string.")
             (schema-version-mismatch-found "→ the schema version in the database.")
             (schema-version-mismatch-supported "→ the newest schema version this store knows."))
      do (setf (documentation reader 'function) doc))
