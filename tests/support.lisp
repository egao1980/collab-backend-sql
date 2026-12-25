(in-package #:collab-backend-sql/tests)

;;; Fresh SQLite files for the tests, removed when the run ends.

(defvar *files* '()
  "Database files made by this run.")

(defvar *stores* '()
  "Stores opened by the conformance factory.")

(defun fresh-file ()
  "→ the namestring of a new, unused database file."
  (let ((file (namestring
               (merge-pathnames (format nil "collab-backend-sql-test-~D-~36R.db"
                                        (length *files*) (random (expt 36 8)))
                                (uiop:temporary-directory)))))
    (push file *files*)
    file))

(defun remove-files ()
  (dolist (file *files*)
    (dolist (suffix '("" "-journal" "-wal" "-shm"))
      (uiop:delete-file-if-exists (concatenate 'string file suffix))))
  (setf *files* '()))

(defun factory (&rest args &key clock lease)
  "Conformance factory: a fresh store on a new file."
  (declare (ignore clock lease))
  (let ((store (apply #'s:make-sql-store :database-name (fresh-file) args)))
    (push store *stores*)
    store))

(defun run-suites (system)
  "Run the collab-protocol conformance suite on SQL-STORE, then the cases
of SYSTEM. → true when all pass."
  (let ((*random-state* (make-random-state t)))
    (unwind-protect
         (conformance:run-conformance #'factory :systems (list system))
      (mapc #'s:close-store *stores*)
      (setf *stores* '())
      (remove-files))))

(defmacro with-file ((var) &body body)
  "BODY with VAR bound to a new database file name."
  `(let ((,var (fresh-file)))
     ,@body))
