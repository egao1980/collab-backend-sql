(in-package #:collab-backend-sql/tests)

;;; Live database servers for the server cases and the server conformance
;;; runs. Each is named by an environment variable whose value is the
;;; SQL-PROTOCOL:CONNECT arguments as a plist, for example
;;;   COLLAB_SQL_TEST_POSTGRES='(:host "localhost" :port 5432 :database-name "collab" :username "collab")'
;;; Without the variable that server's cases skip. Every store gets a new,
;;; empty namespace (a Postgres schema, a MySQL database), dropped when the
;;; run ends.

(defparameter +server-variables+
  '((:postgres . "COLLAB_SQL_TEST_POSTGRES")
    (:mysql . "COLLAB_SQL_TEST_MYSQL"))
  "(driver . environment variable) of the servers the tests know.")

(defvar *namespaces* '()
  "(server . name) of the namespaces made by this run.")

(defvar *connections* '()
  "Server connections opened by this run.")

(defun servers ()
  "→ ((driver . connect-arguments) …) of the servers named in the environment."
  (loop for (driver . variable) in +server-variables+
        for text = (uiop:getenv variable)
        when (and text (plusp (length text)))
          collect (cons driver (let ((*read-eval* nil))
                                 (read-from-string text)))))

(defun %connect (server &optional namespace)
  "→ a new connection to SERVER; with NAMESPACE, a MySQL connection to that database."
  (apply #'sql:connect :driver (car server)
         (if (and namespace (eq :mysql (car server)))
             (list* :database-name namespace (cdr server))
             (cdr server))))

(defun fresh-namespace (server)
  "→ the name of a new, empty schema (Postgres) or database (MySQL) on SERVER."
  (let ((name (format nil "collab_t_~(~36R~)_~D" (random (expt 36 8)) (length *namespaces*)))
        (admin (%connect server)))
    (unwind-protect
         (sql:execute admin (format nil (ecase (car server)
                                          (:postgres "CREATE SCHEMA ~A")
                                          (:mysql "CREATE DATABASE ~A"))
                                    name))
      (sql:disconnect admin))
    (push (cons server name) *namespaces*)
    name))

(defun server-connection (server namespace)
  "→ a new connection to SERVER working in NAMESPACE, closed when the run ends."
  (let ((connection (%connect server namespace)))
    (push connection *connections*)
    (when (eq :postgres (car server))
      (sql:execute connection (format nil "SET search_path TO ~A" namespace)))
    connection))

(defun server-store (server namespace &rest args)
  "→ a SQL-STORE on a new connection to SERVER in NAMESPACE; ARGS go to
MAKE-SQL-STORE."
  (let ((store (apply #'s:make-sql-store
                      :connection (server-connection server namespace) args)))
    (push store *stores*)
    store))

(defun server-factory (server)
  "→ a conformance factory: a fresh store in a new namespace on SERVER."
  (lambda (&rest args &key clock lease)
    (declare (ignore clock lease))
    (apply #'server-store server (fresh-namespace server) args)))

(defun remove-namespaces ()
  (mapc #'sql:disconnect *connections*)
  (setf *connections* '())
  (loop for (server . name) in *namespaces*
        do (let ((admin (%connect server)))
             (unwind-protect
                  (sql:execute admin (format nil (ecase (car server)
                                                   (:postgres "DROP SCHEMA ~A CASCADE")
                                                   (:mysql "DROP DATABASE ~A"))
                                             name))
               (sql:disconnect admin))))
  (setf *namespaces* '()))

(defmacro on-each-server ((server) &body body)
  "BODY once per server named in the environment, as a TESTING section;
a skip when there is none."
  `(let ((servers (servers)))
     (if (null servers)
         (skip "No COLLAB_SQL_TEST_POSTGRES or COLLAB_SQL_TEST_MYSQL server.")
         (dolist (,server servers)
           (testing (format nil "on ~(~A~)" (car ,server))
             ,@body)))))
