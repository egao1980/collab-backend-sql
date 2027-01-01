(in-package #:collab-backend-sql)

;;; SQL-STORE: every collab-protocol op on the tables of schema.lisp.
;;;
;;; The database is the only state. A new store object on the same file
;;; sees every record, and the cursor and task counters continue.
;;;
;;; Each op checks its arguments, reads the clock, then does its table work
;;; under the object's lock. An op that writes runs in one transaction
;;; begun IMMEDIATE (SQLite takes the write lock first), so a read-check-
;;; write such as TAKE-TASK is atomic against every other connection.
;;; The locked part returns a result or a condition object; conditions are
;;; signalled after the commit and the lock release, so a handler may call
;;; the store. A restart runs its own transaction.
;;;
;;; Expiry is a query filter (live while now < expires_at): expired rows
;;; stay until a write replaces them. Sorting is done in Lisp, with the
;;; protocol's own orders (STRING<, VERSION<).
;;;
;;; WAIT-MESSAGES: a post through this object wakes its waiters at once.
;;; Posts through other objects or processes are seen by polling the
;;; table every POLL-INTERVAL seconds, within the waiter's timeout.

(defclass sql-store (c:collab-store)
  ((connection :initarg :connection :reader sql-store-connection
               :documentation "The SQL-PROTOCOL connection the store works on.")
   (owns-connection :initarg :owns-connection :initform nil
                    :reader %owns-connection-p
                    :documentation "True when CLOSE-STORE disconnects it.")
   (poll-interval :initarg :poll-interval :initform 1/4
                  :reader sql-store-poll-interval
                  :documentation "Seconds between board reads while
                  WAIT-MESSAGES waits for posts from other connections.")
   (lock :initform (cc:make-lock :name "collab sql store") :reader %lock
         :documentation "Serializes this object's use of its connection.")
   (wake-lock :initform (cc:make-lock :name "collab sql board") :reader %wake-lock)
   (wakeup :initform (cc:make-condition-variable :name "collab sql board")
           :reader %wakeup)
   (posts :initform 0 :accessor %posts
          :documentation "Posts made through this object, under WAKE-LOCK."))
  (:documentation "A COLLAB-STORE in SQL tables. Make it with MAKE-SQL-STORE;
close it with CLOSE-STORE."))

(setf (documentation 'sql-store-connection 'function)
      "→ the SQL-PROTOCOL connection STORE works on."
      (documentation 'sql-store-poll-interval 'function)
      "→ the seconds between board reads while WAIT-MESSAGES waits.")

(defun make-sql-store (&key database-name connection clock lease
                         (busy-timeout 5000) (poll-interval 1/4) (ensure-schema t))
  "→ a SQL-STORE on the SQLite file DATABASE-NAME (opened here, closed by
CLOSE-STORE), or on CONNECTION, an open SQL-PROTOCOL :SQLITE3 connection
the caller keeps. CLOCK (a function of no arguments → seconds) and LEASE
(default time to live, seconds) are as for MAKE-MEMORY-STORE. BUSY-TIMEOUT:
milliseconds a writer waits for another connection's lock. POLL-INTERVAL:
seconds between board reads in WAIT-MESSAGES. ENSURE-SCHEMA (default T)
creates the tables when missing; with NIL the database must have them, and
one of schema 4 is for reading only."
  (check-type database-name (or null string pathname))
  (check-type clock (or null function symbol))
  (check-type lease (or null (real 0)))
  (check-type busy-timeout (integer 0))
  (check-type poll-interval (real (0)))
  (when (eq (null database-name) (null connection))
    (error 'sql-store-error
           :message "make-sql-store takes one of :database-name or :connection."))
  (when connection
    (check-type connection sql:sql-connection)
    (unless (eq :sqlite3 (sql:connection-driver connection))
      (error 'sql-store-error
             :message (format nil "collab-backend-sql 0.1 works on SQLite only, not ~S."
                              (sql:connection-driver connection)))))
  (let ((owned (null connection))
        (connection (or connection
                        (sql:connect :driver :sqlite3
                                     :database-name (namestring database-name)))))
    (handler-bind ((error (lambda (e)
                            (declare (ignore e))
                            (when owned (sql:disconnect connection)))))
      (%run connection (format nil "PRAGMA busy_timeout = ~D" busy-timeout))
      (if ensure-schema
          (ensure-schema connection)
          (let ((found (schema-version connection)))
            (unless (and found (<= +oldest-read-schema+ found +schema-version+))
              (error 'schema-version-mismatch :found found
                                              :supported +schema-version+))))
      (apply #'make-instance 'sql-store
             :connection connection :owns-connection owned
             :poll-interval poll-interval
             (append (when clock (list :clock clock))
                     (when lease (list :lease lease)))))))

(defun close-store (store)
  "Close STORE's connection when MAKE-SQL-STORE opened it. → NIL."
  (check-type store sql-store)
  (when (%owns-connection-p store)
    (cc:with-lock ((%lock store))
      (sql:disconnect (sql-store-connection store))))
  nil)

(defmacro with-sql-store ((var &rest args) &body body)
  "Run BODY with VAR bound to (MAKE-SQL-STORE . ARGS), closed on exit."
  `(let ((,var (make-sql-store ,@args)))
     (unwind-protect (progn ,@body)
       (close-store ,var))))

(defmacro %with-db ((connection store) &body body)
  "BODY with CONNECTION bound, under STORE's lock."
  (let ((s (gensym "STORE")))
    `(let ((,s ,store))
       (cc:with-lock ((%lock ,s))
         (let ((,connection (sql-store-connection ,s)))
           ,@body)))))

(defmacro %with-write ((connection store) &body body)
  "BODY in one IMMEDIATE transaction, under STORE's lock."
  `(%with-db (,connection ,store)
     (sql:with-transaction (,connection :mode :immediate)
       ,@body)))

(defun %wake (store)
  "Wake the WAIT-MESSAGES callers of STORE after a committed post."
  (cc:with-lock ((%wake-lock store))
    (incf (%posts store))
    (cc:condition-broadcast (%wakeup store))))

;;; Argument types, as the protocol states them.

(deftype %name () 'string)
(deftype %optional-name () '(or null string))
(deftype %ttl () '(or null (real 0)))

(defun %name-list-p (x)
  (and (listp x) (every #'stringp x)))
(deftype %name-list () '(satisfies %name-list-p))
(deftype %plain-data () '(satisfies c:plain-data-p))
(deftype %plain-list () '(and list (satisfies c:plain-data-p)))

(defun %topic-list-p (x)
  (and (listp x)
       (handler-case (every #'c:topicp x)
         (type-error () nil))))

(deftype %topic-list () '(and list (satisfies %topic-list-p)))

(defparameter +lane-states+ '(:working :idle :paused))
(defparameter +task-states+ '(:open :bidding :taken :done))
(defparameter +outcomes+ '(:pass :fail))
(defparameter +kinds+ '(:notice :question :answer :warning))

;;; Rows to records

(defun %host (row)
  (make-instance 'c:host :id (getf row :id) :os (getf row :os) :arch (getf row :arch)
                         :offers (decode-data (getf row :offers))
                         :last-seen (getf row :last_seen)))

(defun %announcement (row)
  (make-instance 'c:announcement
                 :lane (getf row :lane) :host (getf row :host) :repo (getf row :repo)
                 :path (getf row :path) :item (getf row :item) :branch (getf row :branch)
                 :pids (decode-data (getf row :pids))
                 :state (decode-keyword (getf row :state) +lane-states+)
                 :expires-at (getf row :expires_at) :ttl (getf row :ttl)))

(defun %reservation (row)
  (make-instance 'c:reservation :repo (getf row :repo) :version (getf row :version)
                                :lane (getf row :lane)
                                :expires-at (getf row :expires_at)))

(defun %message (row)
  (make-instance 'c:message
                 :cursor (getf row :cursor) :time (getf row :time)
                 :topic (decode-data (getf row :topic))
                 :kind (decode-keyword (getf row :kind) +kinds+)
                 :text (getf row :text) :author (getf row :author) :host (getf row :host)
                 :data (decode-data (getf row :data))
                 :reply-to (getf row :reply_to) :key (getf row :msg_key)
                 :expires-at (getf row :expires_at)
                 :answered-by (getf row :answered_by) :replaced-by (getf row :replaced_by)))

(defun %task (row)
  (make-instance 'c:task
                 :id (getf row :id) :what (getf row :what) :asker (getf row :asker)
                 :asker-host (getf row :asker_host) :item (getf row :item)
                 :needs (decode-data (getf row :needs))
                 :data (decode-data (getf row :data))
                 :state (decode-keyword (getf row :state) +task-states+)
                 :taker (getf row :taker) :taker-host (getf row :taker_host)
                 :outcome (decode-keyword (getf row :outcome) +outcomes+)
                 :log (getf row :log) :ref (getf row :ref)
                 :posted-at (getf row :posted_at)
                 :call
                 (decode-data (getf row :bid_call))
                 :bids
                 (mapcar #'c:data-bid (decode-data (getf row :bids)))))

(defun %by-lane (records)
  (sort records #'c:announcement<))

;;; Hosts

(defmethod c:register-host ((store sql-store) id &key os arch offers)
  (check-type id %name)
  (check-type os %optional-name)
  (check-type arch %optional-name)
  (check-type offers %plain-list)
  (let ((now (c:store-now store)))
    (%with-db (db store)
      (%run db "INSERT OR REPLACE INTO collab_host (id, os, arch, offers, last_seen)
 VALUES (?, ?, ?, ?, ?)"
            (list id os arch (encode-data offers) (encode-time now)))
      (%host (%row db "SELECT * FROM collab_host WHERE id = ?" (list id))))))

(defmethod c:find-host ((store sql-store) id)
  (check-type id %name)
  (let ((row (%with-db (db store)
               (%row db "SELECT * FROM collab_host WHERE id = ?" (list id)))))
    (and row (%host row))))

(defmethod c:list-hosts ((store sql-store))
  (sort (mapcar #'%host (%with-db (db store)
                          (%rows db "SELECT * FROM collab_host")))
        #'string< :key #'c:host-id))

;;; Presence

(defun %live-lane-row (db lane item now)
  (%row db "SELECT * FROM collab_lane WHERE lane = ? AND item IS ? AND expires_at > ?"
        (list lane item (encode-time now))))

(defun %live-lane-rows (db now &key host repo lane)
  (%rows db (format nil "SELECT * FROM collab_lane WHERE expires_at > ?~@[ AND host = ?~*~]~@[ AND repo = ?~*~]~@[ AND lane = ?~*~]"
                    host repo lane)
         (append (list (encode-time now))
                 (when host (list host))
                 (when repo (list repo))
                 (when lane (list lane)))))

(defmethod c:announce ((store sql-store) lane host
                       &key repo path item branch pids (state :working) ttl)
  (check-type lane %name)
  (check-type host %name)
  (check-type repo %optional-name)
  (check-type path %optional-name)
  (check-type item %optional-name)
  (check-type branch %optional-name)
  (check-type pids %plain-list)
  (check-type state (member :working :idle :paused))
  (check-type ttl %ttl)
  (let* ((now (c:store-now store))
         (ttl (or ttl (c:store-lease store))))
    (destructuring-bind (record holders)
        (%with-write (db store)
          ;; one row per (lane, item): replace that row only
          (%run db "DELETE FROM collab_lane WHERE lane = ? AND item IS ?" (list lane item))
          (%run db "INSERT INTO collab_lane
 (lane, host, repo, path, item, branch, pids, state, expires_at, ttl)
 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
                (list lane host repo path item branch (encode-data pids)
                      (encode-keyword state) (encode-time (+ now ttl)) (encode-time ttl)))
          (list (%announcement (%row db "SELECT * FROM collab_lane WHERE lane = ? AND item IS ?"
                                     (list lane item)))
                (when path
                  (remove-duplicates
                   (loop for row in (%live-lane-rows db now :host host)
                         when (and (not (equal (getf row :lane) lane))
                                   (getf row :path)
                                   (c:same-path-p path (getf row :path)))
                           collect (getf row :lane))
                   :test #'equal))))
      (when holders
        (warn 'c:checkout-shared :announcement record
                                 :holders (sort holders #'string<)))
      record)))

(defmethod c:heartbeat ((store sql-store) lane
                        &key (item nil item-p) (state nil state-p) (pids nil pids-p))
  (check-type lane %name)
  (check-type item %optional-name)
  (when state-p (check-type state (member :working :idle :paused)))
  (when pids-p (check-type pids %plain-list))
  (let* ((now (c:store-now store))
         (records
           (%with-write (db store)
             (loop for old in (if item-p
                                  (let ((row (%live-lane-row db lane item now)))
                                    (and row (list row)))
                                  (%live-lane-rows db now :lane lane))
                   for key = (list lane (getf old :item))
                   do (%run db "UPDATE collab_lane SET expires_at = ?, state = ?, pids = ?
 WHERE lane = ? AND item IS ?"
                            (append (list (encode-time (+ now (getf old :ttl)))
                                          (if state-p (encode-keyword state) (getf old :state))
                                          (if pids-p (encode-data pids) (getf old :pids)))
                                    key))
                   collect (%announcement
                            (%row db "SELECT * FROM collab_lane WHERE lane = ? AND item IS ?" key))))))
    (or (%by-lane records)
        (error 'c:lane-not-found :lane lane))))

(defmethod c:release-lane ((store sql-store) lane &key (item nil item-p))
  (check-type lane %name)
  (check-type item %optional-name)
  (let ((now (c:store-now store)))
    (%with-write (db store)
      (let ((live (if item-p
                      (%live-lane-row db lane item now)
                      (%live-lane-rows db now :lane lane))))
        (if item-p
            (%run db "DELETE FROM collab_lane WHERE lane = ? AND item IS ?" (list lane item))
            (%run db "DELETE FROM collab_lane WHERE lane = ?" (list lane)))
        ;; the reservations go with the lane's last record
        (unless (%live-lane-rows db now :lane lane)
          (%run db "DELETE FROM collab_reservation WHERE lane = ?" (list lane)))
        (and live t)))))

(defmethod c:find-announcement ((store sql-store) lane &key item)
  (check-type lane %name)
  (check-type item %optional-name)
  (let* ((now (c:store-now store))
         (row (%with-db (db store) (%live-lane-row db lane item now))))
    (and row (%announcement row))))

(defmethod c:list-announcements ((store sql-store) &key host repo lane)
  (check-type host %optional-name)
  (check-type repo %optional-name)
  (check-type lane %optional-name)
  (let ((now (c:store-now store)))
    (%by-lane (mapcar #'%announcement
                      (%with-db (db store)
                        (%live-lane-rows db now :host host :repo repo :lane lane))))))

(defmethod c:who ((store sql-store) &key host pid path repo)
  (check-type host %optional-name)
  (check-type pid (or null integer))
  (check-type path %optional-name)
  (check-type repo %optional-name)
  (let ((now (c:store-now store)))
    (%by-lane
     (remove-if-not (lambda (a)
                      (and (or (null pid) (member pid (c:announcement-pids a)))
                           (or (null path)
                               (and (c:announcement-path a)
                                    (c:path-inside-p path (c:announcement-path a))))))
                    (mapcar #'%announcement
                            (%with-db (db store)
                              (%live-lane-rows db now :host host :repo repo)))))))

;;; Version reservations

(defun %blocker (db repo version lane now)
  "→ :PUBLISHED, the name of another live holder, or NIL when LANE may
reserve VERSION of REPO."
  (if (%row db "SELECT cursor FROM collab_published WHERE repo = ? AND version = ?"
            (list repo version))
      :published
      (let ((r (%row db "SELECT lane FROM collab_reservation
 WHERE repo = ? AND version = ? AND expires_at > ?"
                     (list repo version (encode-time now)))))
        (cond ((null r) nil)
              ((equal (getf r :lane) lane) nil)
              (t (getf r :lane))))))

(defun %reserve (db repo version lane ttl now scan)
  "In a write transaction: reserve VERSION, or with SCAN the first free
version after it. → the reservation, or NIL and the refusal condition."
  (let ((v version))
    (when scan
      (loop do (setf v (c:next-version v))
            while (%blocker db repo v lane now)))
    (let ((blocker (%blocker db repo v lane now)))
      (cond ((eq blocker :published)
             (values nil (make-condition 'c:version-published :repo repo :version v)))
            (blocker
             (values nil (make-condition 'c:version-held :repo repo :version v
                                                         :holder blocker)))
            (t
             (%run db "INSERT OR REPLACE INTO collab_reservation (repo, version, lane, expires_at)
 VALUES (?, ?, ?, ?)"
                   (list repo v lane (encode-time (+ now ttl))))
             (%reservation (%row db "SELECT * FROM collab_reservation WHERE repo = ? AND version = ?"
                                 (list repo v))))))))

(defun %read-version ()
  (format *query-io* "Version: ")
  (force-output *query-io*)
  (list (read-line *query-io*)))

(defmethod c:reserve-version ((store sql-store) repo version lane &key ttl)
  (check-type repo %name)
  (check-type version c:version-string)
  (check-type lane %name)
  (check-type ttl %ttl)
  (let ((now (c:store-now store))
        (lease (or ttl (c:store-lease store))))
    (multiple-value-bind (reservation refusal)
        (%with-write (db store)
          (%reserve db repo version lane lease now nil))
      (or reservation
          (restart-case (error refusal)
            (c:take-next-version ()
              :report "Reserve the first free version after the refused one."
              (let ((now (c:store-now store)))
                (values (%with-write (db store)
                          (%reserve db repo version lane lease now t)))))
            (use-value (other)
              :report "Reserve another version instead."
              :interactive %read-version
              (c:reserve-version store repo other lane :ttl ttl)))))))

(defmethod c:release-version ((store sql-store) repo version lane)
  (check-type repo %name)
  (check-type version c:version-string)
  (check-type lane %name)
  (let ((now (c:store-now store)))
    (%with-write (db store)
      (let ((r (%row db "SELECT * FROM collab_reservation WHERE repo = ? AND version = ?"
                     (list repo version))))
        (cond ((null r) nil)
              ((not (< now (getf r :expires_at)))
               (%run db "DELETE FROM collab_reservation WHERE repo = ? AND version = ?"
                     (list repo version))
               nil)
              ((equal (getf r :lane) lane)
               (%run db "DELETE FROM collab_reservation WHERE repo = ? AND version = ?"
                     (list repo version))
               t)
              (t nil))))))

(defmethod c:delete-reservation ((store sql-store) repo version)
  (check-type repo %name)
  (check-type version c:version-string)
  (let ((now (c:store-now store)))
    (%with-write (db store)
      (let ((r (%row db "SELECT expires_at FROM collab_reservation WHERE repo = ? AND version = ?"
                     (list repo version))))
        (when r
          (%run db "DELETE FROM collab_reservation WHERE repo = ? AND version = ?"
                (list repo version))
          ;; an expired one counts as gone already
          (< now (getf r :expires_at)))))))

(defun %reservation< (a b)
  (let ((ra (c:reservation-repo a))
        (rb (c:reservation-repo b)))
    (cond ((string< ra rb) t)
          ((string< rb ra) nil)
          (t (c:version< (c:reservation-version a) (c:reservation-version b))))))

(defmethod c:list-reservations ((store sql-store) &key repo)
  (check-type repo %optional-name)
  (let ((now (c:store-now store)))
    (sort (mapcar #'%reservation
                  (%with-db (db store)
                    (%rows db (format nil "SELECT * FROM collab_reservation WHERE expires_at > ?~@[ AND repo = ?~*~]"
                                      repo)
                           (list* (encode-time now) (when repo (list repo))))))
          #'%reservation<)))

;;; Board

(defun %last-id (db counter)
  "→ the last number COUNTER handed out, 0 for none."
  (getf (%row db "SELECT value FROM collab_counter WHERE name = ?" (list counter))
        :value))

(defun %next-id (db counter)
  "In a write transaction: → the next number of COUNTER (\"message\" or
\"task\"). Numbers are never handed out twice, deleted rows or not."
  (%run db "UPDATE collab_counter SET value = value + 1 WHERE name = ?" (list counter))
  (%last-id db counter))

(defun %post (db now topic kind text author host data &key reply-to key ttl)
  "In a write transaction: append a message. → the message."
  (let ((cursor (%next-id db "message"))
        (topic (encode-data topic)))
    (when key
      (%run db "UPDATE collab_message SET replaced_by = ? WHERE topic = ? AND msg_key = ? AND replaced_by IS NULL"
            (list cursor topic key)))
    (when (eq kind :answer)
      (%run db "UPDATE collab_message SET answered_by = ? WHERE cursor = ? AND kind = 'question' AND answered_by IS NULL"
            (list cursor reply-to)))
    (%run db "INSERT INTO collab_message (cursor, time, topic, kind, text, author, host, data, reply_to, msg_key, expires_at)
 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"
          (list cursor (encode-time now) topic (encode-keyword kind)
                text author host (encode-data data) reply-to key
                (and ttl (encode-time (+ now ttl)))))
    (%message-at db cursor)))

(defun %message-at (db cursor)
  "→ the message at CURSOR, or NIL when it was deleted."
  (let ((row (%row db "SELECT * FROM collab_message WHERE cursor = ?" (list cursor))))
    (and row (%message row))))

(defmethod c:mark-published ((store sql-store) repo version &key lane host)
  (check-type repo %name)
  (check-type version c:version-string)
  (check-type lane %optional-name)
  (check-type host %optional-name)
  (let ((now (c:store-now store)))
    (multiple-value-bind (message posted)
        (%with-write (db store)
          (%run db "DELETE FROM collab_reservation WHERE repo = ? AND version = ?"
                (list repo version))
          (let ((published (%row db "SELECT cursor FROM collab_published WHERE repo = ? AND version = ?"
                                 (list repo version))))
            (if published
                (values (%message-at db (getf published :cursor)) nil)
                (let ((message (%post db now (list :repo repo) :notice
                                      (format nil "~A ~A is published." repo version)
                                      lane host
                                      (list :event :published :repo repo :version version))))
                  (%run db "INSERT INTO collab_published (repo, version, cursor) VALUES (?, ?, ?)"
                        (list repo version (c:message-cursor message)))
                  (values message t)))))
      (when posted (%wake store))
      message)))

(defmethod c:version-published-p ((store sql-store) repo version)
  (check-type repo %name)
  (check-type version c:version-string)
  (and (%with-db (db store)
         (%row db "SELECT cursor FROM collab_published WHERE repo = ? AND version = ?"
               (list repo version)))
       t))

(defmethod c:mark-repo-created ((store sql-store) repo &key lane host)
  (check-type repo %name)
  (check-type lane %optional-name)
  (check-type host %optional-name)
  (let* ((now (c:store-now store))
         (message (%with-write (db store)
                    (%post db now :everyone :notice
                           (format nil "New repository ~A." repo)
                           lane host
                           (list :event :repo-created :repo repo)))))
    (%wake store)
    message))

(defmethod c:post-message ((store sql-store) topic kind text
                           &key author host data reply-to key ttl)
  (check-type topic c:topic)
  (check-type kind c:board-kind)
  (check-type text string)
  (check-type author %optional-name)
  (check-type host %optional-name)
  (check-type data %plain-data)
  (check-type key %optional-name)
  (check-type ttl %ttl)
  (if (eq kind :answer)
      (check-type reply-to (integer 1))
      (check-type reply-to (or null (integer 1))))
  (let* ((now (c:store-now store))
         (message (%with-write (db store)
                    (when (or (null reply-to) (%message-at db reply-to))
                      (%post db now topic kind text author host data
                             :reply-to reply-to :key key :ttl ttl)))))
    (unless message
      (error 'c:message-not-found :cursor reply-to))
    (%wake store)
    message))

(defun %check-read-args (after topics limit)
  (check-type after (integer 0))
  (check-type topics %topic-list)
  (check-type limit (or null (integer 1)))
  (values after topics limit))

(defun %read (store after topics limit)
  "→ the matching messages after AFTER and the cursor of the last one, or
AFTER."
  (let ((messages
          (mapcar #'%message
                  (%with-db (db store)
                    (%rows db (format nil "SELECT * FROM collab_message WHERE cursor > ?~
~@[ AND topic IN (~{~*?~^, ~})~] ORDER BY cursor~:[~; LIMIT ?~]"
                                      topics (and limit t))
                           (append (list after)
                                   (mapcar #'encode-data topics)
                                   (when limit (list limit))))))))
    (values messages
            (if messages (c:message-cursor (car (last messages))) after))))

(defmethod c:read-messages ((store sql-store) &key (after 0) topics limit)
  (multiple-value-setq (after topics limit) (%check-read-args after topics limit))
  (%read store after topics limit))

(defmethod c:wait-messages ((store sql-store) &key (after 0) topics limit (timeout 30))
  (multiple-value-setq (after topics limit) (%check-read-args after topics limit))
  (check-type timeout (real 0))
  (let ((deadline (+ (get-internal-real-time)
                     (* timeout internal-time-units-per-second))))
    (loop
      (let ((seen (cc:with-lock ((%wake-lock store)) (%posts store))))
        (multiple-value-bind (messages cursor) (%read store after topics limit)
          (when messages
            (return (values messages cursor))))
        (let ((left (/ (- deadline (get-internal-real-time))
                       internal-time-units-per-second)))
          (when (<= left 0)
            (return (values nil after)))
          (cc:with-lock ((%wake-lock store))
            (when (= seen (%posts store))
              (cc:condition-wait (%wakeup store) (%wake-lock store)
                                 :timeout (min left (sql-store-poll-interval store))))))))))

(defmethod c:board-cursor ((store sql-store))
  (%with-db (db store)
    (%last-id db "message")))

(defmethod c:delete-message ((store sql-store) cursor)
  (check-type cursor (integer 1))
  (%with-write (db store)
    (when (%row db "SELECT cursor FROM collab_message WHERE cursor = ?" (list cursor))
      (%run db "DELETE FROM collab_message WHERE cursor = ?" (list cursor))
      (%run db "DELETE FROM collab_reading WHERE cursor = ?" (list cursor))
      ;; what it answered is open again, what it replaced is news again
      (%run db "UPDATE collab_message SET answered_by = NULL WHERE answered_by = ?" (list cursor))
      (%run db "UPDATE collab_message SET replaced_by = NULL WHERE replaced_by = ?" (list cursor))
      t)))

(defmethod c:find-message ((store sql-store) cursor)
  (check-type cursor (integer 1))
  (%with-db (db store)
    (%message-at db cursor)))

;;; Inbox. The rules are COLLAB-PROTOCOL:ARRANGE-INBOX; here are the rows.

(defun %reader (db lane host now)
  "→ the cursors SEEN and RELEASES of LANE on HOST: up to where nothing is unread, and
the last release counted."
  (let ((row (%row db "SELECT seen, releases FROM collab_reader WHERE lane = ? AND host = ?"
                   (list lane host))))
    (if row
        (values (getf row :seen) (getf row :releases))
        (let* ((first (getf (%row db "SELECT MIN(cursor) AS first FROM collab_message WHERE time > ?"
                                  (list (encode-time (- now c:+first-reading+))))
                            :first))
               (cursor (if first (1- first) (%last-id db "message"))))
          (values cursor cursor)))))

(defun %unread (db seen topics lane host)
  "→ the messages on TOPICS after SEEN that LANE on HOST has not read, without the
notices of published versions."
  (mapcar #'%message
          (%rows db (format nil "SELECT * FROM collab_message AS m WHERE cursor > ? AND topic IN (~{~*?~^, ~})
 AND NOT EXISTS (SELECT 1 FROM collab_published AS p WHERE p.cursor = m.cursor)
 AND NOT EXISTS (SELECT 1 FROM collab_reading AS r
  WHERE r.cursor = m.cursor AND r.lane = ? AND r.host = ?) ORDER BY cursor"
                            topics)
                 (append (list seen) (mapcar #'encode-data topics) (list lane host)))))

(defun %open-questions (db lane host)
  "→ the unanswered questions to LANE that it has read on HOST."
  (mapcar #'%message
          (%rows db "SELECT m.* FROM collab_reading AS r JOIN collab_message AS m ON m.cursor = r.cursor
 WHERE r.lane = ? AND r.host = ? AND m.topic = ? AND m.kind = 'question'
 AND m.answered_by IS NULL ORDER BY m.cursor"
                 (list lane host (encode-data (list :lane lane))))))

(defun %releases (db after)
  (mapcar #'%message
          (%rows db "SELECT m.* FROM collab_published AS p JOIN collab_message AS m ON m.cursor = p.cursor
 WHERE p.cursor > ? ORDER BY p.cursor"
                 (list after))))

(defmethod c:read-inbox ((store sql-store) lane host &key repos (limit 8) peek)
  (check-type lane %name)
  (check-type host %name)
  (check-type repos %name-list)
  (check-type limit (integer 1))
  (let ((now (c:store-now store)))
    (flet ((inbox (db seen counted)
             (let ((repos (append repos
                                  (loop for row in (%live-lane-rows db now :lane lane)
                                        when (getf row :repo) collect it))))
               (c:arrange-inbox (%unread db seen (c:inbox-topics lane host repos) lane host)
                                (%open-questions db lane host)
                                (%releases db counted)
                                :lane lane :host host :repos repos :now now :limit limit))))
      (if peek
          (%with-db (db store)
            (multiple-value-call #'inbox db (%reader db lane host now)))
          (%with-write (db store)
            (multiple-value-bind (seen counted) (%reader db lane host now)
              (let ((inbox (inbox db seen counted))
                    (newest (%last-id db "message")))
                (dolist (message (c:inbox-messages inbox))
                  (%run db "INSERT INTO collab_reading (cursor, lane, host, time) VALUES (?, ?, ?, ?)"
                        (list (c:message-cursor message) lane host (encode-time now))))
                (%run db "INSERT OR REPLACE INTO collab_reader (lane, host, time, seen, releases)
 VALUES (?, ?, ?, ?, ?)"
                      (list lane host (encode-time now)
                            (if (zerop (c:inbox-more inbox)) newest seen) newest))
                inbox)))))))

(defmethod c:message-readings ((store sql-store) cursor)
  (check-type cursor (integer 1))
  (multiple-value-bind (found rows)
      (%with-db (db store)
        (values (%message-at db cursor)
                (%rows db "SELECT * FROM collab_reading WHERE cursor = ? ORDER BY time, rowid"
                       (list cursor))))
    (unless found
      (error 'c:message-not-found :cursor cursor))
    (loop for row in rows
          collect (make-instance 'c:reading :lane (getf row :lane) :host (getf row :host)
                                            :time (getf row :time)))))

(defmethod c:waiting-messages ((store sql-store) host)
  (check-type host %name)
  (let ((now (c:store-now store)))
    (%with-db (db store)
      ;; only lanes with a message to them: most lanes have none
      (loop for (nil lane) in (%rows db "SELECT lane FROM collab_lane WHERE host = ? AND expires_at > ?
 UNION SELECT lane FROM collab_reader WHERE host = ? AND time > ? ORDER BY lane"
                                     (list host (encode-time now)
                                           host (encode-time (- now c:+first-reading+))))
            for topic = (list :lane lane)
            for unread = (and (%row db "SELECT cursor FROM collab_message WHERE topic = ? LIMIT 1"
                                    (list (encode-data topic)))
                              (%unread db (%reader db lane host now) (list topic) lane host))
            for news = (and unread
                            (c:inbox-messages
                             (c:arrange-inbox unread '() '() :lane lane :host host :now now
                                                             :limit (length unread))))
            when news
              collect (cons lane news)))))

;;; Work queue

(defun %task-at (db id)
  (let ((row (%row db "SELECT * FROM collab_task WHERE id = ?" (list id))))
    (and row (%task row))))

(defmethod c:post-task ((store sql-store) what asker &key host item needs data)
  (check-type what string)
  (check-type asker %name)
  (check-type host %optional-name)
  (check-type item %optional-name)
  (check-type needs %plain-list)
  (check-type data %plain-data)
  (let ((now (c:store-now store)))
    (%with-write (db store)
      (let ((id (%next-id db "task")))
        (%run db "INSERT INTO collab_task (id, what, asker, asker_host, item, needs, data, state, posted_at)
 VALUES (?, ?, ?, ?, ?, ?, ?, 'open', ?)"
              (list id what asker host item (encode-data needs) (encode-data data)
                    (encode-time now)))
        (%task-at db id)))))

(defun %save (db task)
  "In a write transaction: keep the state, taker and bids of TASK. → the task."
  (%run db "UPDATE collab_task SET state = ?, taker = ?, taker_host = ?, bids = ? WHERE id = ?"
        (list (encode-keyword (c:task-state task)) (c:task-taker task) (c:task-taker-host task)
              (encode-data (mapcar #'c:bid-data (c:task-bids task))) (c:task-id task)))
  (%task-at db (c:task-id task)))

(defun %take (db id lane host)
  "In a write transaction: task ID taken by LANE on HOST. → the task."
  (%run db "UPDATE collab_task SET state = 'taken', taker = ?, taker_host = ? WHERE id = ?"
        (list lane host id))
  (%task-at db id))

(defun %take-oldest (db lane host offers)
  "In a write transaction: take the oldest open task whose needs fit
OFFERS. → the task or NIL."
  (loop for row in (%rows db "SELECT id, needs FROM collab_task WHERE state = 'open' ORDER BY id")
        when (c:fits-p (decode-data (getf row :needs)) offers)
          do (return (%take db (getf row :id) lane host))))

(defmethod c:take-task ((store sql-store) lane &key host (offers nil offers-p) id)
  (check-type lane %name)
  (check-type host %optional-name)
  (when offers-p (check-type offers %plain-list))
  (check-type id (or null integer))
  (multiple-value-bind (task refusal offers)
      (%with-write (db store)
        (let ((offers (if offers-p
                          offers
                          (let ((known (and host (%row db "SELECT offers FROM collab_host WHERE id = ?"
                                                       (list host)))))
                            (and known (decode-data (getf known :offers)))))))
          (if (null id)
              (values (%take-oldest db lane host offers) nil offers)
              (let ((task (%task-at db id)))
                (cond ((null task)
                       (values nil (make-condition 'c:task-not-found :id id) offers))
                      ((not (eq :open (c:task-state task)))
                       (values nil (make-condition (if (eq :bidding (c:task-state task))
                                                       'c:task-wants-bids
                                                       'c:task-already-taken)
                                                   :id id :taker (c:task-taker task))
                               offers))
                      (t (values (%take db id lane host) nil offers)))))))
    (cond ((null refusal) task)
          ((typep refusal 'c:task-already-taken)
           (restart-case (error refusal)
             (c:take-next-task ()
               :report "Take the oldest open task that fits instead."
               (%with-write (db store)
                 (%take-oldest db lane host offers)))))
          (t (error refusal)))))

(defun %held-refusal (task id lane)
  "→ the refusal when LANE does not hold TASK (ID), else NIL."
  (cond ((null task) (make-condition 'c:task-not-found :id id))
        ((not (and (eq :taken (c:task-state task))
                   (equal lane (c:task-taker task))))
         (make-condition 'c:task-not-held :id id :lane lane :taker (c:task-taker task)))
        (t nil)))

(defmethod c:report-result ((store sql-store) id lane outcome &key log ref)
  (check-type id integer)
  (check-type lane %name)
  (check-type outcome (member :pass :fail))
  (check-type log %optional-name)
  (check-type ref %optional-name)
  (let ((now (c:store-now store)))
    (multiple-value-bind (task refusal)
        (%with-write (db store)
          (let* ((old (%task-at db id))
                 (refusal (%held-refusal old id lane)))
            (if refusal
                (values nil refusal)
                (progn
                  (%run db "UPDATE collab_task SET state = 'done', outcome = ?, log = ?, ref = ? WHERE id = ?"
                        (list (encode-keyword outcome) log ref id))
                  (%post db now (list :lane (c:task-asker old)) :notice
                         (format nil "Task ~D: ~(~A~)." id outcome)
                         lane (c:task-taker-host old)
                         (list :event :task-done :task id :outcome outcome))
                  (values (%task-at db id) nil)))))
      (when refusal
        (error refusal))
      (%wake store)
      task)))

(defmethod c:release-task ((store sql-store) id lane)
  (check-type id integer)
  (check-type lane %name)
  (multiple-value-bind (task refusal)
      (%with-write (db store)
        (let* ((old (%task-at db id))
               (refusal (%held-refusal old id lane)))
          (if refusal
              (values nil refusal)
              (values (%save db (c:released-task old)) nil))))
    (when refusal
      (error refusal))
    task))

;;; Bids. What happens to the task, and who wins, is in the protocol.

(defmethod c:call-for-bids ((store sql-store) what asker
                            &key host item needs data (by '(:fit :cost :ready)) within)
  (check-type what string)
  (check-type asker %name)
  (check-type host %optional-name)
  (check-type item %optional-name)
  (check-type needs %plain-list)
  (check-type data %plain-data)
  (let* ((now (c:store-now store))
         (call (c:make-call now :by by :within within)))
    (%with-write (db store)
      (let ((id (%next-id db "task")))
        (%run db "INSERT INTO collab_task (id, what, asker, asker_host, item, needs, data, state, posted_at, bid_call)
 VALUES (?, ?, ?, ?, ?, ?, ?, 'bidding', ?, ?)"
              (list id what asker host item (encode-data needs) (encode-data data)
                    (encode-time now) (encode-data call)))
        (%task-at db id)))))

(defun %change-bidding (store id function &key now event author host)
  "Keep what FUNCTION makes of task ID, a task or NIL and a refusal, and post the
notice of EVENT when there is one. → the new task or NIL. Signals the refusal."
  (multiple-value-bind (task refusal)
      (%with-write (db store)
        (multiple-value-bind (task refusal) (funcall function (%task-at db id))
          (when (and task event)
            (multiple-value-bind (topic text data key) (c:task-notice task event)
              (%post db now topic :notice text author host data :key key)))
          (values (and task (%save db task)) refusal)))
    (when refusal
      (error refusal))
    (when (and task event)
      (%wake store))
    task))

(defmethod c:place-bid ((store sql-store) id lane
                        &key host (offers nil offers-p) fit cost within)
  (check-type id integer)
  (check-type host %optional-name)
  (let* ((now (c:store-now store))
         (known (and host (not offers-p) (c:find-host store host)))
         (bid (c:make-bid lane now :host host :fit fit :cost cost :within within
                                   :offers (if known (c:host-offers known) offers))))
    (%change-bidding store id (lambda (task) (c:task-with-bid task id bid))
                     :now now :event :task-bid :author lane :host host)))

(defmethod c:withdraw-bid ((store sql-store) id lane)
  (check-type id integer)
  (check-type lane %name)
  (and (%change-bidding store id (lambda (task) (c:task-without-bid task id lane)))
       t))

(defmethod c:award-task ((store sql-store) id lane)
  (check-type id integer)
  (check-type lane %name)
  (let ((now (c:store-now store)))
    (%change-bidding store id (lambda (task) (c:awarded-task task id lane now))
                     :now now :event :task-awarded :author lane)))

(defmethod c:delete-task ((store sql-store) id)
  (check-type id (integer 1))
  (%with-write (db store)
    (when (%row db "SELECT id FROM collab_task WHERE id = ?" (list id))
      (%run db "DELETE FROM collab_task WHERE id = ?" (list id))
      t)))

(defmethod c:find-task ((store sql-store) id)
  (check-type id integer)
  (%with-db (db store)
    (%task-at db id)))

(defmethod c:list-tasks ((store sql-store) &key state asker taker)
  (check-type state (or null (member :open :bidding :taken :done)))
  (check-type asker %optional-name)
  (check-type taker %optional-name)
  (mapcar #'%task
          (%with-db (db store)
            (%rows db (format nil "SELECT * FROM collab_task WHERE 1 = 1~@[ AND state = ?~*~]~
~@[ AND asker = ?~*~]~@[ AND taker = ?~*~] ORDER BY id"
                              state asker taker)
                   (append (when state (list (encode-keyword state)))
                           (when asker (list asker))
                           (when taker (list taker)))))))

;;; Everything as plain data. One read transaction: another connection may be
;;; writing to the file.

(defun %set-plist (&rest plist)
  "PLIST without the keys whose value is NIL."
  (loop for (key value) on plist by #'cddr
        when value
          collect key and collect value))

(defun %host-value (row)
  (%set-plist :os (getf row :os) :arch (getf row :arch)
              :offers (decode-data (getf row :offers)) :last-seen (getf row :last_seen)))

(defun %lane-value (row)
  (%set-plist :host (getf row :host) :repo (getf row :repo) :path (getf row :path)
              :branch (getf row :branch) :pids (decode-data (getf row :pids))
              :state (decode-keyword (getf row :state) +lane-states+)
              :expires-at (getf row :expires_at) :ttl (getf row :ttl)))

(defun %message-value (row)
  (%set-plist :time (getf row :time) :topic (decode-data (getf row :topic))
              :kind (decode-keyword (getf row :kind) +kinds+) :text (getf row :text)
              :author (getf row :author) :host (getf row :host)
              :data (decode-data (getf row :data)) :reply-to (getf row :reply_to)
              :key (getf row :msg_key) :expires-at (getf row :expires_at)
              :answered-by (getf row :answered_by) :replaced-by (getf row :replaced_by)))

(defun %task-value (row)
  (%set-plist :what (getf row :what) :asker (getf row :asker)
              :asker-host (getf row :asker_host) :item (getf row :item)
              :needs (decode-data (getf row :needs)) :data (decode-data (getf row :data))
              :state (decode-keyword (getf row :state) +task-states+)
              :taker (getf row :taker) :taker-host (getf row :taker_host)
              :outcome (decode-keyword (getf row :outcome) +outcomes+)
              :log (getf row :log) :ref (getf row :ref) :posted-at (getf row :posted_at) :call (decode-data (getf row :bid_call)) :bids (decode-data (getf row :bids))))

(defun %readings-rows (rows)
  "ROWS of collab_reading, by cursor, as one record for each message."
  (let ((records '()))
    (dolist (row rows (nreverse records))
      (let ((cursor (getf row :cursor)))
        (unless (eql cursor (second (first records)))
          (push (list :readings cursor '()) records))
        (setf (third (first records))
              (append (third (first records))
                      (list (list (getf row :lane) (getf row :host) (getf row :time)))))))))

(defmethod c:store-records ((store sql-store))
  (%with-db (db store)
    (sql:with-transaction (db)
      (flet ((records (kind table key value)
               (loop for row in (%rows db (format nil "SELECT * FROM ~A" table))
                     collect (list kind (funcall key row) (funcall value row))))
             (column (name)
               (lambda (row) (getf row name)))
             (pair (a b)
               (lambda (row) (list (getf row a) (getf row b)))))
        (nconc
         (records :counter "collab_counter"
                  (lambda (row) (decode-keyword (getf row :name) '(:message :task)))
                  (column :value))
         (records :host "collab_host" (column :id) #'%host-value)
         (records :lane "collab_lane" (pair :lane :item) #'%lane-value)
         (records :reservation "collab_reservation" (pair :repo :version)
                  (lambda (row) (list :lane (getf row :lane) :expires-at (getf row :expires_at))))
         (records :published "collab_published" (pair :repo :version) (column :cursor))
         (records :message "collab_message" (column :cursor) #'%message-value)
         (records :reader "collab_reader" (pair :lane :host)
                  (lambda (row) (list :time (getf row :time) :seen (getf row :seen)
                                      :releases (getf row :releases))))
         (%readings-rows (%rows db "SELECT * FROM collab_reading ORDER BY cursor, time, rowid"))
         (records :task "collab_task" (column :id) #'%task-value))))))
