(in-package #:collab-backend-sql/tests)

;;; The SQL-only cases on a database server (PostgreSQL, MySQL): what
;;; sql-test.lisp checks on a SQLite file, plus writers on separate
;;; connections racing. They skip without a server (servers.lisp).

(defun race (n function)
  "Run FUNCTION (of the index 0…N-1) in N threads at once. → the list of
what each returned, or the error it signalled, in index order."
  (let* ((go-lock (cc:make-lock :name "collab race"))
         (threads
           (cc:with-lock (go-lock)
             (loop for i below n
                   collect (let ((i i))
                             (cc:make-thread
                              (lambda ()
                                (cc:with-lock (go-lock))
                                (handler-case (funcall function i)
                                  (error (e) e)))
                              :name "collab race"))))))
    (mapcar #'cc:join-thread threads)))

(deftest a-server-connection-makes-a-store
  (on-each-server (server)
    (let ((store (server-store server (fresh-namespace server))))
      (ok (typep store 'c:collab-store))
      (ok (eq (car server) (sql:connection-driver (s:sql-store-connection store))))
      (ok (= 0 (c:board-cursor store)))
      (ok (= 1 (c:message-cursor (c:post-message store :everyone :notice "x"))))
      (ok (equal '("x") (texts (c:read-messages store)))))))

(deftest schema-on-a-server-is-idempotent-versioned-and-per-namespace
  (on-each-server (server)
    (let ((db (server-connection server (fresh-namespace server)))
          (other (server-connection server (fresh-namespace server))))
      (ok (null (s:schema-version db)))
      (ok (= s:+schema-version+ (s:ensure-schema db)))
      (ok (= s:+schema-version+ (s:ensure-schema db)))
      (ok (= s:+schema-version+ (s:schema-version db)))
      (ok (null (s:schema-version other)) "another namespace has no tables yet")
      (sql:execute db "UPDATE collab_schema SET version = 99")
      (let ((e (handler-case (s:ensure-schema db)
                 (s:schema-version-mismatch (e) e))))
        (ok (typep e 's:schema-version-mismatch))
        (ok (= 99 (s:schema-version-mismatch-found e))))
      (ok (= 99 (s:schema-version db)) "left as it was"))))

(deftest records-on-a-server-survive-a-new-store
  (on-each-server (server)
    (let ((namespace (fresh-namespace server)))
      (let ((a (server-store server namespace :clock (clock-at 1000) :lease 600)))
        (c:register-host a "mac" :os "darwin" :offers '(:os "darwin" :lisps ("sbcl" "ccl")))
        (c:announce a "fix-1" "mac" :repo "r" :path "/w/r" :pids '(41 42))
        (c:reserve-version a "r" "0.2.0" "fix-1")
        (c:mark-published a "r" "0.1.0" :lane "fix-1")
        (c:post-message a '(:lane "fix-1") :question "ready?" :data '(:n 1/3 :s "a \"q\""))
        (c:post-message a :everyone :notice "gone")
        (c:post-task a "Run the suite." "fix-1" :needs '(:os "darwin"))
        (c:post-task a "Gone." "fix-1")
        (c:take-task a "win-1" :host "mac")
        (ok (c:delete-message a 3))
        (ok (c:delete-task a 2))
        (s:close-store a))
      (let ((b (server-store server namespace :clock (clock-at 1001) :lease 600)))
        (ok (equal '(:os "darwin" :lisps ("sbcl" "ccl")) (c:host-offers (c:find-host b "mac"))))
        (let ((lane (c:find-announcement b "fix-1")))
          (ok lane)
          (ok (equal '(41 42) (c:announcement-pids lane)))
          (ok (eql 1600 (c:announcement-expires-at lane)) "integer times stay integers"))
        (ok (equal '("0.2.0") (mapcar #'c:reservation-version (c:list-reservations b :repo "r"))))
        (ok (c:version-published-p b "r" "0.1.0"))
        (ok (equal '("r 0.1.0 is published." "ready?") (texts (c:read-messages b))))
        (ok (equal '(:n 1/3 :s "a \"q\"")
                   (c:message-data (first (c:read-messages b :topics '((:lane "fix-1")))))))
        (let ((task (c:find-task b 1)))
          (ok (eq :taken (c:task-state task)))
          (ok (equal "win-1" (c:task-taker task))))
        (ok (= 3 (c:board-cursor b)) "the deleted cursor stays counted")
        (ok (= 4 (c:message-cursor (c:post-message b :everyone :notice "next"))))
        (ok (= 3 (c:task-id (c:post-task b "Another." "fix-1"))))))))

(deftest other-real-times-on-a-server-come-back-as-double-floats
  (on-each-server (server)
    (let ((store (server-store server (fresh-namespace server)
                               :clock (constantly 2001/2) :lease 600)))
      (c:announce store "l" "mac")
      (let ((expires (c:announcement-expires-at (c:find-announcement store "l"))))
        (ok (typep expires 'double-float))
        (ok (= 1600.5d0 expires))))))

(deftest takers-on-separate-connections-never-share-a-task
  (on-each-server (server)
    (let* ((namespace (fresh-namespace server))
           (asker (server-store server namespace))
           (stores (loop repeat 4 collect (server-store server namespace))))
      (dotimes (i 20)
        (c:post-task asker (format nil "task ~D" i) "asker"))
      (let* ((results (race 4 (lambda (i)
                                (loop for task = (c:take-task (nth i stores)
                                                              (format nil "lane-~D" i))
                                      while task
                                      collect (c:task-id task)))))
             (ids (reduce #'append results)))
        (ok (notany (lambda (r) (typep r 'error)) results) (format nil "~S" results))
        (ok (equal (loop for i from 1 to 20 collect i) (sort (copy-list ids) #'<))
            "each task taken exactly once")
        (ok (= 20 (length (c:list-tasks asker :state :taken))))))))

(deftest one-version-reserved-on-separate-connections-has-one-holder
  (on-each-server (server)
    (let* ((namespace (fresh-namespace server))
           (stores (loop repeat 4 collect (server-store server namespace))))
      (dolist (version '("1.0.0" "1.1.0" "1.2.0"))
        (let ((results (race 4 (lambda (i)
                                 (c:reserve-version (nth i stores) "r" version
                                                    (format nil "lane-~D" i))))))
          (ok (= 1 (count-if (lambda (r) (typep r 'c:reservation)) results))
              (format nil "~A: one winner in ~S" version results))
          (ok (= 3 (count-if (lambda (r) (typep r 'c:version-held)) results))
              (format nil "~A: three refusals" version)))))))

(deftest posts-on-separate-connections-get-distinct-cursors
  (on-each-server (server)
    (let* ((namespace (fresh-namespace server))
           (stores (loop repeat 4 collect (server-store server namespace)))
           (results (race 4 (lambda (i)
                              (loop repeat 10
                                    collect (c:message-cursor
                                             (c:post-message (nth i stores) :everyone :notice
                                                             (format nil "from ~D" i))))))))
      (ok (notany (lambda (r) (typep r 'error)) results) (format nil "~S" results))
      (ok (equal (loop for i from 1 to 40 collect i)
                 (sort (reduce #'append results) #'<)))
      (ok (= 40 (c:board-cursor (first stores))))
      (ok (= 40 (length (c:read-messages (first stores))))))))

(deftest wait-messages-on-a-server-wakes-for-a-post-on-another-connection
  (on-each-server (server)
    (let* ((namespace (fresh-namespace server))
           (a (server-store server namespace :poll-interval 1/10))
           (b (server-store server namespace))
           (start (get-internal-real-time))
           (poster (cc:make-thread
                    (lambda ()
                      (sleep 0.3)
                      (c:post-message b '(:repo "other") :notice "skip")
                      (c:post-message b '(:lane "l") :question "for l"))
                    :name "collab sql poster")))
      (multiple-value-bind (messages cursor)
          (c:wait-messages a :topics '((:lane "l")) :timeout 20)
        (cc:join-thread poster)
        (ok (equal '("for l") (texts messages)))
        (ok (= 2 cursor))
        (ok (< (/ (- (get-internal-real-time) start) internal-time-units-per-second) 5)
            "woke well before the timeout")))))
