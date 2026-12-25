(in-package #:collab-backend-sql)

;;; Column values. Plain data (offers, pids, needs, data, topics) is stored
;;; as S-expression text and read back with sexp-protocol's safe reader:
;;; nothing is evaluated, and only keywords are read as symbols. Equal plain
;;; data prints as the same text, so a topic filter compares text in SQL.
;;; NIL is stored as SQL NULL. Times are SQL numbers: an integer stays
;;; exact, any other real is stored as a double float.

(defun %character-strings (value)
  "VALUE with every string a (VECTOR CHARACTER). A BASE-STRING prints readably
as #.(COERCE …), which DECODE-DATA's safe reader refuses."
  (typecase value
    (cons (cons (%character-strings (car value)) (%character-strings (cdr value))))
    (string (if (typep value '(array character (*)))
                value
                (coerce value '(simple-array character (*)))))
    (t value)))

(defun encode-data (value)
  "→ the column text of plain data VALUE, or NIL (SQL NULL) for NIL."
  (and value
       (with-standard-io-syntax
           (let ((*package* (find-package '#:collab-backend-sql))
                 (*print-readably* t)
                 (*print-pretty* nil))
             (prin1-to-string (%character-strings value))))))

(defun %read-keyword (name keywordp)
  (if keywordp
      (intern name '#:keyword)
      (error 'sql-store-error
             :message (format nil "Stored data holds the symbol ~A: ~
                                   only keywords are plain data." name))))

(defun decode-data (text)
  "→ the plain data stored as TEXT; NIL for SQL NULL. Text that does not
read as plain data signals SQL-STORE-ERROR."
  (and text
       (handler-case
           (sexp-protocol:safe-read-sexp text :unknown-symbol #'%read-keyword)
         (serdes-protocol:serdes-error (e)
           (error 'sql-store-error
                  :message (format nil "A stored value is not plain data: ~A" e))))))

(defun encode-time (time)
  "→ TIME as a SQL number: integers as they are, other reals as doubles."
  (if (integerp time)
      time
      (coerce time 'double-float)))

(defun encode-keyword (keyword)
  "→ the column text of a state, kind or outcome keyword."
  (and keyword (string-downcase (symbol-name keyword))))

(defun decode-keyword (text choices)
  "→ the keyword among CHOICES whose column text is TEXT, or NIL."
  (and text
       (or (find text choices :key #'encode-keyword :test #'string=)
           (error 'sql-store-error
                  :message (format nil "Unknown stored value ~S (one of ~{~(~A~)~^, ~} expected)."
                                   text choices)))))

(defun %rows (connection statement &optional params)
  "Run STATEMENT with PARAMS on CONNECTION to completion. → its rows,
plists keyed by column keyword. The result is closed either way."
  (let ((result (sql:execute connection statement params)))
    (unwind-protect (sql:fetch-all result)
      (sql:close-result result))))

(defun %row (connection statement &optional params)
  "→ the first row of STATEMENT, or NIL."
  (first (%rows connection statement params)))

(defun %run (connection statement &optional params)
  "Run STATEMENT for its effect. → NIL."
  (sql:close-result (sql:execute connection statement params))
  nil)
