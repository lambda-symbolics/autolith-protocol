(in-package #:autolith-protocol)

;;;; -- World Socket Frames --

(-> world-frame-maximum-payload-size () (unsigned-byte 32))
(defun world-frame-maximum-payload-size ()
  "Return the largest size representable by the four-byte payload length."
  #xffffffff)

(define-condition world-frame-error (world-protocol-error)
  ((reason :initarg       :reason
           :reader        world-frame-error-reason
           :type          keyword
           :documentation "The reason the frame could not be encoded or decoded.")
   (cause  :initarg       :cause
           :initform      nil
           :reader        world-frame-error-cause
           :documentation "The original error, if the failure has an underlying cause."))
  (:documentation "Invalid frame data. No transport boundary was lost."))

(-> world-frame--fail (keyword &optional (option condition)) nil)
(defun world-frame--fail (reason &optional cause)
  "Signal a frame error without including peer data in its message."
  (error 'world-frame-error :reason reason :cause cause
                            :message (format nil "Invalid world frame (~(~A~))." reason)))

(-> world-frame--read-octets (stream (vector (unsigned-byte 8)) integer &key (:allow-end-p boolean)) boolean)
(defun world-frame--read-octets (stream octets end &key allow-end-p)
  "Fill OCTETS up to END, or return false if EOF is allowed and nothing was read."
  (loop with start = 0
        while (< start end)
        do (let ((next (read-sequence octets stream :start start :end end)))
             (when (= start next)
               (when (and allow-end-p (zerop start))
                 (return-from world-frame--read-octets nil))
               (error 'world-terminal-error :operation ':read
                                            :message   "The world stream ended inside a frame."))
             (setf start next)))
  t)

(-> world-frame--payload-octets (stream) (option (vector (unsigned-byte 8))))
(defun world-frame--payload-octets (stream)
  "Read one payload. Return NIL at clean EOF. Allocate as bytes arrive."
  (let ((header (make-array 4 :element-type '(unsigned-byte 8))))
    (when (world-frame--read-octets stream header 4 :allow-end-p t)
      (let* ((size       (reduce (lambda (accumulator octet) (+ (ash accumulator 8) octet))
                                 header :initial-value 0))
             (chunk-size (min size 65536)))
        (if (<= size chunk-size)
            (let ((payload (make-array size :element-type '(unsigned-byte 8))))
              (world-frame--read-octets stream payload size)
              payload)
            (let ((chunks  (loop for left downfrom size by chunk-size
                                 while (plusp left)
                                 for count = (min left chunk-size)
                                 for chunk = (make-array count :element-type '(unsigned-byte 8))
                                 do (world-frame--read-octets stream chunk count)
                                 collect chunk))
                  (payload (make-array size :element-type '(unsigned-byte 8))))
              (loop for chunk in chunks
                    for start from 0 by chunk-size
                    do (replace payload chunk :start1 start))
              payload))))))

(-> world-frame--keyword-name-p (string) boolean)
(defun world-frame--keyword-name-p (name)
  "Return true if NAME is nonempty and consists of ASCII letters, digits or hyphens."
  (and (plusp (length name))
       (every (lambda (character)
                (or (char<= #\A character #\Z) (char<= #\a character #\z)
                    (char<= #\0 character #\9) (char= character #\-)))
              name)))

(-> world-frame--keyword (string) (option keyword))
(defun world-frame--keyword (name)
  "Find an existing keyword by safe, case-insensitive wire spelling."
  (when (world-frame--keyword-name-p name)
    (values (find-symbol (if (some #'lower-case-p name) (string-upcase name) name) '#:keyword))))

(-> world-frame-name-p (t) boolean)
(defun world-frame-name-p (value)
  "Return true for keywords and canonical uninterned wire names."
  (and (symbolp value)
       (or (keywordp value)
           (and (null (symbol-package value))
                (world-frame--keyword-name-p (symbol-name value))
                (notany #'lower-case-p (symbol-name value))))))

(-> world-frame-rational-p (t) boolean)
(defun world-frame-rational-p (value)
  "Return true if VALUE is an integer or ratio, both represented in decimal on the wire."
  (rationalp value))

(-> world-frame--decimal-digits-p (string integer integer) boolean)
(defun world-frame--decimal-digits-p (source start end)
  "Return true if the given range contains only ASCII decimal digits."
  (loop for index from start below end always (char<= #\0 (char source index) #\9)))

(-> world-frame--integer (string &key (:start (integer 0)) (:end (option (integer 0))))
    (option integer))
(defun world-frame--integer (source &key (start 0) (end (length source)))
  "Parse a signed decimal integer, or return NIL."
  (let ((digits (if (and (< start end) (find (char source start) "+-")) (1+ start) start)))
    (when (and (< digits end) (world-frame--decimal-digits-p source digits end))
      (values (parse-integer source :start start :end end :radix 10)))))

(-> world-frame--finite-float-p (float) boolean)
(defun world-frame--finite-float-p (value)
  "Return true if VALUE is finite."
  (not (or (sb-ext:float-infinity-p value) (sb-ext:float-nan-p value))))

(-> world-frame--float (string) (option float))
(defun world-frame--float (token)
  "Parse a finite decimal float, or return NIL. Read only validated decimal syntax."
  (let* ((size   (length token))
         (marker (position-if (lambda (character) (find character "eEsSfFdDlL")) token))
         (end    (or marker size))
         (point  (position #\. token :end end))
         (start  (if (and (plusp end) (find (char token 0) "+-")) 1 0)))
    (when (and (or point marker)
               (< start (if point (1- end) end))
               (world-frame--decimal-digits-p token start (or point end))
               (or (not point) (world-frame--decimal-digits-p token (1+ point) end))
               (or (not marker)
                   (let* ((next   (1+ marker))
                          (digits (if (and (< next size) (find (char token next) "+-"))
                                      (1+ next) next)))
                     (and (< digits size) (world-frame--decimal-digits-p token digits size)))))
      (handler-case
          (with-standard-io-syntax
            (let* ((*read-eval*                 nil)
                   (*read-default-float-format* 'double-float)
                   (text                        (if (and (not marker) point (= (1+ point) end))
                                                    (concatenate 'string token "0")
                                                    token))
                   (value                       (read-from-string text)))
              (when (and (floatp value) (world-frame--finite-float-p value)) value)))
        ((or arithmetic-error reader-error) (cause) (world-frame--fail ':number cause))))))

(-> world-frame--atom (string hash-table) t)
(defun world-frame--atom (token names)
  "Parse TOKEN as a scalar. Reuse unfamiliar names from the frame-local NAMES table."
  (cond
    ((string-equal token "nil")
     nil)
    ((string-equal token "t")
     t)
    ((and (plusp (length token)) (char= (char token 0) #\:))
     (let ((name (subseq token 1)))
       (unless (world-frame--keyword-name-p name) (world-frame--fail ':keyword))
       (let ((canonical (nstring-upcase name)))
         (or (gethash canonical names)
             (find-symbol canonical '#:keyword)
             (setf (gethash canonical names) (make-symbol canonical))))))
    (t
     (let ((slash (position #\/ token)))
       (or (if slash
               (let ((numerator   (world-frame--integer token :end slash))
                     (denominator (world-frame--integer token :start (1+ slash))))
                 (and numerator denominator (plusp denominator) (/ numerator denominator)))
               (or (world-frame--integer token) (world-frame--float token)))
           (world-frame--fail ':syntax))))))

(-> world-frame--parse (string) t)
(defun world-frame--parse (source)
  "Parse one data form from SOURCE using a stack of open lists."
  (let ((index 0)
        (size  (length source))
        (names (make-hash-table :test #'equal))
        (lists nil))
    (labels ((peek ()
               "Return the next character, or NIL at the end of SOURCE."
               (and (< index size) (char source index)))

             (take-character ()
               "Consume the next character."
               (prog1 (or (peek) (world-frame--fail ':syntax)) (incf index)))

             (space-p (character)
               "Return true if CHARACTER is a frame whitespace character."
               (not (null (member character '(#\Space #\Tab #\Return #\Newline)))))

             (skip-space ()
               "Consume frame whitespace."
               (loop while (space-p (peek)) do (incf index)))

             (read-string-value ()
               "Read a string with quote and backslash escapes."
               (let ((start   index)
                     (escapes 0))
                 (loop for character = (take-character)
                       until (char= character #\")
                       do (when (char= character #\\)
                            (unless (find (take-character) '(#\" #\\))
                              (world-frame--fail ':syntax))
                            (incf escapes)))
                 (let ((end (1- index)))
                   (if (zerop escapes)
                       (subseq source start end)
                       (let ((value (make-string (- end start escapes))))
                         (loop for input from start below end
                               for output from 0
                               do (when (char= (char source input) #\\) (incf input))
                                  (setf (char value output) (char source input)))
                         value)))))

             (read-atom ()
               "Consume the next scalar token."
               (let ((start index))
                 (loop for character = (peek)
                       while (and character (not (space-p character))
                                  (not (find character '(#\( #\) #\"))))
                       do (incf index))
                 (world-frame--atom (subseq source start index) names)))

             (structured (value)
               "Convert null and false and validate a member of an object or array."
               (cond
                 ((null value)
                  (json-false))
                 ((eq value ':null)
                  nil)
                 ((or (eq value t) (stringp value) (numberp value)
                      (hash-table-p value) (vectorp value))
                  value)
                 (t
                  (world-frame--fail ':syntax))))

             (finish-list (values)
               "Interpret a completed list, including any reserved collection marker."
               (case (first values)
                 (:object
                  (let ((object (make-hash-table :test #'equal)))
                    (dolist (entry (rest values) object)
                      (unless (and (consp entry) (consp (rest entry)) (null (cddr entry))
                                   (stringp (first entry))
                                   (not (nth-value 1 (gethash (first entry) object))))
                        (world-frame--fail ':syntax))
                      (setf (gethash (first entry) object) (structured (second entry))))))
                 (:array
                  (map 'vector #'structured (rest values)))
                 (otherwise
                  values))))
      (loop
        (skip-space)
        (if (eql (peek) #\()
            (progn (take-character) (push nil lists))
            (let ((value (case (peek)
                           (#\)
                            (unless lists (world-frame--fail ':syntax))
                            (take-character)
                            (finish-list (nreverse (pop lists))))
                           (#\"
                            (take-character)
                            (read-string-value))
                           (otherwise
                            (read-atom)))))
              (if lists
                  (push value (first lists))
                  (progn
                    (skip-space)
                    (unless (= index size) (world-frame--fail ':trailing))
                    (return value)))))))))

(-> world-frame--decode-payload ((vector (unsigned-byte 8)) &key (:start (integer 0))) list)
(defun world-frame--decode-payload (octets &key (start 0))
  "Decode the payload portion of OCTETS."
  (unless (< start (length octets)) (world-frame--fail ':size))
  (handler-case
      (let ((message (world-frame--parse (utf8-octets-to-string octets :start start))))
        (unless (consp message) (world-frame--fail ':syntax))
        message)
    (utf8-conversion-failed (cause) (world-frame--fail ':encoding cause))
    (sb-kernel::control-stack-exhausted (cause) (world-frame--fail ':decoding cause))))

(-> world-frame-read (stream) (values list (integer 0)))
(defun world-frame-read (stream)
  "Read one frame. Return the decoded message and frame size in octets, or NIL and zero at clean EOF."
  (if-let ((octets (world-frame--payload-octets stream)))
    (values (world-frame--decode-payload octets) (+ 4 (length octets)))
    (values nil 0)))

(-> world-frame-decode ((vector (unsigned-byte 8))) list)
(defun world-frame-decode (octets)
  "Decode OCTETS as exactly one complete frame."
  (unless (>= (length octets) 4)
    (world-frame--fail ':truncated))
  (let ((length (reduce (lambda (accumulator octet) (+ (ash accumulator 8) octet))
                        octets :end 4 :initial-value 0)))
    (unless (= (+ 4 length) (length octets))
      (world-frame--fail ':size))
    (world-frame--decode-payload octets :start 4)))

(-> world-frame--emit (list &optional (option stream)) (values (integer 0) (integer 0)))
(defun world-frame--emit (message &optional stream)
  "Return the validated UTF-8 payload size and value count. Write to STREAM if supplied."
  (unless (consp message)
    (world-frame--fail ':syntax))
  (let ((count  0)
        (octets 0)
        (work   (list (list :value message)))
        (active (make-hash-table :test #'eq)))
    (labels ((emit-character (character)
               "Count the UTF-8 bytes of CHARACTER. Write CHARACTER to STREAM if supplied."
               (let ((code (char-code character)))
                 (incf octets (cond
                                ((< code #x80)
                                 1)
                                ((< code #x800)
                                 2)
                                ((or (<= #xd800 code #xdfff) (> code #x10ffff))
                                 (world-frame--fail ':encoding))
                                ((< code #x10000)
                                 3)
                                (t
                                 4))))
               (when (> octets (world-frame-maximum-payload-size))
                 (world-frame--fail ':size))
               (when stream
                 (write-char character stream)))

             (emit-text (text)
               "Count TEXT and write to STREAM if supplied."
               (loop for character across text do (emit-character character)))

             (begin (value)
               "Mark an open collection, rejecting a cycle through its members."
               (when (gethash value active) (world-frame--fail ':syntax))
               (setf (gethash value active) t)
               (push (list :close value) work))

             (emit-name (value)
               "Emit one canonical wire name."
               (let ((name (symbol-name value)))
                 (unless (if (keywordp value)
                             (eq (world-frame--keyword name) value)
                             (world-frame-name-p value))
                   (world-frame--fail ':keyword))
                 (emit-character #\:)
                 (loop for character across name do (emit-character (char-downcase character)))))

             (emit (value structured-p)
               "Emit a scalar or schedule a collection and its members."
               (incf count)
               (when structured-p
                 (cond
                   ((null value)
                    (setf value ':null))
                   ((json-false-p value)
                    (setf value nil))
                   ((or (eq value t) (eq value ':null) (stringp value) (numberp value)
                        (hash-table-p value) (vectorp value))
                    nil)
                   (t
                    (world-frame--fail ':syntax))))
               (typecase value
                 (cons
                  (unless (proper-list-p value) (world-frame--fail ':syntax))
                  (begin value)
                  (emit-character #\()
                  (push (list :list value t) work))
                 (string
                  (emit-character #\")
                  (loop for character across value
                        do (when (find character '(#\" #\\)) (emit-character #\\))
                           (emit-character character))
                  (emit-character #\"))
                 (hash-table
                  (begin value)
                  (incf count)
                  (emit-text "(:object")
                  (let ((keys (sort (loop for key being the hash-keys of value
                                          collect (if (stringp key) key (world-frame--fail ':syntax)))
                                    #'string<)))
                    (when keys (push (list :object value keys) work))))
                 (vector
                  (begin value)
                  (incf count)
                  (emit-text "(:array")
                  (when (plusp (length value)) (push (list :array value 0) work)))
                 ((member t nil)
                  (emit-text (if value "t" "nil")))
                 (symbol
                  (emit-name value))
                 (rational
                  (emit-text (princ-to-string value)))
                 (float
                  (unless (world-frame--finite-float-p value) (world-frame--fail ':number))
                  (emit-text (princ-to-string value)))
                 (otherwise
                  (world-frame--fail ':syntax))))

             (step-output (task)
               "Emit one item and schedule its continuation if necessary."
               (destructuring-bind (kind &optional value position) task
                 (ecase kind
                   (:value
                    (emit value position))
                   (:close
                    (emit-character #\))
                    (remhash value active))
                   (:end-member
                    (emit-character #\)))
                   (:list
                    (unless position (emit-character #\Space))
                    (when (rest value) (push (list :list (rest value)) work))
                    (emit (first value) nil))
                   (:array
                    (emit-character #\Space)
                    (when (< (1+ position) (length value))
                      (push (list :array value (1+ position)) work))
                    (emit (aref value position) t))
                   (:object
                    (let ((key (first position)))
                      (when (rest position)
                        (when (string= key (second position)) (world-frame--fail ':syntax))
                        (push (list :object value (rest position)) work))
                      (incf count)
                      (emit-text " (")
                      (emit key nil)
                      (emit-character #\Space)
                      (push '(:end-member) work)
                      (emit (gethash key value) t)))))))
      (with-standard-io-syntax
        (let ((*read-default-float-format* 'double-float))
          (loop while work do (step-output (pop work))))))
    (values octets count)))

(-> world-frame-size (list &key (:header-p boolean)) (values (integer 0) (integer 0)))
(defun world-frame-size (message &key (header-p t))
  "Return the validated UTF-8 size and value count. Include the header if HEADER-P is true."
  (handler-case
      (multiple-value-bind (octets count) (world-frame--emit message)
        (values (+ (if header-p 4 0) octets) count))
    (sb-kernel::control-stack-exhausted (cause) (world-frame--fail ':encoding cause))))

(-> world-frame--render (list) string)
(defun world-frame--render (message)
  "Render MESSAGE as one data form."
  (with-output-to-string (stream)
    (world-frame--emit message stream)))

(-> world-frame-encode (list) (vector (unsigned-byte 8)))
(defun world-frame-encode (message)
  "Return the binary header and UTF-8 payload of MESSAGE as one frame."
  (let* ((payload (handler-case (utf8-string-to-octets (world-frame--render message))
                    (utf8-conversion-failed (cause) (world-frame--fail ':encoding cause))
                    (sb-kernel::control-stack-exhausted (cause) (world-frame--fail ':encoding cause))))
         (size    (length payload)))
    (let ((frame (make-array (+ 4 size) :element-type '(unsigned-byte 8))))
      (dotimes (index 4)
        (setf (aref frame index) (ldb (byte 8 (* 8 (- 3 index))) size)))
      (replace frame payload :start1 4)
      frame)))

(-> world-frame-write (stream list) null)
(defun world-frame-write (stream message)
  "Write and flush one frame for MESSAGE to binary STREAM."
  (write-sequence (world-frame-encode message) stream)
  (finish-output stream)
  nil)


;;;; -- World Socket Streams --

(-> world-mux--socket-stream (sb-bsd-sockets:socket) stream)
(defun world-mux--socket-stream (socket)
  "Return the buffered octet stream for SOCKET."
  (sb-bsd-sockets:socket-make-stream socket :input t :output t
                                           :element-type '(unsigned-byte 8)
                                           :buffering    ':full))

(-> world-mux--connect-socket (string (integer 1 65535)) sb-bsd-sockets:socket)
(defun world-mux--connect-socket (host port)
  "Connect to the numeric IPv4 endpoint at HOST and PORT."
  (let ((socket (make-instance 'sb-bsd-sockets:inet-socket :type ':stream :protocol ':tcp)))
    (handler-case
        (progn
          (setf (sb-bsd-sockets:sockopt-tcp-nodelay socket) t)
          (sb-bsd-sockets:socket-connect socket (sb-bsd-sockets:make-inet-address host) port)
          socket)
      (error (condition)
        ; mallet:suppress no-ignore-errors -- cleanup must not mask a connection failure
        (ignore-errors (sb-bsd-sockets:socket-close socket))
        (error 'world-terminal-error :operation ':connect :cause condition
                                     :message "Could not connect to the world endpoint.")))))
