(in-package #:autolith-protocol)

;;;; -- Physical World Connections --

(defstruct world-mux-item
  "One queue entry with optional writer preparation and post-flush actions."
  payload
  (size 0)
  prepare
  after)

(defstruct world-mux-queue
  "A FIFO whose caller serializes access."
  head
  tail
  (frames 0)
  (octets 0))

(defstruct world-mux-ticket
  "One outstanding request and its eventual wire outcome."
  identifier
  method
  operation-id
  route
  retiring-subscription-id
  outcome)

(defstruct world-mux-route
  "An ordered subscription and the local state needed to retire or restore it."
  connection
  identifier
  channel-id
  topics
  fields
  request-id
  principal
  epoch
  (cursor 0)
  requested-epoch
  requested-cursor
  (received-cursor 0)
  (queue (make-world-mux-queue))
  cut
  ready-p
  received-ready-p
  received-closed-p
  received-close-reason
  (outstanding-frames 0)
  (outstanding-octets 0)
  close-reason
  output-failed-p
  ;; Published under the connection mutex before unexpected physical retirement.
  unexpected-loss-p
  cleanup-function
  prepare-function
  ready-function
  event-function
  delivery-error-function
  unhandled-event-function
  close-function
  worker)

(-> world-mux-route-watches-p (world-mux-route) boolean)
(defun world-mux-route-watches-p (route)
  "Return true if ROUTE is read-only."
  (not (null (getf (world-mux-route-fields route) :watches-p))))

(-> world-mux-route-approves-p (world-mux-route) boolean)
(defun world-mux-route-approves-p (route)
  "Return true if ROUTE can receive approval requests."
  (not (null (getf (world-mux-route-fields route) :approves-p))))

(-> world-mux-route-evaluates-p (world-mux-route) boolean)
(defun world-mux-route-evaluates-p (route)
  "Return true if ROUTE accepts evaluation requests."
  (not (null (getf (world-mux-route-fields route) :evaluates-p))))

(defstruct (world-mux-resumption (:constructor make-world-mux-resumption ()) (:copier nil))
  "Private state for resuming an operation scope at the same world endpoint."
  (lock (make-lock "Autolith world resumption"))
  active-p
  host
  port
  server-id
  scope
  (counter 0))

(defstruct world-mux-connection
  "State common to the consumer and provider ends of the physical protocol."
  socket
  stream
  server
  endpoint
  capabilities
  ;; Informational metadata from hello, not a process identity or authority.
  client-pid
  hello
  physical-ready-p
  failure
  principal
  scope
  resumption
  scope-lease
  (operation-counter 0)
  (request-counter 0)
  (route-counter 0)
  (last-subscription 0)
  (lock (make-lock "Autolith world connection"))
  (changed (make-condition-variable :name "Autolith world connection"))
  (output (make-world-mux-queue))
  (work (make-world-mux-queue))
  (control (make-world-mux-queue))
  (queries (make-world-mux-queue))
  (pending (make-hash-table))
  (routes (make-hash-table :test 'equal))
  ;; Client subscription IDs with an unsubscribe reply still pending.
  (retiring-subscriptions (make-hash-table :test 'equal))
  upload-store
  reason
  draining-p
  closing-p
  closed-p
  writer
  supervisor
  workers)

(defvar *world-mux-failure-reporter* nil
  "An optional function of a context string and a condition for local diagnostics.")

(-> world-mux--report-failure (string condition) null)
(defun world-mux--report-failure (context condition)
  "Report CONDITION in CONTEXT to the local diagnostic function."
  (when *world-mux-failure-reporter*
    (handler-case
        (funcall *world-mux-failure-reporter* context condition)
      ((or error sb-kernel::control-stack-exhausted) ()
        nil)))
  nil)

(-> world-mux--wake (world-mux-connection) null)
(defun world-mux--wake (connection)
  "Wake every observer after changing connection state under its mutex."
  (sb-thread:condition-broadcast (world-mux-connection-changed connection))
  nil)

(-> world-mux--wait (world-mux-connection) t)
(defun world-mux--wait (connection)
  "Wait for state to change, releasing and reacquiring the connection mutex."
  (condition-wait (world-mux-connection-changed connection)
                  (world-mux-connection-lock connection)))

(-> world-mux--queue-add (world-mux-queue list) boolean)
(defun world-mux--queue-add (queue items)
  "Append ITEMS atomically and return true."
  (when items
    (if (world-mux-queue-tail queue)
        (setf (rest (world-mux-queue-tail queue)) items)
        (setf (world-mux-queue-head queue) items))
    (setf (world-mux-queue-tail queue) (last items))
    (incf (world-mux-queue-frames queue) (length items))
    (incf (world-mux-queue-octets queue) (reduce #'+ items :key #'world-mux-item-size)))
  t)

(-> world-mux--queue-pop (world-mux-queue) (option world-mux-item))
(defun world-mux--queue-pop (queue)
  "Remove and return the front item."
  (when-let ((item (pop (world-mux-queue-head queue))))
    (unless (world-mux-queue-head queue)
      (setf (world-mux-queue-tail queue) nil))
    (decf (world-mux-queue-frames queue))
    (decf (world-mux-queue-octets queue) (world-mux-item-size item))
    item))

(-> world-mux--output-item (list &optional (option function)) world-mux-item)
(defun world-mux--output-item (packet &optional after)
  "Encode PACKET for the output queue."
  (let ((frame (world-frame-encode packet)))
    (make-world-mux-item :payload frame :size (length frame) :after after)))

(defgeneric world-mux-route-output-item (route packet)
  (:documentation "Prepare an output item for PACKET on ROUTE."))

(defmethod world-mux-route-output-item ((route world-mux-route) packet)
  "Encode ordinary route output directly."
  (let ((item (world-mux--output-item packet)))
    (setf (world-mux-item-prepare item)
          (lambda () (unless (world-mux-route-output-failed-p route) item)))
    item))

(-> world-mux--enqueue-output (world-mux-connection list) boolean)
(defun world-mux--enqueue-output (connection items)
  "Queue ITEMS under the connection mutex if the connection is open."
  (unless (world-mux-connection-reason connection)
    (world-mux--queue-add (world-mux-connection-output connection) items)
    (world-mux--wake connection)
    t))

(-> world-mux--stop-locked (world-mux-connection keyword) null)
(defun world-mux--stop-locked (connection reason)
  "Stop physical I/O once with the mutex held, then wake workers and waiters."
  (unless (world-mux-connection-reason connection)
    (setf (world-mux-connection-reason connection) reason
          (world-mux-connection-physical-ready-p connection) nil)
    (clrhash (world-mux-connection-retiring-subscriptions connection))
    (when (world-mux-connection-server connection)
      (loop for route being the hash-values of (world-mux-connection-routes connection)
            unless (world-mux-route-close-reason route)
              do (when (member reason '(:disconnected :protocol-error))
                   (setf (world-mux-route-unexpected-loss-p route) t))
                 (world-mux--finish-route-locked route reason)))
    ; mallet:suppress no-ignore-errors -- the socket may already have failed
    (ignore-errors (sb-bsd-sockets:socket-shutdown (world-mux-connection-socket connection)
                                                  :direction ':io)))
  (world-mux--wake connection))

(-> world-mux--stop (world-mux-connection keyword) null)
(defun world-mux--stop (connection reason)
  "Shut down physical I/O before any joins."
  (with-lock-held ((world-mux-connection-lock connection))
    (world-mux--stop-locked connection reason)))

(-> world-mux--fail-io (world-mux-connection condition &key (:reason keyword)) null)
(defun world-mux--fail-io (connection condition &key (reason ':disconnected))
  "Record the original failure and stop a connection whose stream cannot continue."
  (let ((report-p nil))
    (with-lock-held ((world-mux-connection-lock connection))
      (unless (world-mux-connection-reason connection)
        (setf (world-mux-connection-failure connection) condition
              report-p t)
        (world-mux--stop-locked connection reason)))
    (when report-p (world-mux--report-failure "World transport stopped" condition)))
  nil)

(-> world-mux--send-terminal-frame (sb-bsd-sockets:socket (vector (unsigned-byte 8))) boolean)
(defun world-mux--send-terminal-frame (socket frame)
  "Send FRAME on a nonblocking socket until complete or backpressured."
  (loop
    (multiple-value-bind (count interrupted-p)
        (sb-sys:without-interrupts
          (let ((count (sb-bsd-sockets:socket-send socket frame nil :nosignal t)))
            ;; SBCL returns NIL for both EAGAIN and EINTR. Retry only EINTR.
            (values count (and (not count)
                               (= (sb-bsd-sockets::socket-errno) sb-bsd-sockets-internal::eintr)))))
      (cond
        (interrupted-p
         nil)
        ((or (not count) (zerop count))
         (return nil))
        ((= count (length frame))
         (return t))
        (t
         (setf frame (subseq frame count)))))))

(-> world-mux--send-terminal-locked (world-mux-connection (vector (unsigned-byte 8)) keyword) boolean)
(defun world-mux--send-terminal-locked (connection frame reason)
  "Send a terminal frame at an idle writer boundary and shut down without waiting."
  (let ((sent-p nil))
    (unless (or (world-mux-connection-reason connection)
                (world-mux-queue-head (world-mux-connection-output connection)))
      (let ((socket (world-mux-connection-socket connection)))
        (setf sent-p
              (handler-case
                  (progn
                    (setf (sb-bsd-sockets:non-blocking-mode socket) t)
                    (world-mux--send-terminal-frame socket frame))
                (error () nil)))))
    (world-mux--stop-locked connection reason)
    sent-p))

(-> world-mux--prepare-item (world-mux-item) (option world-mux-item))
(defun world-mux--prepare-item (item)
  "Prepare a queued item without touching the stream. Report and discard failed items."
  (handler-case
      (if (world-mux-item-prepare item) (funcall (world-mux-item-prepare item)) item)
    ((or error sb-kernel::control-stack-exhausted) (condition)
      (world-mux--report-failure "Preparing world output" condition)
      nil)))

(-> world-mux--complete-item (world-mux-item) null)
(defun world-mux--complete-item (item)
  "Release an output item and report any failure of its completion callback."
  (when-let ((after (world-mux-item-after item)))
    (handler-case (funcall after)
      ((or error sb-kernel::control-stack-exhausted) (condition)
        (world-mux--report-failure "Completing world output" condition))))
  nil)

(-> world-mux--write-loop (world-mux-connection) null)
(defun world-mux--write-loop (connection)
  "Write queued frames in order and release each item after flushing it."
  (let ((queue  (world-mux-connection-output connection))
        (stream (world-mux-connection-stream connection)))
    (handler-case
        (loop for item = (with-lock-held ((world-mux-connection-lock connection))
                           (loop until (or (world-mux-connection-reason connection)
                                           (world-mux-queue-head queue))
                                 do (world-mux--wait connection))
                           (unless (world-mux-connection-reason connection)
                             (first (world-mux-queue-head queue))))
              while item
              do (when-let ((prepared (world-mux--prepare-item item)))
                   ;; After a write or flush signals, the bytes sent are not known.
                   (write-sequence (world-mux-item-payload prepared) stream)
                   (finish-output stream))
                 (with-lock-held ((world-mux-connection-lock connection))
                   (world-mux--queue-pop queue))
                 (world-mux--complete-item item))
      (error (condition) (world-mux--fail-io connection condition))))
  nil)

(-> world-mux--start-io (world-mux-connection sb-bsd-sockets:socket) null)
(defun world-mux--start-io (connection socket)
  "Install fresh physical I/O with the connection mutex held."
  (let ((stream (world-mux--socket-stream socket)))
    (setf (world-mux-connection-socket connection) socket
          (world-mux-connection-stream connection) stream
          (world-mux-connection-output connection) (make-world-mux-queue)
          (world-mux-connection-reason connection) nil
          (world-mux-connection-request-counter connection) 0
          (world-mux-connection-writer connection)
          (make-thread (lambda () (world-mux--write-loop connection)) :name "Autolith world writer")))
  nil)

(-> world-mux--finish-io (world-mux-connection) null)
(defun world-mux--finish-io (connection)
  "Join the writer and release physical resources after socket shutdown."
  (when-let ((writer (world-mux-connection-writer connection)))
    (sb-thread:join-thread writer :default nil))
  (when-let ((stream (world-mux-connection-stream connection)))
    ; mallet:suppress no-ignore-errors -- stream release follows a transport failure
    (ignore-errors (close stream :abort t)))
  (let ((abandoned
          (with-lock-held ((world-mux-connection-lock connection))
            (prog1 (loop for item = (world-mux--queue-pop (world-mux-connection-output connection))
                         while item collect item)
              (setf (world-mux-connection-output connection) (make-world-mux-queue)
                    (world-mux-connection-socket connection) nil
                    (world-mux-connection-stream connection) nil
                    (world-mux-connection-writer connection) nil)))))
    (dolist (item abandoned)
      (world-mux--complete-item item)))
  nil)

(-> world-mux-await-closed (world-mux-connection) null)
(defun world-mux-await-closed (connection)
  "Wait for the connection owner to finish transport and route cleanup."
  (when-let ((supervisor (world-mux-connection-supervisor connection)))
    (unless (eq supervisor (current-thread))
      (sb-thread:join-thread supervisor :default nil)))
  nil)

(-> world-mux--route-event (world-mux-route keyword &key (:cursor integer) (:data t) (:operation-id (option string))) list)
(defun world-mux--route-event (route topic &key cursor data operation-id)
  "Build a route event with typed payload DATA."
  (append (list :event :subscription-id (world-mux-route-identifier route)
                :epoch (world-mux-route-epoch route) :cursor cursor :topic topic)
          (when-let ((channel-id (world-mux-route-channel-id route)))
            (list :channel-id channel-id))
          (when operation-id (list :operation-id operation-id))
          (list :data data)))

(-> world-mux--finish-route-locked (world-mux-route (or keyword list)) null)
(defun world-mux--finish-route-locked (route reason)
  "Record one retirement reason and wake the route owner under the connection mutex."
  (unless (world-mux-route-close-reason route)
    (setf (world-mux-route-close-reason route) reason)
    (world-mux--wake (world-mux-route-connection route)))
  nil)

(-> world-mux--finish-routes (world-mux-connection keyword) null)
(defun world-mux--finish-routes (connection reason)
  "Retire all registered routes and wait outside the mutex for their owners."
  (let ((workers (with-lock-held ((world-mux-connection-lock connection))
                   (loop for route being the hash-values of (world-mux-connection-routes connection)
                         do (world-mux--finish-route-locked route reason)
                         collect (world-mux-route-worker route)))))
    (dolist (worker workers)
      (when worker (sb-thread:join-thread worker :default nil))))
  nil)

(-> world-mux--release-route (world-mux-route (option function)) null)
(defun world-mux--release-route (route callback)
  "Run the terminal callback outside transport locks, then release the slot for ROUTE."
  (let ((connection (world-mux-route-connection route)))
    (unwind-protect
         (when callback
           (handler-case (funcall callback (world-mux-route-close-reason route))
             ((or error sb-kernel::control-stack-exhausted) (condition)
               (world-mux--report-failure "Closing a world route" condition))))
      (with-lock-held ((world-mux-connection-lock connection))
          (setf (world-mux-route-queue route) (make-world-mux-queue)
                (world-mux-route-cut route) nil)
        (remhash (world-mux-route-identifier route) (world-mux-connection-routes connection))
        (world-mux--wake connection))))
  nil)
