(in-package #:autolith-protocol)

(defclass protocol-test-host ()
  ((ledger  :initform      (world-operation-ledger-create "protocol-test")
            :reader        protocol-test-host-ledger
            :documentation "The operation ledger for the test host.")
   (route   :initform      nil
            :accessor      protocol-test-host-route
            :documentation "The route that the peer registered.")
   (cleanup :initform      (sb-thread:make-semaphore)
            :reader        protocol-test-host-cleanup
            :documentation "The semaphore signaled when producer cleanup completes."))
  (:documentation "A host used to exercise transport delivery and ownership."))

(defmethod world-server-operation-ledger ((host protocol-test-host))
  "Return the test operation ledger."
  (protocol-test-host-ledger host))

(defmethod world-host-version ((host protocol-test-host))
  "Return the test application version."
  "protocol-test")

(defmethod world-host-principal ((host protocol-test-host))
  "Return the principal for the test connection."
  "protocol-test-principal")

(defmethod world-host-open-session ((host protocol-test-host))
  "Open a test session without host state."
  nil)

(defmethod world-host-close-session ((host protocol-test-host) session)
  "Close the test session."
  (declare (ignore session))
  nil)

(defmethod world-host-subscribe ((host protocol-test-host) route fields &key channel incarnation epoch cursor)
  "Publish the initial cut and register the cleanup notification."
  (declare (ignore fields channel incarnation epoch cursor))
  (setf (protocol-test-host-route host) route)
  (world-mux-route-commit
   route '(:status :fresh :epoch "test-epoch" :cursor 0 :snapshot (:state nil) :record-sequence 0)
   :cleanup-function (lambda (reason)
                       (declare (ignore reason))
                       (sb-thread:signal-semaphore (protocol-test-host-cleanup host)))))

(defmethod world-host-dispatch ((host protocol-test-host) method fields
                                &key connection request-id route handle session)
  "Return the test catalogue or acknowledge a private update without echoing fields."
  (declare (ignore connection request-id handle session))
  (ecase method
    (:catalogue
     '(:status :available))
    (:child-update
     (unless (and (null route) (eq (getf fields :action) ':submit))
       (world-mux-reject ':invalid-arguments "Invalid test update."))
     '(:status :pending))))

(-> protocol-test-call-with-server (function) t)
(defun protocol-test-call-with-server (function)
  "Call FUNCTION with the endpoint, host and a function that returns the accepted connection."
  (let* ((listener   (make-instance 'sb-bsd-sockets:inet-socket :type ':stream :protocol ':tcp))
         (host       (make-instance 'protocol-test-host))
         (server     (world-mux-server-create host :identity '(:server-id "protocol-test")))
         (accepted   (sb-thread:make-semaphore))
         (connection nil)
         (owner      nil))
    (unwind-protect
         (progn
           (sb-bsd-sockets:socket-bind listener #(127 0 0 1) 0)
           (sb-bsd-sockets:socket-listen listener 1)
           (setf owner
                 (make-thread
                  (lambda ()
                    (setf connection (world-mux-accept server (sb-bsd-sockets:socket-accept listener)))
                    (sb-thread:signal-semaphore accepted))
                  :name "Protocol test accept"))
           (multiple-value-bind (address port) (sb-bsd-sockets:socket-name listener)
             (declare (ignore address))
             (funcall function (list :host "127.0.0.1" :port port) host
                      (lambda ()
                        (sb-thread:wait-on-semaphore accepted)
                        connection))))
      (sb-bsd-sockets:socket-close listener)
      (when owner (sb-thread:join-thread owner))
      (when connection
        (world-mux-close connection)
        (world-mux-await-closed connection)))))

(-> protocol-test-child-update () null)
(defun protocol-test-child-update ()
  "Test private update dispatch without a subscription or credential disclosure."
  (protocol-test-call-with-server
   (lambda (endpoint host accepted)
     (declare (ignore host accepted))
     (let ((connection (world-mux-connect endpoint))
           (marker     "synthetic private field"))
       (unwind-protect
            (progn
              (dolist (fields (list '(:action :submit)
                                    (list :action ':submit :credential marker :operation-id "unknown")))
                (let ((condition
                        (handler-case (progn (world-mux-call connection ':child-update :fields fields) nil)
                          (world-mux-request-error (condition)
                            condition))))
                  (autolith-protocol/tests::test-assert
                   (and condition (eq ':invalid-arguments (world-mux-request-error-code condition))
                        (not (search marker (princ-to-string condition))))
                   "An invalid private request does not dispatch or echo its fields.")))
              (autolith-protocol/tests::test-assert
               (equal '(:status :pending)
                      (world-mux-call connection ':child-update
                                      :fields (list :action ':submit :credential marker
                                                    :channel-id "child" :parent-channel-id "parent"
                                                    :participant-id "resident" :effort "medium")))
               "The private update reaches the host without attaching to a channel."))
         (world-mux-close connection)))))
  nil)

(-> protocol-test-buffered-writer () null)
(defun protocol-test-buffered-writer ()
  "Test that queued output drains in order after the peer resumes reading and releases route ownership."
  (protocol-test-call-with-server
   (lambda (endpoint host accepted)
     (let* ((socket     (world-mux--connect-socket (getf endpoint :host) (getf endpoint :port)))
            (stream     (world-mux--socket-stream socket))
            (connection (funcall accepted))
            (payload    (make-string 65536 :initial-element #\x)))
       (unwind-protect
            (progn
              (world-frame-write stream '(:hello :id 1 :versions (2) :capabilities nil))
              (autolith-protocol/tests::test-assert
               (getf (rest (world-frame-read stream)) :result)
               "The raw peer negotiates the connection.")
              (write-sequence #(0 0 0 1 255) stream)
              (world-frame-write stream '(:catalogue :id 1))
              (world-frame-write stream '(:catalogue :id 9 :id 10))
              (world-frame-write stream '(:subscribe :id 2 :subscription-id "1" :topics (:state)))
              (autolith-protocol/tests::test-assert
               (getf (rest (world-frame-read stream)) :result)
               "The raw peer receives the subscription cut.")
              (autolith-protocol/tests::test-assert
               (eq (getf (rest (world-frame-read stream)) :topic) ':subscription-ready)
               "The raw peer receives the ready barrier.")
              (let ((route (protocol-test-host-route host)))
                (autolith-protocol/tests::test-assert
                 (not (world-mux-route-publish route ':state :cursor 1 :data #\x))
                 "An unencodable event is reported without retiring the route.")
                ;; The peer does not read until the whole batch has been published.
                (loop for cursor from 1 to 512
                      do (world-mux-route-publish route ':state :cursor cursor :data payload))
                (loop for cursor from 1 to 512
                      for packet = (world-frame-read stream)
                      do (autolith-protocol/tests::test-assert
                          (and (eq (first packet) ':event)
                               (eq (getf (rest packet) :topic) ':state)
                               (= cursor (getf (rest packet) :cursor))
                               (equal payload (getf (rest packet) :data)))
                          "The resumed reader receives the next complete buffered event."))
                (world-frame-write stream '(:unsubscribe :id 3 :subscription-id "1"))
                (let ((retirement (world-frame-read stream))
                      (reply      (world-frame-read stream)))
                  (autolith-protocol/tests::test-assert
                   (and (eq (getf (rest retirement) :topic) ':subscription-closed)
                        (eq (getf (getf (rest retirement) :data) :reason) ':unsubscribed)
                        (eq (first reply) ':reply) (= 3 (getf (rest reply) :id)))
                   "Explicit cancellation follows buffered events and receives its acknowledgement."))
                (sb-thread:wait-on-semaphore (protocol-test-host-cleanup host))
                (world-frame-write stream '(:catalogue :id 4))
                (autolith-protocol/tests::test-assert
                 (equal '(:status :available) (getf (rest (world-frame-read stream)) :result))
                 "The same physical writer serves requests after route cleanup.")))
         (world-mux-begin-close connection)
         (close stream :abort t)))))
  nil)

(-> protocol-test-buffered-delivery () null)
(defun protocol-test-buffered-delivery ()
  "Test that a blocked callback preserves ordered events while independent requests complete."
  (protocol-test-call-with-server
   (lambda (endpoint host accepted)
     (let ((connection  (world-mux-connect endpoint))
           (entered     (sb-thread:make-semaphore))
           (resume      (sb-thread:make-semaphore))
           (finished    (sb-thread:make-semaphore))
           (closed      (sb-thread:make-semaphore))
           (seen        nil)
           (failures    nil)
           (unsupported nil)
           (extension   '(:future-form :value "raw"))
           (payload     (make-string 40960 :initial-element #\x)))
       (unwind-protect
            (let* ((route    (world-mux-subscribe
                              connection :topics        '(:state)
                              :prepare-function         (lambda (cut) (declare (ignore cut)) (error 'simple-error))
                              :ready-function           (lambda (&rest arguments) (declare (ignore arguments)) (error 'simple-error))
                              :delivery-error-function
                              (lambda (route packet condition)
                                (declare (ignore route condition))
                                (push packet failures)
                                (error 'simple-error))
                              :unhandled-event-function (lambda (packet) (push packet unsupported))
                              :event-function
                              (lambda (packet)
                                (let ((cursor (getf (rest packet) :cursor)))
                                  (when (= cursor 1)
                                    (sb-thread:signal-semaphore entered)
                                    (sb-thread:wait-on-semaphore resume))
                                  (push cursor seen)
                                  (when (= cursor 3) (error 'sb-kernel::control-stack-exhausted))
                                  (when (= cursor 512) (sb-thread:signal-semaphore finished))))
                              :close-function           (lambda (reason)
                                                          (declare (ignore reason))
                                                          (sb-thread:signal-semaphore closed))))
                   (producer (protocol-test-host-route host)))
              (world-mux-route-publish producer ':state :cursor 1 :data payload)
              (let* ((server (funcall accepted))
                     (ticket (with-lock-held ((world-mux-connection-lock connection))
                               (let ((identifier (incf (world-mux-connection-request-counter connection))))
                                 (setf (gethash identifier (world-mux-connection-pending connection))
                                       (make-world-mux-ticket :identifier identifier :method ':catalogue))))))
                (with-lock-held ((world-mux-connection-lock server))
                  (world-mux--enqueue-output
                   server (list (world-mux--output-item
                                 (list :reply :id (world-mux-ticket-identifier ticket) :result nil :error nil)))))
                (autolith-protocol/tests::test-assert
                 (handler-case (world-mux--ticket-result connection ticket)
                   (world-mux-interrupted (condition)
                     (and (world-mux-interrupted-possibly-executed-p condition)
                          (typep (world-mux-interrupted-cause condition) 'world-frame-error))))
                 "A malformed reply interrupts only the identified request."))
              (sb-thread:wait-on-semaphore entered)
              (with-lock-held ((world-mux-connection-lock (world-mux-route-connection producer)))
                (world-mux--enqueue-output (world-mux-route-connection producer)
                                           (list (world-mux--output-item extension))))
              (loop for cursor from 2 to 512
                    do (world-mux-route-publish producer ':state :cursor cursor :data payload))
              (autolith-protocol/tests::test-assert
               (equal '(:status :available) (world-mux-call connection ':catalogue))
               "Independent requests complete while presentation is blocked.")
              (sb-thread:signal-semaphore resume)
              (sb-thread:wait-on-semaphore finished)
              (autolith-protocol/tests::test-assert
               (equal (reverse seen) (loop for cursor from 1 to 512 collect cursor))
               "Buffered events are presented once in publication order.")
              (autolith-protocol/tests::test-assert
               (and (= 3 (length failures)) (eq (first (third failures)) ':prepare)
                    (eq (getf (rest (second failures)) :topic) ':subscription-ready)
                    (= 3 (getf (rest (first failures)) :cursor)))
               "Preparation, ready and event errors reach the installed fallback without retry.")
              (autolith-protocol/tests::test-assert
               (equal unsupported (list extension))
               "The reader forwards unsupported forms through ordered route presentation.")
              (world-mux-unsubscribe route)
              (sb-thread:wait-on-semaphore closed)
              (sb-thread:wait-on-semaphore (protocol-test-host-cleanup host))
              (autolith-protocol/tests::test-assert
               (eq ':unsubscribed (world-mux-route-close-reason route))
               "The owner retires the route through explicit unsubscribe."))
         (sb-thread:signal-semaphore resume)
         (world-mux-close connection)))))
  nil)

(-> protocol-test-client-retirement () null)
(defun protocol-test-client-retirement ()
  "Test that only the matching unsubscribe outcome or shutdown ends wire retirement."
  (dolist (outcome '(:result :error :invalid-reply :disconnect))
    (let* ((connection      (make-world-mux-connection :physical-ready-p t))
           (release-first-p (not (eq outcome ':error)))
           (closed          nil)
           (route           (make-world-mux-route :connection connection :identifier "1"
                                                  :close-function (lambda (reason) (push reason closed))))
           (terminal        '(:event :subscription-id "1" :epoch "test-epoch" :cursor 0
                              :topic :subscription-closed :data (:reason :unsubscribed)))
           (ticket          (with-lock-held ((world-mux-connection-lock connection))
                              (setf (gethash "1" (world-mux-connection-routes connection)) route)
                              (world-mux--forget-client-route route ':unsubscribed))))
      (flet ((dispatch (packet)
               (with-lock-held ((world-mux-connection-lock connection))
                 (world-mux--client-packet connection packet 0))))
        (autolith-protocol/tests::test-assert
         (and ticket (eq (world-mux-route-close-reason route) ':unsubscribed))
         "Local retirement stops delivery and submits an unsubscribe.")
        (when release-first-p
          (world-mux--delivery-loop route))
        (let ((other-ticket (world-mux-begin-call connection ':catalogue)))
          (dispatch (list :reply :id (world-mux-ticket-identifier other-ticket) :result nil)))
        ;; Deliver the terminal frame while the outgoing unsubscribe and its reply are held.
        (dispatch terminal)
        (autolith-protocol/tests::test-assert
         (handler-case (dispatch (list* :event :subscription-id "2" (cdddr terminal)))
           (world-frame-error (condition)
             (eq (world-frame-error-reason condition) ':unknown-subscription)))
         "A terminal frame for another ID is rejected during retirement.")
        (let ((identifier (world-mux-ticket-identifier ticket)))
          (ecase outcome
            (:result
             (dispatch (list :reply :id identifier :result '(:status :unsubscribed))))
            (:error
             (dispatch (list :reply :id identifier :error '(:code :unavailable :message "Closed"))))
            (:invalid-reply
             (let ((packet (list :reply :id identifier :result nil :error nil)))
               (handler-case (dispatch packet)
                 (world-frame-error (condition)
                   (with-lock-held ((world-mux-connection-lock connection))
                     (world-mux--reject-client-reply connection packet condition))))))
            (:disconnect
             (world-mux-begin-close connection))))
        (autolith-protocol/tests::test-assert
         (handler-case (dispatch terminal)
           (world-frame-error (condition)
             (eq (world-frame-error-reason condition) ':unknown-subscription)))
         "The retired ID is no longer recognized after its reply or connection shutdown.")
        (unless release-first-p
          (world-mux--delivery-loop route))
        (autolith-protocol/tests::test-assert
         (equal closed '(:unsubscribed)) "Delivery exits and notifies the frontend once."))))
  nil)

(-> protocol-test-delivery-recovery () null)
(defun protocol-test-delivery-recovery ()
  "Test that preparation, ready and event errors preserve delivery bookkeeping and fallback packets."
  (let* ((connection (make-world-mux-connection :hello '(:connection-id "test")))
         (failures   nil)
         (unhandled  nil)
         (seen       nil)
         (route      (make-world-mux-route
                      :connection connection :identifier "1" :topics '(:state)
                      :prepare-function         (lambda (cut) (declare (ignore cut)) (error 'simple-error))
                      :ready-function           (lambda (&rest arguments) (declare (ignore arguments)) (error 'simple-error))
                      :event-function           (lambda (packet)
                                                  (if (= 1 (getf (rest packet) :cursor))
                                                      (error 'simple-error)
                                                      (push packet seen)))
                      :unhandled-event-function (lambda (packet) (push packet unhandled))
                      :delivery-error-function
                      (lambda (route packet condition)
                        (declare (ignore route condition))
                        (push packet failures)
                        (error 'simple-error))))
         (cut        '(:epoch "test" :cursor 0 :snapshot (:state nil)))
         (prepare    (list :prepare cut))
         (invalid-prefix
           '(:prepare (:epoch "test" :cursor 0
                       :snapshot (:streams ((:data (:start 1 :end 2 :source-reference (:length 2))))))))
         (ready      (world-mux--route-event route ':subscription-ready :cursor 0))
         (first      (world-mux--route-event route ':state :cursor 1 :data '(:unknown :payload)))
         (second     (world-mux--route-event route ':state :cursor 2 :data '(:state :idle)))
         (unknown    (world-mux--route-event route ':future-topic :cursor 3 :data "raw"))
         (extension  '(:future-form :value "raw")))
    (world-mux--deliver route prepare)
    (world-mux--deliver route invalid-prefix)
    (world-mux--deliver route ready)
    (world-mux--deliver route first)
    (world-mux--deliver route second)
    (world-mux--deliver route unknown)
    (world-mux--deliver route (list :unhandled extension))
    (autolith-protocol/tests::test-assert
     (and (world-mux-route-ready-p route) (= 3 (world-mux-route-cursor route))
          (equal "test" (world-mux-route-epoch route)))
     "Presentation failures preserve readiness and the applied cursor.")
    (autolith-protocol/tests::test-assert
     (equal (reverse failures) (list prepare invalid-prefix ready first))
     "Fallback receives each original packet even if fallback itself fails.")
    (autolith-protocol/tests::test-assert
     (and (equal seen (list second)) (null (world-mux-route-close-reason route)))
     "The next event is presented on the same live route.")
    (autolith-protocol/tests::test-assert
     (equal (reverse unhandled) (list unknown extension))
     "Unsupported topics and forms reach the ordered fallback."))
  nil)
