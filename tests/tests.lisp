(in-package #:autolith-protocol/tests)

(defun run-tests ()
  "Run every autolith-protocol regression test."
  (setf *test-count* 0)
  (test-assert (handler-case (autolith-protocol:world-frame-decode (make-array 0 :element-type '(unsigned-byte 8)))
                 (autolith-protocol:world-frame-error (condition)
                   (eq ':truncated (autolith-protocol:world-frame-error-reason condition))))
               "Identify a malformed payload without classifying it as a transport failure.")
  (let* ((ledger (autolith-protocol:world-operation-ledger-create "session"))
         (scope  (autolith-protocol:world-operation-ledger-scope ledger))
         (id     (format nil "~A:1" scope)))
    (flet ((submit (text)
             (autolith-protocol:world-operation-ledger-admit ledger id :scope      scope
                                                                       :method     ':submit
                                                                       :channel-id "channel"
                                                                       :fields     (list :text text))))
      (test-assert (eq (submit "hello") ':new) "Admit a fresh operation.")
      (test-assert (eq (submit "hello") ':pending) "Recognize an in-flight retry.")
      (test-assert (eq (submit "other") ':conflict) "Reject an identity with different fields.")))
  (test-assert (handler-case (autolith-protocol:world-mux-reject ':unavailable "offline")
                 (autolith-protocol:world-mux-request-error (condition)
                   (eq ':unavailable (autolith-protocol:world-mux-request-error-code condition))))
               "Preserve the host rejection code.")
  (let ((request '(:id 7 :method :state :fields (:channel-id "β"))))
    (test-assert (equal request (autolith-protocol:world-frame-decode
                                 (autolith-protocol:world-frame-encode request)))
                 "The codec preserves a request with Unicode fields."))
  (autolith-protocol::protocol-test-buffered-writer)
  (autolith-protocol::protocol-test-buffered-delivery)
  (autolith-protocol::protocol-test-delivery-recovery)
  (format t "~&~:D autolith-protocol tests passed.~%" *test-count*)
  nil)
