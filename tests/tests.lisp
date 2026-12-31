(in-package #:autolith-protocol/tests)

(defun protocol-test-channel-deletion-validation ()
  "Test channel deletion request and result schemas at the protocol boundary."
  (flet ((valid-request-p (packet)
           (handler-case
               (progn (autolith-protocol::world-mux--request-fields packet) t)
             (autolith-protocol:world-mux-request-error () nil))))
    (test-assert
     (valid-request-p
      '(:resolve-channel-deletion :id 1 :channel-id "source"
        :subscription-id "subscription" :target "target"))
     "Resolve accepts a bound subscription and a nonempty target.")
    (test-assert
     (valid-request-p
      '(:resolve-channel-deletion :id 2 :channel-id "source"
        :subscription-id "subscription" :target "source"))
     "Resolve accepts the current channel as its target.")
    (test-assert
     (not (valid-request-p
           '(:resolve-channel-deletion :id 3 :channel-id "source"
             :subscription-id "subscription" :target "")))
     "Resolve rejects an empty target.")
    (test-assert
     (valid-request-p
      '(:delete-channel :id 4 :channel-id "source" :operation-id "scope:1"
        :subscription-id "subscription" :source "source" :target "target"
        :channels ("target" "child")))
     "Delete accepts the bound source and ordered distinct channels.")
    (test-assert
     (valid-request-p
      '(:delete-channel :id 5 :channel-id "source" :operation-id "scope:2"
        :subscription-id "subscription" :source "source" :target "source"
        :channels ("source" "child")))
     "Delete accepts the current channel as its target.")
    (dolist (fields '("wrong-source" ("child" "target") ("target" "target")))
      (let ((request (if (stringp fields)
                         (list :delete-channel :id 6 :channel-id "source"
                               :operation-id "scope:1" :subscription-id "subscription"
                               :source fields :target "target"
                               :channels '("target" "child"))
                         (list :delete-channel :id 7 :channel-id "source"
                               :operation-id "scope:1" :subscription-id "subscription"
                               :source "source" :target "target" :channels fields))))
        (test-assert (not (valid-request-p request))
                     "Delete rejects a mismatched source or channel order.")))
    (test-assert
     (autolith-protocol::world-mux--resolve-channel-deletion-result-p
      '(:source "source" :target "target" :channels ("target" "child") :title "Target"))
     "Resolve results preserve the exact ordered channel IDs.")
    (test-assert
     (autolith-protocol::world-mux--resolve-channel-deletion-result-p
      '(:source "source" :target "source" :channels ("source" "child")))
     "Resolve results accept the current channel target.")
    (test-assert
     (autolith-protocol::world-mux--delete-channel-result-p
      '(:status :deleted :source "source" :target "target" :operation-id "scope:1"))
     "Delete results preserve operation ledger correlation.")
    (test-assert
     (autolith-protocol::world-mux--delete-channel-result-p
      '(:status :deleted :source "source" :target "source" :operation-id "scope:2"))
     "Delete results accept the current channel target.")))

(defun protocol-test-status-model-context ()
  "Test that status accepts optional model selection without a mutation identity."
  (dolist (packet '((:status :id 1)
                    (:status :id 2 :model "example")
                    (:status :id 3 :model "example" :provider "custom")))
    (test-assert
     (handler-case
         (progn (autolith-protocol::world-mux--request-fields packet) t)
       (autolith-protocol:world-mux-request-error () nil))
     "Status accepts a read-only query with an optional model and provider.")))

(defun protocol-test-image-content-schema ()
  "Test the image-content query declaration and request boundary."
  (test-assert
   (equal (autolith-protocol::world-mux--method-row ':image-content)
          '(:image-content (:image-id) (:offset :limit) nil
            (:lane :query :input-required-p nil)))
   "Image content declares its exact query schema and no required input subscription.")
  (test-assert
   (eq (autolith-protocol::world-mux--method-policy ':image-content ':lane)
       ':query)
   "Image content uses the query lane.")
  (test-assert
   (not (autolith-protocol::world-mux--method-policy ':image-content ':input-required-p))
   "Image content does not require an input subscription.")
  (test-assert
   (handler-case
       (progn
         (autolith-protocol::world-mux--request-fields
          '(:image-content :id 1 :channel-id "channel" :image-id "artifact" :offset 0 :limit 64))
         t)
     (autolith-protocol:world-mux-request-error () nil))
   "Image content accepts its required ID and optional paging fields.")
  (test-assert
   (handler-case
       (progn
         (autolith-protocol::world-mux--request-fields
          '(:image-content :id 2 :channel-id "channel" :offset 0))
         nil)
     (autolith-protocol:world-mux-request-error () t))
   "Image content rejects a request without image-id."))

(dolist (result (list :malformed
                      '(:source "source" :target "target" :channels)))
  (test-assert (not (autolith-protocol::world-mux--resolve-channel-deletion-result-p result))
               "Resolve rejects an atom or odd result record without signaling a type error."))
(dolist (result (list :malformed
                      '(:status :deleted :source "source" :target "target" :operation-id)))
  (test-assert (not (autolith-protocol::world-mux--delete-channel-result-p result))
               "Delete rejects an atom or odd result record without signaling a type error."))

(defun run-tests ()
  "Run every autolith-protocol regression test."
  (setf *test-count* 0)
  (protocol-test-channel-deletion-validation)
  (protocol-test-image-content-schema)
  (dolist (kind '(nil (:kind :file)))
    (let ((packet (append '(:upload :id 1 :channel-id "channel" :operation-id "scope:1" :content "YQ==")
                          kind)))
      (test-assert (equal (nth-value 1 (autolith-protocol::world-mux--request-fields packet))
                          (nthcdr 3 packet))
                   "Clients can submit uploads with or without a file kind.")))
  (let ((packet '(:submit :id 1 :channel-id "channel" :operation-id "scope:1" :text "edited"
                          :source :queue :before-submission-id "newer")))
    (test-assert (equal (nth-value 1 (autolith-protocol::world-mux--request-fields packet))
                        (nthcdr 3 packet))
                 "Clients can queue input ahead of another submission."))
  (protocol-test-status-model-context)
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
  (let* ((payload (sb-ext:string-to-octets "(:id 7 :result 1d400)" :external-format ':utf-8))
         (frame   (make-array (+ 4 (length payload)) :element-type '(unsigned-byte 8) :initial-element 0)))
    (setf (aref frame 3) (length payload))
    (replace frame payload :start1 4)
    (test-assert (handler-case (progn (autolith-protocol:world-frame-decode frame) nil)
                   (autolith-protocol:world-frame-error (condition)
                     (and (eq ':number (autolith-protocol:world-frame-error-reason condition))
                          (typep (autolith-protocol:world-frame-error-cause condition)
                                 '(or arithmetic-error reader-error)))))
                 "Preserve the condition from reading an out-of-range float."))
  (autolith-protocol::protocol-test-close-before-reply)
  (autolith-protocol::protocol-test-child-update)
  (autolith-protocol::protocol-test-channel-deletion-physical)
  (autolith-protocol::protocol-test-old-peer-no-destructive-fallback)
  (autolith-protocol::protocol-test-buffered-writer)
  (autolith-protocol::protocol-test-buffered-delivery)
  (autolith-protocol::protocol-test-client-retirement)
  (autolith-protocol::protocol-test-delivery-recovery)
  (format t "~&~:D autolith-protocol tests passed.~%" *test-count*)
  nil)
