(in-package #:autolith-protocol)

;;;; -- World Protocol --

(deftype option (type)
  "Allow TYPE or NIL."
  `(or null ,type))

(-> non-empty-string-p (t) boolean)
(defun non-empty-string-p (value)
  "Return true if VALUE is a string with at least one character."
  (and (stringp value) (plusp (length value))))

(define-condition world-protocol-error (error)
  ((message :initarg       :message
            :reader        world-protocol-error-message
            :documentation "The public description of the failure."))
  (:report (lambda (condition stream)
             (write-string (world-protocol-error-message condition) stream)))
  (:documentation "A failure in a native protocol operation."))

(define-condition world-terminal-error (world-protocol-error)
  ((operation  :initarg :operation :initform nil :reader world-terminal-error-operation
               :documentation "The operation that failed.")
   (session-id :initarg :session-id :initform nil :reader world-terminal-error-session-id
               :documentation "The associated channel, if known.")
   (cause      :initarg :cause :initform nil :reader world-terminal-error-cause
               :documentation "The underlying transport failure, if available."))
  (:documentation "A failure opening or communicating with the world endpoint."))

(define-condition world-mux-request-error (world-protocol-error)
  ((code    :initarg       :code
            :reader        world-mux-request-error-code
            :documentation "The stable protocol error code.")
   (details :initarg       :details
            :initform      nil
            :reader        world-mux-request-error-details
            :documentation "Public recovery data, if supplied."))
  (:documentation "An acknowledged refusal of a world request."))

(define-condition world-mux-interrupted (world-protocol-error)
  ((identifier          :initarg       :identifier
                        :reader        world-mux-interrupted-identifier
                        :documentation "The interrupted request identifier.")
   (method              :initarg       :method
                        :reader        world-mux-interrupted-method
                        :documentation "The request method.")
   (operation-id        :initarg       :operation-id
                        :reader        world-mux-interrupted-operation-id
                        :documentation "The mutation identity to look up, if any.")
   (possibly-executed-p :initarg       :possibly-executed-p
                        :initform      t
                        :reader        world-mux-interrupted-possibly-executed-p
                        :documentation "False only when the request could not have executed.")
   (cause               :initarg       :cause
                        :initform      nil
                        :reader        world-mux-interrupted-cause
                        :documentation "The underlying failure, if available."))
  (:documentation "A world request interrupted without a reply."))

(-> world-mux-reject (symbol string &optional t) nil)
(defun world-mux-reject (code message &optional details)
  "Refuse a request with a stable code and public recovery data."
  (error 'world-mux-request-error :code code :message message :details details))

(-> world-mux--error-outcome (world-mux-request-error) list)
(defun world-mux--error-outcome (condition)
  "Return the public wire outcome for CONDITION."
  (list :error (list :code    (world-mux-request-error-code condition)
                     :message (world-protocol-error-message condition)
                     :details (world-mux-request-error-details condition))))


;;;; -- Methods and Validation --

(defparameter *application-client-methods*
  '((:state () () nil (:lane :query :input-required-p nil))
    (:settings () () nil (:lane :query :input-required-p nil))
    (:models () () nil (:lane :query :input-required-p nil))
    (:interaction-detail (:interaction-id :revision) (:offset :limit :field-index :entry-only-p) nil
                         (:lane :query :input-required-p nil))
    (:facts () (:scope :query :offset :limit) nil (:lane :query :input-required-p nil))
    (:fact-get (:fact-id) () nil (:lane :query :input-required-p nil))
    (:fact-save () (:fact-id :revision :scope :title :tags :content) t)
    (:fact-forget (:fact-id :revision) () t)
    (:set-setting (:name :value) (:revision) t)
    (:operations () (:topic) nil (:lane :query :input-required-p nil))
    (:complete (:kind :query) (:limit) nil (:lane :query :input-required-p nil))
    (:invoke () (:operation :arguments :input :subscription-id) t)
    (:jobs () (:cursor :limit) nil (:lane :query :input-required-p nil))
    (:job (:job-id) () nil (:lane :query :input-required-p nil))
    (:job-transcript (:job-id) (:output :offset :before :limit) nil (:lane :query :input-required-p nil))
    (:job-cancel (:job-id) () t (:lane :control :server-control-p t :ledger-control-p t))
    (:resource (:uri) (:start-line :line-count :byte-offset :byte-count :revision) nil (:lane :query :input-required-p nil))
    (:image-content (:image-id) (:offset :limit) nil (:lane :query :input-required-p nil))
    (:upload (:content) (:name :mime :resource-id :offset :more-p) t (:sensitive-p t)))
  "Application method declarations in the same format as *WORLD-MUX-WORLD-METHODS*.")

(defparameter *application-interaction-kinds* '(:approval :restart)
  "The supported semantic interaction kinds for client negotiation.")

(defparameter *application-interaction-topics*
  '(:interaction-opened :interaction-updated :interaction-settled)
  "Topics required to follow a live interaction from admission through settlement.")

(defparameter *world-mux-world-methods*
  '((:hello (:versions :capabilities) (:operation-scope :client-pid))
    (:subscribe (:subscription-id :topics) (:channel-id :epoch :cursor :incarnation :evaluates-p :watches-p :approves-p :sources-p))
    (:unsubscribe (:subscription-id) () nil (:lane :control :server-control-p t :client-control-p t))
    (:operation-status (:operation-id) () nil (:lane :control))
    (:open () (:directory :channel :permission-mode :launch :new-p
               :mcp-servers :inbox-p :latest-p :switch-p) t (:sensitive-p t))
    (:status () () nil (:lane :query))
    (:close (:channel-id) () t)
    (:pause (:channel-id) () t)
    (:resume (:channel-id) () t)
    (:park (:channel-id) () t)
    (:detach (:channel-id) () t)
    (:catalogue () (:revision :topology-revision :offset :limit :status-only-p :details-p :runtime-p) nil (:lane :query))
    (:resolve () (:participant-id :designator :channel-id) nil (:lane :query))
    (:quiesce () (:channels) t)
    (:child-update (:action :credential) (:channel-id :parent-channel-id :participant-id
                                          :model :effort :permissions :work-id) nil (:sensitive-p t))
    (:changed (:domains) (:channel-id))
    (:history (:channel-id) (:before :after :through-record-sequence :limit :sources-p) nil (:lane :query))
    (:source-read (:channel-id :source-id :record-cursor) (:before :after :limit) nil
     (:lane :query :sensitive-p t))
    (:wake-channel (:channel-id) ())
    (:person-unread () ())
    (:stop () () t (:lane :control :server-control-p t :ledger-control-p t)))
  "World and session method declarations.
Rows contain the method, required fields, optional fields, mutation flag and an
optional policy plist. Policies are independent of mutation and table membership.")

(defparameter *world-mux-channel-methods*
  '((:submit (:text) (:uploads :steer-p :source :subscription-id :cancel-on-disconnect-p) t)
    (:cancel () (:submission-id :target-operation-id :subscription-id) t
             (:lane :control :server-control-p t :ledger-control-p t))
    (:interrupt-turn (:turn-token :subscription-id) () t (:lane :control :server-control-p t :ledger-control-p t))
    (:cancel-input (:submission-id) (:subscription-id :return-draft-p) t (:lane :control :sensitive-p t))
    (:input-history (:subscription-id) (:start :before :limit))
    (:auth-providers (:subscription-id) () nil (:lane :query))
    (:auth-set-key (:subscription-id :provider :key) () t (:sensitive-p t))
    (:auth-start (:subscription-id :provider :method) () t (:sensitive-p t))
    (:auth-status (:subscription-id :auth-id) () nil (:lane :query :sensitive-p t))
    (:auth-cancel (:subscription-id :auth-id) () t (:lane :control :sensitive-p t))
    (:evaluate (:source) (:subscription-id) t (:sensitive-p t))
    (:evaluated (:evaluation :succeeded-p :text) (:sections :subscription-id) nil (:lane :control :server-control-p t))
    (:onboarding-state () (:subscription-id))
    (:onboarding-record (:lessons :status) (:subscription-id) t)
    (:user-operation (:source) (:status :text :subscription-id) t)
    (:answer-interaction (:interaction-id :revision :action) (:value :subscription-id) t
                         (:lane :control :server-control-p t :ledger-control-p t :sensitive-p t))
    (:resolve-channel-deletion (:subscription-id) (:target) nil
                               (:lane :query :input-required-p nil))
    (:delete-channel (:subscription-id :source :target :channels) () t))
  "Channel method declarations in the same format as *WORLD-MUX-WORLD-METHODS*.")

(defparameter *world-mux-capabilities*
  '(:approvals :debugger :evaluation :transcript-sources)
  "Optional capabilities negotiated in hello.")

(-> world-mux--method-row (keyword) list)
(defun world-mux--method-row (method)
  "Return the declarative wire row for METHOD, or NIL."
  (or (assoc method *world-mux-world-methods*)
      (assoc method *world-mux-channel-methods*)
      (assoc method *application-client-methods*)))

(-> world-mux--method-policy (keyword keyword &optional t) t)
(defun world-mux--method-policy (method policy &optional default)
  "Return POLICY from METHOD, or DEFAULT if the policy is absent."
  (getf (fifth (world-mux--method-row method)) policy default))

(-> world-mux--record-p (t list list) boolean)
(defun world-mux--record-p (fields required optional)
  "Recognize a record with every REQUIRED key and no keys outside OPTIONAL and REQUIRED."
  (and (plist-schema-p fields :keyword-keys-p t)
       (loop for key in required always (get-properties fields (list key)))
       (loop for (key) on fields by #'cddr
             always (or (member key required) (member key optional)))))

(-> world-mux--response-record-p (t list) boolean)
(defun world-mux--response-record-p (fields required)
  "Recognize extensible records with unique wire names and every REQUIRED key."
  (and (proper-list-p fields)
       (evenp (length fields))
       (let ((seen (make-hash-table :test #'equal)))
         (loop for (key) on fields by #'cddr
               always (and (world-frame-name-p key)
                           (not (gethash (symbol-name key) seen))
                           (setf (gethash (symbol-name key) seen) t))))
       (loop for key in required always (not (null (get-properties fields (list key)))))))

(-> world-mux--extension-p (list) boolean)
(defun world-mux--extension-p (packet)
  "Recognize unsupported packets with well-formed record fields."
  (and (world-frame-name-p (first packet))
       (not (member (first packet) '(:reply :event)))
       (world-mux--response-record-p (rest packet) nil)))

(-> world-mux--request-id (list) (option (integer 1 #xffffffffffffffff)))
(defun world-mux--request-id (packet)
  "Extract a uniquely attributable positive request ID even from a malformed request."
  (when (and (eq (second packet) ':id)
             (typep (third packet) '(integer 1 #xffffffffffffffff))
             (loop for (key) on (nthcdr 3 packet) by #'cddr never (eq key ':id)))
    (third packet)))

(-> world-mux--distinct-non-empty-strings-p (t) boolean)
(defun world-mux--distinct-non-empty-strings-p (values)
  "Return true when VALUES is a nonempty proper list of distinct strings."
  (and (consp values)
       (proper-list-p values)
       (every #'non-empty-string-p values)
       (= (length values) (length (remove-duplicates values :test #'equal)))))

(-> world-mux--delete-channel-fields-p (list) boolean)
(defun world-mux--delete-channel-fields-p (fields)
  "Return true when FIELDS identifies the bound channel and its ordered subtree."
  (let ((source     (getf fields :source))
        (target     (getf fields :target))
        (channels   (getf fields :channels))
        (channel-id (getf fields :channel-id)))
    (and (non-empty-string-p source)
         (non-empty-string-p target)
         (equal source channel-id)
         (world-mux--distinct-non-empty-strings-p channels)
         (equal target (first channels)))))

(-> world-mux--resolve-channel-deletion-result-p (t) boolean)
(defun world-mux--resolve-channel-deletion-result-p (result)
  "Return true when RESULT is a channel deletion resolution record."
  (and (world-mux--record-p result '(:source :target :channels) '(:title))
       (let ((source   (getf result :source))
             (target   (getf result :target))
             (channels (getf result :channels)))
         (and (non-empty-string-p source)
              (non-empty-string-p target)
              (world-mux--distinct-non-empty-strings-p channels)
              (equal target (first channels))
              (or (not (get-properties result '(:title)))
                  (non-empty-string-p (getf result :title)))))))

(-> world-mux--delete-channel-result-p (t) boolean)
(defun world-mux--delete-channel-result-p (result)
  "Return true when RESULT acknowledges a completed channel deletion."
  (and (world-mux--record-p result '(:status :source :target :operation-id) '(:destination))
       (let ((source (getf result :source))
             (target (getf result :target)))
         (and (eq (getf result :status) ':deleted)
              (non-empty-string-p source)
              (non-empty-string-p target)
              (non-empty-string-p (getf result :operation-id))
              (or (not (get-properties result '(:destination)))
                  (non-empty-string-p (getf result :destination)))))))

(-> world-mux--deletion-close-data-p (t) boolean)
(defun world-mux--deletion-close-data-p (data)
  "Return true when DATA contains exactly one nonempty deletion operation ID."
  (and (world-mux--record-p data '(:operation-id) nil)
       (non-empty-string-p (getf data :operation-id))))

(-> world-mux--method-result-p (keyword t) boolean)
(defun world-mux--method-result-p (method result)
  "Validate the method-specific result payload for METHOD."
    (case method
      (:resolve-channel-deletion
       (world-mux--resolve-channel-deletion-result-p result))
      (:delete-channel
       (world-mux--delete-channel-result-p result))
      (otherwise
       t)))

(-> world-mux--request-fields (list) (values keyword list))
(defun world-mux--request-fields (packet)
  "Validate the request envelope and return the method and argument record."
  (let* ((method (first packet))
         (row    (and (keywordp method) (world-mux--method-row method)))
         (fields (nthcdr 3 packet)))
    (unless row
      (unless (and (world-frame-name-p method)
                   (world-mux--response-record-p fields nil))
        (world-mux-reject ':invalid-arguments "Invalid world request fields."))
      (world-mux-reject ':unsupported "Unsupported world method."))
    (destructuring-bind (name required optional &optional mutation-p policies) row
      (declare (ignore name policies))
      (let ((required (append (when mutation-p (list ':operation-id))
                              (unless (assoc method *world-mux-world-methods*) (list ':channel-id))
                              required))
            (optional (if (or (assoc method *application-client-methods*)
                              (assoc method *world-mux-channel-methods*))
                          (adjoin ':subscription-id optional)
                          optional)))
        (unless (and (world-mux--record-p fields required optional)
                     (or (not (get-properties fields '(:channel-id)))
                         (non-empty-string-p (getf fields :channel-id)))
                     (or (not (get-properties fields '(:subscription-id)))
                         (non-empty-string-p (getf fields :subscription-id)))
                     (or (not (eq method ':interrupt-turn))
                         (let ((token (getf fields :turn-token)))
                           (and (stringp token) (<= 1 (length token) 64))))
                     (or (not mutation-p) (stringp (getf fields :operation-id)))
                     (or (not (eq method ':resolve-channel-deletion))
                         (or (not (get-properties fields '(:target)))
                             (non-empty-string-p (getf fields :target))))
                     (or (not (eq method ':delete-channel))
                         (world-mux--delete-channel-fields-p fields)))
          (world-mux-reject ':invalid-arguments "Invalid world request fields."))))
    (values method fields)))

(-> world-mux--reply-p (list) boolean)
(defun world-mux--reply-p (packet)
  "Recognize extensible replies with exactly one outcome."
  (let ((fields (rest packet)))
    (and (eq (first packet) ':reply)
         (world-mux--response-record-p fields '(:id))
         (typep (getf fields :id) '(integer 1 #xffffffffffffffff))
         (let ((result-p (not (null (get-properties fields '(:result)))))
               (error-p  (not (null (get-properties fields '(:error))))))
           (and (not (eq result-p error-p))
                (or result-p
                    (let ((failure (getf fields :error)))
                      (and (world-mux--response-record-p failure '(:code :message))
                           (world-frame-name-p (getf failure :code))
                           (stringp (getf failure :message))))))))))

(-> world-mux--event-p (list) boolean)
(defun world-mux--event-p (packet)
  "Recognize extensible events routed by subscription identity."
  (let ((fields (rest packet)))
    (and (eq (first packet) ':event)
         (world-mux--response-record-p fields '(:subscription-id :epoch :cursor :topic :data))
         (stringp (getf fields :subscription-id))
         (stringp (getf fields :epoch))
         (typep (getf fields :cursor) '(integer 0 #xffffffffffffffff))
         (world-frame-name-p (getf fields :topic))
         (or (not (get-properties fields '(:channel-id))) (stringp (getf fields :channel-id)))
         (or (not (get-properties fields '(:operation-id))) (stringp (getf fields :operation-id))))))
