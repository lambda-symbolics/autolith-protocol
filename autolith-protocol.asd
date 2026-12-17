(asdf:defsystem #:autolith-protocol
  :description "The native client-server protocol of Autolith"
  :author      "Lukáš Hozda"
  :license     "COLL-Attribution"
  :version     "0.1.0"
  :depends-on  (#:alexandria #:argo #:bordeaux-threads #:ironclad/digest/sha256
                #:ls-compat #:ls-compat/posix #:sb-bsd-sockets #:serapeum
                #:sexp-store #:structlisp)
  :serial      t
  :components  ((:module     "source"
                 :serial     t
                 :components ((:file "package")
                              (:file "protocol")
                              (:file "framing")
                              (:file "operations")
                              (:file "mux")
                              (:file "mux-server")
                              (:file "mux-client")
                              (:file "subscription"))))
  :in-order-to ((asdf:test-op (asdf:test-op #:autolith-protocol/tests))))

(asdf:defsystem #:autolith-protocol/tests
  :description "Tests for autolith-protocol"
  :depends-on  (#:autolith-protocol)
  :serial      t
  :components  ((:module     "tests"
                 :serial     t
                 :components ((:file "package")
                              (:file "mux-tests")
                              (:file "tests"))))
  :perform     (asdf:test-op (operation component)
                 (declare (ignore operation component))
                 (uiop:symbol-call '#:autolith-protocol/tests '#:run-tests)))
