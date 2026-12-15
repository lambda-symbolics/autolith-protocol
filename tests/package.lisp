(defpackage #:autolith-protocol/tests
  (:documentation "Regression tests for autolith-protocol.")
  (:use #:cl)
  (:export #:run-tests))

(in-package #:autolith-protocol/tests)

(defvar *test-count* 0
  "The number of assertions executed by the current test run.")

(defun test-assert (condition description)
  "Record and require CONDITION for DESCRIPTION."
  (incf *test-count*)
  (unless condition
    (error "autolith-protocol test failed: ~A" description))
  t)
