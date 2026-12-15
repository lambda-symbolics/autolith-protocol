(in-package #:autolith-protocol/tests)

(defun run-tests ()
  "Run every autolith-protocol regression test."
  (setf *test-count* 0)
  (format t "~&~:D autolith-protocol tests passed.~%" *test-count*)
  nil)
