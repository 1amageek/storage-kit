# Statement work
A relation read may carry a work allowance shared by every statement of a
page. Output cardinality is independent of physical work. The execution
owner records work while scanning, aggregating and sorting. Interruption
returns an error and no partial page. Backend-specific units and timeout
precision must be reported explicitly. Unsupported enforcement must fail
before issuing the query.

SQLite uses virtual machine progress at 64 instruction intervals during
prepare and step, plus a cancellation/deadline check at every returned row
and completion. Its registered callback context is retained by the executing
stack frame under the connection's serialized owner. The pointer borrows that
context until handler removal on all exits, before releasing the owner.
No application callback runs inside the connection lock. No hook or failed
statement may outlive the call. A subsequent independent read must succeed.
Tests cover COUNT, top-k distance order, cancellation inside a step, failure
and reuse on the same handle.

A SQLite distribution without ENABLE_MATH_FUNCTIONS must still evaluate the
same spherical formula inside the statement. Install the required deterministic
functions on each such handle before use. SQLite owns each function context
and its fixed-arity arguments for the synchronous callback only. No application
state or pointer is retained. A failed installation fails connection startup.
