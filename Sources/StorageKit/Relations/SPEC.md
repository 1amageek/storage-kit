# Statement work
A relation read may carry a work allowance shared by every statement of a
page. Output cardinality is independent of physical work. The execution
owner records work while scanning, aggregating and sorting. Interruption
returns an error and no partial page. Backend-specific units and timeout
precision must be reported explicitly. Unsupported enforcement must fail
before issuing the query.

SQLite uses virtual machine progress during prepare and step. Precharge one
64-instruction unit for small allowances, or a block of 16 units for reads
with at least 256 remaining units. Never start the next block without a
reservation. Check cancellation and deadline at each block, every returned row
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

### Identity and value semantics

A scalar authority has a non-null text identity at column zero. A distinct
table namespace includes the ordered physical shape and uses only fixed
column codes. Bind the store, resolved item prefix and logical schema as a
scope. Every replacement or removal identifies exactly one (scope, id).
Use a constraint-checked insert for creates. An update must preserve identity.
All SQL values, including identity and scope, are bound parameters.
A continuation compares the last binary-collated text identity in SQL.

PostgreSQL work units bound logical inputs, not engine instructions. A
transaction snapshot admits the statement only after probing each referenced
scope up to the remaining allowance plus one row. Charge additional sort work
per owner row per doubling of the input. Reject a moving snapshot. Apply the
remaining absolute deadline as a transaction-local statement timeout, never
extending an existing shorter timeout. Restore on success, abort on failure.
The input bounds do not measure physical page reads or PostgreSQL VM steps.

A single primary-key range without residual predicates visits a bounded
logical window. Charge only the offset and limit plus statement admission.
It requires neither a scope probe nor sorting. Charge the ordering allowance
only for a computed distance order. Test the first window and continuation
under an allowance smaller than the number of stored rows.

### Publication addressing

A visible ordinal addresses an immutable payload through a prior slot
range or a changed leaf. An unchanged payload moving across a leaf boundary
must not force the suffix to be written. A leaf with new payload is built
once. Old addresses are unique and checked. A shortened last leaf may be
materialized when the surviving prefix otherwise has identical positions.
The reader, audit and writer must agree on rank, identifier and both sets
of children. The audit compares logical values to an independent import.

A qualified receipt carries compact address runs (logical row interval,
physical owner, offset, and source sequence). Composition resolves through
the receipt before constructing statements. Gaps split runs. Normalized
queries and cover rebuilds seek the physical owner. Replaying the actual
previous mount must agree with the independent import, even on rollback.

A displaced ID page seeks only overlapping physical cover blocks. Extract
identifiers in logical order with bounded offsets inside those blocks.
For the 50,000-member, 30-ID fixture, test the entire ordered key set
in workerd, including windows straddling a block and a revision boundary.
Count the lookup, ownership tests, scope lookup and extraction together.

A publication binds immutable rows in shared tables by the full revision.
Only the explicit ancestry of the mounted revision is visible. New sibling
writes after rollback are outside that ancestry. Use a fixed number of SQL
terms regardless of generation. Translate the requested display block into
physical spans before expanding records. Verify at least 20 consecutive
front insertions with real staging and a single-block point probe after moves.

Index revision edits by stable key and descending publication depth.
Choose only owners in the active ancestry, including deletion markers.
Select physical bounds before resolving competing versions for a range.
Overlapping cold windows use at most 16 physical reads in the three
50,000-item insertion cases, the two subsequent additions and the final
ordered probe after twenty front insertions into 520 members. This is a
fixture regression limit. Longer histories remain subject to SQL and
artifact admission limits.

Stage edits using the stable physical key so the transaction's immediate
verification is an indexed seek. The logical view belongs to offline audits.
For every step of the twenty-insertion rehearsal check the same single-ID
admission as the first insertion, including confirmation reads.

### Sealed relation reads

A remote read of selected ranks must use the normalized tables written by
the relation writer. An optional cover is not part of that schema. The
adapter must not retry a failed statement against a different authority.
The native archive cursor accepts only named table projections on an
isolated read-only copy, checks every step and retains no open cursor after
the synchronous visit. It never opens a writable storage engine.
