### Row capability at the storage boundary
An erased storage engine reports whether its transactions support mutable
typed rows through a protocol requirement. SQL row engines opt in by
conformance. Other engines default to false. Lifecycle wrappers forward
the selected capability without reflection or transaction creation.
Verify native SQLite and memory engines through existential dispatch and
link and run the embedded consumer with the same contract.

### Versioned graph neighborhoods and covered selection
StorageKit owns transactionally maintained spatial blocks and conservative
containment tests. Unknown summaries require exact filtering. Rebuild spatial
metadata atomically, checking cardinality and membership before commit.
The framework binds named graph scope before the first index scan. Directed
paths retain the identifier of each supporting record, including parallel edges.
Bound work before expanding the next level. A failed read has no partial result.
A selection plan must bind one filter to its ordered slice, distinct total and
day counts. Use covering intervals on spatial and ordered indexes, including
multiple disjoint intervals. Never join each spatial hit to its period records
when spans are covered. Scalar and aggregate results remain in one read snapshot.
Test rollback, missing metadata, crossing longitude, omitted coordinates,
revision isolation, cycles and independently computed daily counts.

Native SQLite scalar text round-trips every UTF-8 byte, including embedded
zero bytes. Bind explicit lengths within the SQLite statement lifetime and
validate returned UTF-8 before stepping again. PostgreSQL and covered JSON
retain their separate input restrictions. Scope identifiers remain NUL-free.

SQLite scalar access paths are identified by physical table and ordered
column positions. Distinct declarations sharing a row shape cannot suppress
one another. Reinstalling a path is idempotent.

The trusted SQLite migration may explicitly request planner statistics
for a populated layout. Only that schema operation can issue ANALYZE.
A normal insert, new partition or public read never refreshes statistics.

## Interval frequency coverage

Maintain an optional bounded histogram of (group, first, last, multiplicity)
in the same spatial record as its bounds. The leading eight summary fields
retain their meaning. A populated histogram covers every member exactly once
and only represents single intervals. A split, delete, insert, rollback or
bulk import must maintain this property. Absent, oversized or incomplete
coverage requires exact evaluation. Never maintain a second spatial tree.

Cloudflare activation must compile the complete edit trigger graph within
workerd's statement budget. Share one ordinal scan for bounds and frequencies. Keep
the ordered literal enumeration of the read path unchanged.

The edit path certifies uniform blocks in one scan. Mixed edits use a
bounded grouping of at most 32 points, otherwise invalidate the optional
frequency value. Build-time grouping can inspect the full leaf. Seek the
ordered insertion offset by binary search. Split only at 601 entries.

### Read-only relation ownership

Opening a read-only relation pins a single SQLite snapshot for the owner's
lifetime. Concurrent commits must not change the values observed by a migration
cursor. Missing inputs fail without creating a file. Finalization closes that
snapshot. The hosted adapter owns statement framing, row transport and reuse
under the current version. Accept only compiler-issued SELECTs with bounded
arguments, a single active lease and owned replies. Reject embedded delimiters,
oversized responses and missing leases. Never cache across revision changes
or failed observations. No new storage authority or connection per page.

## Prepared operations

A prepared access to hosted relations has a fixed binding count. Only
validated identifiers and typed operations may produce statements. Data
parameters stay outside the command. Execution uses the transaction and
meter of the current owner. Inspection of engine metadata is read-only.

Relation work uses the same cancellation boundary as transaction iteration on
all targets. Cancellation before admission consumes no work. The standard
and Embedded conformance reactors must both compile and execute under the
matching Swift 6.4.1 SDKs.

The local measurement host imports a trusted snapshot through a read-only
handle in bounded batches. It executes the same compiled mutation and
value checks as the serving host. A preview aborts even after successful
verification. Malformed data and partial writes abort the transaction.

### Bounded hosted reads and contributions

A key page selects lengths before projecting values in key order. Explicit keys
preserve order, repeated keys and misses. Limits are 128 range entries, 16
explicit keys, 1 MiB per value and 2 MiB total. An excess must be detectable
without returning the excess bytes. A membership projection accepts up to 64
ordered text identifiers. A flag contribution derives the difference of two
predicates over the prior and merged masks in SQLite. The caller holds one
transaction through the contribution and state update. All identifiers and
predicates are checked during compilation.

Bounded removal selects ordered complete keys and deletes the page atomically.
Only a unit marker may cross for each removed row. A standardized rate query
groups eligible observations by member and cohort before applying shared
weights, reports invalid observations, and orders by primary rate, secondary
rate, decayed volume and member identity. The query binds policy parameters;
it never embeds domain-specific names or accepts caller-provided SQL.
Session bounds use scalar membership and counts. A dependent removal
selects the same ordered parent slice in a single scoped transaction.

A finite cohort check must not probe an auxiliary membership index for each
observation. Keep the member and policy range seek, validate every cohort,
preserve sparse cohorts, invalid evidence rejection and deterministic ranking.

### SQL rows in checkpointed transactions

SQLite and serializable PostgreSQL transactions must expose primary and derived
relation writes immediately to subsequent database operations in the same
transaction. A checkpoint couples the native SQL savepoint and logical journal
position under one operation barrier. Rollback keeps the selected marker and
discards all later writes and markers. Release removes the selected marker and
descendants without undoing their writes. Cancellation rolls back the outer
transaction, including DDL. A failed backend transition must prevent commit.
Retain bounded accounting for mutations, marker depth, entries and work.
No relation replay at commit, cross-transaction visibility or full row overlay.
Verify both adapters with the same nested mutation, visibility and reopen cases.
