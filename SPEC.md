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
