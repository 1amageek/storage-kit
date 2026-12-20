# storage-kit

> Physical relations and transaction execution for relational stores follow [Version 2](../SPEC.md). The earlier keyspace representation applies to ordered stores.

A relational scope is registered by creation in the owning transaction.
Store its complete partition and namespace once under binary equality.
Reference the local integer identity from each record and index. An unknown
scope cannot borrow another tenant's row or register itself on a read.
Compound keys and child constraints always include that identity.

## Purpose and Scope

`storage-kit` is the backend-neutral storage foundation of the Database
workspace. It owns transactional key-value access, the Tuple V1 encoding,
Directory and Partition placement, partition leases, and the adapters that
realize those contracts on FoundationDB, SQLite, PostgreSQL, and Cloudflare
Durable Objects.

| Field | Value |
|---|---|
| Design level | package (also the storage-kit repository root) |
| Parent | [workspace DESIGN.md](../DESIGN.md) |
| Product architecture authority | [SPEC.md](../SPEC.md) §7–§9, §12.3, §24.1, §24.2 |
| Children | [StorageKit module](Sources/StorageKit/DESIGN.md); [FDBStorage module](Sources/FDBStorage/DESIGN.md); [SQLiteStorage module](Sources/SQLiteStorage/DESIGN.md); [PostgreSQLStorage module](Sources/PostgreSQLStorage/DESIGN.md); [CloudflareDurableObjectStorage module](Sources/CloudflareDurableObjectStorage/DESIGN.md) |
| Operation and test rules | [AGENTS.md](AGENTS.md) |

This document owns package-level responsibilities, the module graph, the
package-wide invariants, and the index of module designs. Module and component
contracts are owned by their own `DESIGN.md` and are not duplicated here.

## Responsibilities and Boundaries

| Owned by storage-kit | Not owned by storage-kit |
|---|---|
| Transaction admission, commit-at-most-once, authoritative cancel, shutdown | Query meaning, schema, authorization, result publication (database-framework) |
| Bounded point reads, bounded range reads, cursors, mutation byte metering | Declaration syntax and validation (database-kit) |
| Tuple V1 encoding and `Subspace` derivation | Wire encodings (DatabaseWire in database-kit) |
| Directory and Partition placement, catalog existence authority, root bootstrap | Reserved Directory names `system`, `database-framework`, `data` (Framework concern) |
| `PartitionLease`, `BoundReadAccess`, `BoundWriteAccess` issuance | Which Partition a request may use (Framework authority) |
| One backend adapter per module with typed failure conversion | Process lifecycle, listeners, hosting (database-server, Cloudflare host) |

Authority boundary: StorageKit decides whether a Directory or Partition exists
and whether an address is well formed. It never decides whether a caller is
allowed to use it.

## Related Designs

| Design | Relationship | Contract Used | Summary | Cautions |
|---|---|---|---|---|
| [workspace DESIGN.md](../DESIGN.md) | parent | system context, global invariants | Indexes this package as the foundational storage dependency. | Package boundary changes must be reflected in the workspace index and `Ecosystem.json`. |
| [SPEC.md](../SPEC.md) | product architecture authority | §7 capability list, §8 values, operations, and root bootstrap, §9 leases, §24 verification | Defines what this package must guarantee. | Any deviation is recorded in the owning module design, not silently absorbed. |
| [StorageKit module](Sources/StorageKit/DESIGN.md) | child | `StorageEngine`, `Transaction`, `TransactionReadAccess`, `TransactionAccess`, `DirectoryAccess`, lease types, Tuple, Subspace | Platform-neutral contracts and the InMemory reference engine. | Adapters depend on these contracts only; they never reach into InMemory internals. |
| [database-types](../database-types/DESIGN.md) | depends on | `ByteString`, `UUID`, bounded byte owners | Foundation-free primitives used by keys, values, and Tuple elements. | `ByteString` ownership rules apply to every byte path; no `Data` or `[UInt8]` re-materialization on repeated paths. |
| `fdb-swift-bindings` | depends on (FDBStorage only) | `Database`, `Transaction`, `DirectoryLayer`, `DirectoryType` | Safe FoundationDB C client ownership. | A StorageKit Partition on FDB is a native `partition` node, so partitions nest and the adapter defines no custom layer type of its own (owned by the FDBStorage module design). |
| `postgres-nio` | depends on (PostgreSQLStorage only) | connection and query execution | PostgreSQL wire client. | Isolation level selection is a StorageKit configuration contract, not a driver default. |
| database-framework | used by | every public contract of the StorageKit module | Composes containers, kernels, and features on top of Directories and leases. | Framework never holds a raw Partition address as authority; it holds leases. |

## Architecture

```text
                       +-----------------------------+
                       |          StorageKit          |
                       |  Storage/  Tuple/  Directory/ |
                       |  InMemory/ (reference engine) |
                       +-------+----------+-----------+
                               ^          ^
              +----------------+          +-----------------+
              |                |          |                 |
      +-------+------+ +-------+------+ +--+-----------+ +---+--------------------------+
      |  FDBStorage  | | SQLiteStorage| |PostgreSQLStor| |CloudflareDurableObjectStorage|
      | DirectoryLayer| | KV catalog   | | KV catalog   | | KV catalog                   |
      +-------+------+ +--------------+ +------+-------+ +---+--------------------------+
              |                                 |             |
     fdb-swift-bindings                    postgres-nio   CloudflareDurableObjectStorageWire
```

Support modules: `StorageKitSystemClock` (system clock adapter),
`StorageKitFoundation` (Foundation bridging), `StorageKitConformance` (shared
semantic fixture library consumed by every adapter test target),
`CloudflareDurableObjectStorageTesting`, `…HTTP`, `…HostTransport`.

Dependency direction is strictly adapter → StorageKit → database-types. No
adapter depends on another adapter, and StorageKit depends on no adapter.

## Contracts and Invariants

Package-wide invariants (each is owned in detail by the module design):

| ID | Invariant | Owner |
|---|---|---|
| P-1 | One `StorageTransactionDomain` per engine instance; a transaction, Directory, Partition, or lease is valid only inside its domain. | StorageKit module |
| P-2 | `commit` succeeds at most once per transaction; authoritative `cancel` completes backend cleanup; operation failure and cleanup failure are both preserved. | StorageKit module, each adapter |
| P-3 | Operations preserve typed failures and never substitute empty success, under the owning failure contract. | [Storage component](Sources/StorageKit/Storage/DESIGN.md#failure-preservation), each adapter |
| P-4 | Every adapter exposes exactly one `DirectoryAccess` realization that is the sole existence authority for Directories and Partitions in that backend. | Directory component, each adapter |
| P-5 | Tuple V1 byte layout is frozen by `Tests/StorageKitTests/TupleV1GoldenVectorTests.swift`. | Tuple component |
| P-6 | Shutdown rejects new transactions and new lease issuance and completes admitted backend cleanup. | StorageKit module, each adapter |
| P-7 | Every production adapter passes the same `StorageKitConformance` fixture that the InMemory reference engine passes. | AGENTS.md test procedure |
| P-8 (S12; verification pending) | Checkpointable deferred-write transactions preserve one ordered data/Directory view and rollback boundary in every adapter; the opt-in API and adapter implementation await owned behavioral verification. | [Storage component](Sources/StorageKit/Storage/DESIGN.md#transaction-checkpoints-sql-compatibility-s12) |

## Failure, Concurrency, and Constraints

- Failure conversion and propagation follow the
  [Storage component contract](Sources/StorageKit/Storage/DESIGN.md#failure-preservation);
  adapter-native mappings remain owned by their adapter module.
- Engines are `Sendable` classes; shared mutable state lives behind `Mutex` or
  an actor. Bound access and leases are noncopyable.
- Bounds (key size, value size, mutation bytes, point-read maximum, Directory
  component and depth limits, list page size) are correctness contracts and are
  owned by the module or component that enforces them.

## Verification and Change Impact

| Change | Re-verify |
|---|---|
| Portable transaction checkpoints (S12) | [Storage component contract](Sources/StorageKit/Storage/DESIGN.md#transaction-checkpoints-sql-compatibility-s12), all concrete transactions and Directory pathways, shared conformance, Framework logical-state rollback |
| Any public StorageKit contract | this design, the module design, all adapter modules, database-framework binding |
| Adapter-internal change | that adapter's module design and its test target plus the shared conformance fixture |
| Tuple encoding | golden vectors; any byte-layout change is a layout change |
| Directory catalog layout | Directory component design, `incompatibleStorageLayout` state machine, every KV-catalog adapter |

Test procedure, expected counts, and service lifecycle are owned by
[AGENTS.md](AGENTS.md). Tests run through `xcodebuild test` with an external
timeout and a unique `.xcresult`.

The PostgreSQL CI job selects the same compiler identity required by
`scripts/postgresql-test-harness`. A mismatching identity fails before scheme
resolution or backend tests; a workflow success must include the exact full
PostgreSQL count, focused checkpoint cases and the explicit missing-environment
failure probe. The separate Embedded job keeps its own matched compiler/SDK
pair. Release publication checks the package-owned lane as well as the
Framework consumer evidence; consumer success does not hide an unexecuted
package lane.

Native PostgreSQL verification builds test bundles for the executing macOS host.
Xcode's package scheme also links the unselected SQLite test bundle; a CI SQLite
library built for the host OS must not be linked into a test executable claiming
a lower deployment target. The harness supplies the host deployment target only
to its test build. The package's macOS 15 product declaration and consumer builds
remain unchanged. This lane proves host execution, not runtime compatibility on
every older supported OS. Compiler/linker warnings remain failures.

## Immutable relation publication

StoragePublication is a native preparation adapter. It compiles checked
relation and key overlays to bounded transactions for the existing SQLite
owner. Only authenticated frame execution can mutate a generation.
The read wire remains read-only. Test real SQLite, interrupted cursors,
retained blocks, deleted tails, continuation and changed-range boundaries.

## Current relations

A schema owns permanent strict tables and indexes within one SQLite owner.
Use bound values and a single write transaction. Admission and revision
checks precede visible changes. A failed batch rolls back dependent changes
and head together. Immutable publication overlays are migration inputs only.

### Ordered key leaves

A read of at most 30 identifiers seeks the first upper fence strictly
above the cursor and its successor. Each leaf except the last has 30 to
60 values. On insertion split a full leaf, on removal combine the affected
leaf with the next one and repartition locally. No other fence changes.
A write transaction owns the scratch rows, which must be empty on return.
Initial bulk indexing may visit every key exactly once. Read the ordered
key pairs only, with bounded inputs and binary comparison.

Bulk leaves are filled to their 60-key capacity. The same upper fences
can address a database-defined covering index. Keep member order and
packed keys aligned after splitting, removing and moving rows. Count
physical reads at a split as part of each write.

A fixed-capacity batch of ordered fences is a physical scan unit. Each
live fence has a stable integer slot, independent of order. Reuse freed
slots before allocating a new one. Remove empty batches. Never walk an
ancestor chain or renumber subsequent items. Check the scan cost on
the actual metered backend, including the cost of maintaining batches.

The SQL cursor predicate and caller limit apply before encoding the returned
key pairs. The physical two-leaf seek is private. Test a continuation inside
a full leaf and across a split, including the number of keys in the wire value.
Expose packed window facts only as a SQL source for relational operations.

### Spatial access
SQLite owns the ordered geographic fences. A point belongs to the first inclusive
upper fence in coordinate and identity order. The last fence covers the world.
A full block splits into two adjacent blocks preserving the original upper bound.
An overlap seek includes the block containing the upper endpoint. A missing
owner fails the enclosing transaction. No mutable process-side index is used.
Within each one-degree latitude strip order by longitude and stable ID.
Store conservative coordinate and period bounds during the bulk load. An
edit clears the touched summaries so later queries inspect those blocks.
When a trailing window slot is freed the integer key allocator already
reuses it. Keep the free list for internal holes only.
Keep point arrays in fence order on every insert so a split can slice two
ordered halves without a temporary SQL sort. Test out-of-order arrivals and
the split at the 601st point under the same write and read ceilings.
