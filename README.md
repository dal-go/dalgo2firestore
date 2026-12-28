# [strongo/dalgo-firestore](https://github.com/dal-go/dalgo2firestore)

Bridge to Firebase Firestore API for [`github.com/dal-go/dalgo`](https://github.com/dal-go/dalgo) interface.

<!-- dev-approach:v1 -->
## Our approach to development

We build with our own tooling:

- **[SpecScore](https://specscore.org)** — specify requirements as `SpecScore.md` artifacts
- **[SpecStudio](https://specscore.studio)** — author & manage specs across their lifecycle
- **[inGitDB](https://ingitdb.com)** — store structured data in Git where applicable
- **[DALgo](https://dalgo.io)** — data access layer for Go
- **[cover100.dev](https://cover100.dev)** — drive toward 100% test coverage
- **[DataTug](https://datatug.io)** — query & explore data
<!-- /dev-approach -->

## Transaction queries

Query readers created by a read-only or read-write transaction use that exact
Firestore transaction, including its snapshot and read-after-write protection.
Use the callback's context and consume and close readers before the transaction
callback returns. Closing a reader stops its Firestore document iterator.
Ordinary database queries retain their nontransactional behavior.

## Point reads with Firestore snapshot times

Pass the Firestore-backed `dal.DB`, `dal.ReadTransaction`, or
`dal.ReadwriteTransaction` and your DALgo record to:

```go
times, err := dalgo2firestore.GetWithSnapshotTimes(ctx, db, record)
```

With a nil error, `times.UpdateTime` and `times.ReadTime` are UTC timestamps from
the snapshot that populated the record. The helper uses one point `Get`. It
returns zero times on error, including missing documents, canceled reads, and
decode failures. `GetMulti`, queries, and `Exists` do not expose snapshot times.

`UpdateTime` identifies when Firestore last changed this document version.
`ReadTime` identifies when Firestore read the snapshot. Neither represents a
transaction-wide commit timestamp. For a transaction, use the callback's context
and discard results from failed or retried attempts. If the record changes or is
reused later, read it again to validate the exact stored version before relying on
its timestamps. Decode into a fresh target when checking whether a field is
absent, since normal Firestore decoding retains values for absent fields.

## [End-to-end tests](end2end)

All `dalgo` drivers have to pass [dalgo's end-to-end tests](https://github.com/dal-go/dalgo/end2end).

Setup of [end-to-end tests for Firestore driver](end2end/README.md) has few specifics.
