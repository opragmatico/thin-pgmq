# Changelog

Every release is a tag `vX.Y.Z`. Until v1, a minor release may break the API; its entry says what changed and how to follow.

## v0.1.1 — 2026-12-06

Documentation only: the README and the package doc describe the API as a thin wrapper, as craigpastro/pgmq-go is.

## v0.1.0 — 2026-12-06

First release, as `github.com/opragmatico/thin-pgmq` (package `pgmq`).

- Queues: `CreateQueue`, `CreateUnloggedQueue`, `DropQueue`, `ListQueues`, `PurgeQueue`.
- Messages: `Send`, `SendWithDelay`, `SendBatch`, `SendBatchWithDelay`, `Read`, `ReadBatch`, `ReadWithPoll`, `Pop`.
- Acknowledgement by id: `Delete`, `DeleteBatch`, `Archive`, `ArchiveBatch`, `SetVisibilityTimeout`.
- Acknowledgement of the message read (id and `enqueued_at`): `DeleteRef`, `ArchiveRef`, `SetVisibilityTimeoutRef`.
- Metrics: `Metrics`, `MetricsAll`.
- Errors: `ErrNoMessage`, `ErrQueueNotFound`, `ErrInvalidArgument`, wrapped in `*Error`.
- Tested against pgmq 1.13.1 on Postgres 16, 17 and 18, over both the extended and the simple protocol.
