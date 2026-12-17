# 0014 - SQLite store

Accepted for Task 2.

SqliteStore::open takes a state directory. Keep the resulting store alive for
the daemon lifetime. An exclusive OS lock on daemon.lock spans migrations
and normal operations. Never unlink the lock file during recovery.

Use one WAL connection behind an async mutex. A write transaction covers
both the admission or state check and its mutations. This also serializes
reads during a backup. Revisit read pooling if contention becomes material.

Records use a typed JSON payload, a kind, a stable key and an indexed owner.
Migrations must preserve serialized names used by expression indexes.
Events have an independent increasing cursor. Enqueue, delivery and task
state changes write their events in the same transaction. The caller supplies
redacted data. Recognizable remaining secrets cause the write to fail.

Use SqliteStore::reserve_all for a dispatch that needs several resources.
The transaction checks each request against all held reservations, including
earlier requests in the same bundle. The scheduler accounts for settled
usage when computing remaining limits.

Backups include private run data. Keep them local. An existing database is
backed up before applying newer embedded migrations. Resolve any existing
backup at the destination before retrying. Never include a backup in export.
