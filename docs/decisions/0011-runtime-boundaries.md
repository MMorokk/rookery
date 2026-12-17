# 0011 — Runtime ownership and recovery

Status: Accepted (Task 5)

## Context

A worker must be confined to its assigned checkout and account. A launcher
may exit while a descendant or a guest is still running. A durable PID alone
cannot establish ownership after a daemon restart.

## Decision

Use a per-workspace lock for launch, restart, checkpoint, integration and
cleanup. Compare the prior process ID before each bounded restart. Use a
separate integration lock so two merges cannot race in one checkout.
Use Linux process groups and record the boot ID and process start ticks.
After a restart, report a mismatch for an orphaned group without attempting
to adopt or signal it. Check the named OCI or VM instance separately.

Restrict attended native execution to the same trust domain. Require
independent clones and a daemon-bound private broker listener for isolated
workers. Default OCI networking to disabled. A trusted operator may assign
a specific private network with independently verified egress restrictions.
See [runtime contract](../contracts/runtime.md).

## Consequences

The daemon must retain the broker listener and authorize each client. It
must reconcile persisted launches before issuing replacements. Linux procfs
is currently required. A process deliberately leaving the native process
group requires a stronger isolation mechanism. VM lifecycle and egress
enforcement depend on the trusted machine launcher.
