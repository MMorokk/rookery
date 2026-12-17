# Worker runtime contract

Create a single `rookery_runtime::Manager` with a private state directory
outside project repositories and the trusted runtime registry. Keep the
daemon PATH restricted to trusted tools. The manager uses the pinned Git
CLI, Linux procfs and process groups. Other platforms fail preflight.
Adapters receive only a `BoundLauncher`. Use absolute executable paths in
the selected runtime. A relative cwd resolves against the checkout and
must stay inside it after symlink resolution.

## Provisioning and credentials

Authorize the request before calling `provision`. Writers require a new
branch and a full base commit. Read-only workspaces are detached and
require a controlled runtime. Linked worktrees and native processes share
host permissions and are for attended, same-trust work only. Isolated
workers get an independent clone of the exact revision.

Each slot gets separate checkout, configuration and temporary paths. The
daemon provisions only the assigned account in the returned config
directory. The launcher never copies the operator home. Native environment
inheritance requires an explicit allowlist. Managed home, harness and
temporary paths override adapter additions. Stdout and stderr are raw
protocol pipes. Use `diagnostics` for bounded, redacted diagnostic output
and redact parsed events before relaying them. No transcript is retained.

For isolated workers, call `Manager::bind_broker` after provisioning, keep
the returned listener alive, and serve authenticated requests for this
worker only. Missing listeners fail launch. The daemon owns capability
issuance, expiry, authorization, revocation and listener shutdown. The
worker-facing path is provided in `ROOKERY_BROKER_SOCKET`.

| Host path | OCI or VM guest | Access |
| --- | --- | --- |
| workspace.root | /workspace | Read-only for reviewers |
| workspace.config_dir | /worker | Assigned account settings and scoped credential file |
| workspace.temp_dir | /tmp | Private scratch |
| Adjacent broker.sock | /run/rookery.sock | Dedicated broker endpoint |

MCP server executables and argument paths must already be valid in the
guest. For example, a file provisioned as `workspace.config_dir/mcp.cap`
is named `/worker/mcp.cap` in the guest MCP configuration. The command
never carries its contents. The runtime does not rewrite embedded JSON.
Keep credential files private to the assigned account and revoke and
remove them when the worker is released. Never mount an engine socket.

## Provider connectivity

OCI starts with `--network=none` and `--pull=never`. Only services inside
the guest and the private broker channel are then reachable. A host
loopback Ollama endpoint is unreachable from an isolated network namespace.
The broker does not proxy provider traffic.

Only trusted daemon startup code may call
`Manager::with_oci_network(label, "rookery-local")` before sharing the
manager. It selects a pre-existing, operator-managed network with a
`rookery-` prefix. Network creation, firewall rules and route validation
are external requirements. Verify public egress denial for local-only
workers and use a reachable, approved guest endpoint. Cloud workers need
a separately authorized network. No routing fallback is performed.
Daemon network selection, credential provisioning, authenticated broker
service and live network verification remain integration work.

## VM launcher

Configure an absolute trusted executable. It must support these argument
arrays and keep the guest tied to the named instance.

```text
run --name ID --workspace PATH --broker SOCKET --config PATH --temp PATH
    --workdir GUEST_PATH [--read-only] [--env KEY | --env KEY=VALUE]...
    -- PROGRAM ARG...
status ID
signal ID TERM|KILL
```

Forward only listed variables. Values for bare keys come from the launcher
environment. Literal assignments are fixed guest directory paths.
Implement the mounts above or equivalent private forwarding, including
the Unix socket bridge. Enforce the approved network and filesystem
policy inside the VM. Preserve stdin, stdout, stderr and the exit code
without banners. Status exits 0 for alive, 3 for gone, otherwise fails.
Signal must target the complete guest instance.

## Recovery, integration and retention

Persist the returned process identity and launch key. Reconcile before
resuming. A mismatch needs operator reconciliation. Never signal a
persisted PID directly. The manager tracks live launches in memory.
`wait` reports root exit only. Require `terminate_tree` to confirm
`tree_gone` before releasing a slot. Native process groups cannot contain
deliberate process-group escapes. Use controlled isolation for untrusted
workers. The daemon owns durable retry budgets and launch deduplication
across restarts. `restart` checks the previous handle, snapshots the idle
checkout, and serializes replacements in the current manager.

Only integrate a reviewed, clean tip into a trusted clean checkout of
the original repository. The returned SHA is the integration commit.
Recheck and review it before deployment. Failed merges stay available for
operator resolution. Cleanup refuses unintegrated commits. In preservation
mode only ordinary unstaged tracked edits and deletions can be removed
after saving a private patch. Keep the checkout when staging, untracked
files, ignored files, binary data or secret patterns make that unsafe.
Clean independent clones are retired intact beside their prior path to
retain any extra refs. Configuration, scratch, retired clones and
checkpoint retention require explicit daemon lifecycle management.

## Verification limits

Tests use real temporary repositories, Linux children, a fake VM launcher
and inspection of Docker and Podman arguments. Live OCI, VM, provider,
account separation, cross-runtime broker and network gates are unverified.
