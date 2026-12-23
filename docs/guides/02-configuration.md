# Configuration

Rookery splits configuration into two files on purpose:

| File | Where | Who may edit it | Holds |
|---|---|---|---|
| **Machine config**, `machine.toml` | `~/.config/rookery/`, outside every repository | Only you | Runtimes, account bindings, model routes, local models, account pools, and the **maximum** policy for each project |
| **Workspace manifest**, `config/workspace.toml`, plus `swarms/*.toml` | In the project repository, checked into Git | Anyone with repo access | The limits a project *requests* and the team presets |

The daemon authorizes each manifest against the machine config. A manifest can only **tighten** what the machine config allows, never loosen it. That way an agent, or a pull request, that edits files in the repository can never grant itself more accounts, spend or permissions.

`rookery init` writes commented starter versions of both. The annotated examples are [`config/machine.example.toml`](../../config/machine.example.toml) and [`config/workspace.example.toml`](../../config/workspace.example.toml).

## Runtimes

A runtime is where an agent's process runs. Each one is a logical label that the daemon launches into:

```toml
[runtimes.isolated-claude]
kind = "oci"
engine = "podman"
image = "localhost/rookery-worker-claude:latest"
```

Rookery does not build these images or log in to providers inside them; you provision them yourself.

## Profiles (account bindings)

A profile ties a provider account and CLI harness to a runtime. The machine config calls these `bindings`:

```toml
[bindings.claude-lab]
provider = "claude"            # claude | codex | google | local
harness = "claude-code"        # claude-code | codex | antigravity | qwen-code | opencode
runtime = "isolated-claude"
account_ref = "personal-claude"   # an opaque label, never a credential
default_route = "claude-premium"
```

You can also manage profiles from the CLI:

```sh
rookery profiles add --provider claude --name claude-lab --harness claude-code --runtime isolated-claude --account-ref personal-claude
rookery profiles list
rookery profiles verify claude-lab
```

`profiles rename` and `profiles remove` refuse while a run uses the profile. `remove` never deletes the provider's own login. `profiles reauthenticate` prints the provider's own instructions for logging in again.

**Logging in** happens with the provider's own CLI, inside the runtime. Rookery never asks for, stores, or passes credentials.

**Verifying an account.** `profiles verify` only probes the CLI's version and login state. That cannot prove which account or billing plan answers. When you have personally watched a successful task through the intended account, model, runtime and billing mode, record that:

```sh
rookery profiles verify claude-lab --attest-calibration
rookery catalog verify claude-premium --attest-calibration
```

Route calibration lives in memory, so attest again after a daemon restart.

## Model routes

A route is one model on one profile, with its cost tier and billing mode. Routing decisions pick from these:

```toml
[model_routes.claude-premium]
profile = "claude-lab"
model_id = "<verified Claude model ID>"
tier = "premium"                # economy | standard | premium
billing_mode = "subscription"   # subscription | api | local
relative_cost = 3
verified = false
```

```sh
rookery catalog list
rookery catalog show claude-premium
rookery catalog discover --profile claude-lab    # models the logged-in identity exposes
```

## Local models

For work that must never leave your machine, attach a local inference server to a `local` profile:

```toml
[local_models.qwen-small]
backend = "ollama"              # ollama | llama-cpp | vllm
model = "qwen3.5:9b"
endpoint = "http://127.0.0.1:11434"
local_inference_only = true
max_concurrent = 1
max_context_tokens = 8192
allowed_projects = ["demo", "private-demo"]
fallback = "pause"
```

```sh
rookery models add --profile qwen-lab --backend ollama --model qwen3.5:9b
rookery models list
rookery models doctor --profile qwen-lab
```

## Projects

Each project has a maximum policy in the machine config. The manifest may request the same values or stricter ones:

```toml
[projects.demo]
repository = "/home/USER/src/demo"      # machine config only
allowed_profiles = ["claude-lab", "codex-lab", "google-lab", "qwen-lab"]
allowed_routes = ["claude-premium", "codex-premium", "gemini-standard", "qwen-economy"]
max_agents = 5
max_minutes = 30
max_code_review_rounds = 2
plan_approval = "risk-based"            # or "manual"
allowed_billing_modes = ["subscription", "local"]
max_estimated_api_usd_micros = 0        # 0 = no metered API spend
data_policy = "hybrid"                  # or "local-only"
allow_push = false
allow_deploy = false
```

A few settings deserve care:

- **`data_policy = "local-only"`** means the project's code and messages never go to a cloud provider, and it never falls back to the cloud. Allow only local profiles and routes for such a project.
- **`allowed_billing_modes`** controls whether metered API routes can be used at all. With `"api"` allowed, `max_estimated_api_usd_micros` caps the spend. Turns that report no cost are charged an estimate.
- **`allow_push` and `allow_deploy`** stay `false` unless you really want agents to push or deploy.

## Team presets

A team says which roles a run has and how each one picks a model. Presets live in `swarms/*.toml`. The starter set:

| Preset | What it is |
|---|---|
| `feature` | Fixed profiles: a Claude lead, a Codex implementer and a Gemini test author. Deterministic, with no review. |
| `adaptive` | Recommended. Each task goes to the cheapest qualified route, with bounded escalation and automatic plan review for complex goals. |
| `hybrid` | Three cloud workers plus a local Qwen reviewer. |
| `local-only` | Local lead and reviewer. Inference never leaves the machine. |
| `cybersecurity` | Opt-in authorized defensive security work. Needs an approved scope (see below). |

A fixed role names a profile:

```toml
[teams.feature.roles.lead]
profile = "claude-lab"
role = "coordinator"
```

An adaptive role lets the router choose from candidates by task complexity:

```toml
[teams.adaptive.roles.worker]
role = "developer"
routing = "auto"
candidate_routes = ["qwen-economy", "gemini-standard", "codex-premium"]
```

To see where a goal would be routed, without calling any model:

```sh
rookery routing simulate --project demo --team adaptive --goal "Refactor the auth module"
```

## Cybersecurity mode

Security testing is off unless the project allows it (`allow_cybersecurity = true`) **and** each run names an approved, unexpired scope:

```sh
rookery security scope create --project demo --file security-scope.toml
rookery security scope show SCOPE_ID
rookery security scope approve SCOPE_ID --revision N
rookery run --project demo --team cybersecurity --mode cybersecurity --scope SCOPE_ID --goal "…"
rookery security scope revoke SCOPE_ID
```

The preset itself grants no access to any target.

## Moving a workspace to another machine

```sh
rookery export --output workspace.tar.gz          # allowlisted, secret-free files only
rookery import workspace.tar.gz --dry-run         # shows files and the profiles it needs
rookery import workspace.tar.gz --target-dir ../demo --rebind claude-lab=claude-work
```

The import refuses to silently overwrite an existing workspace. Machine config and credentials are never part of an export.
