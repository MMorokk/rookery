# 0005 — Configuration authorization and content digests

Status: Accepted (Task 1)

## Decisions
1. **Two files, one schema version.** Portable `WorkspaceManifest`
   (projects + team presets, `swarms/*.toml` merged by team name) and trusted
   `MachineConfig` (bindings, runtimes, local models, route catalog, maximum
   project policy, loopback daemon bind). Both carry `schema_version = 1`,
   checked before typed parsing so a newer file gets a version error.
2. **Unknown fields are errors** (`deny_unknown_fields`). This is how a role
   is prevented from naming an account, endpoint or runtime: those fields do
   not exist on `RoleSpec`.
3. **Validation collects every issue** as `ConfigIssue { path, message }`
   with a dotted TOML path and a remedy, instead of failing on the first.
4. **Authorization never loosens.** `authorize(manifest, machine, project,
   team)` errors if the manifest requests any profile, route, billing mode,
   numeric limit, boolean permission, data policy (`hybrid` > `local-only`)
   or plan-approval mode (`risk-based` > `manual`) beyond the machine policy.
   Requests are not silently clamped, except plan-review rounds/seconds which
   are bounded by the project limits by definition. The repository path comes
   only from the machine config. Data policy, billing mode and local-model
   project allowlists are checked for every role, candidate and reviewer
   route.
5. **`verified = true` in config is an assertion, not proof.**
   `MachineConfig::route_entry` takes the verification status from stored
   probe evidence; the flag only blocks marking placeholder model IDs.
6. **Digests** are `sha256:<hex>` over canonical JSON (keys sorted by UTF-8
   bytes, compact, serde_json scalars), implemented explicitly so the result
   does not depend on serde_json's `preserve_order` feature. Plan revision
   digests cover `{schema, plan_id, revision, basis, content}` where `basis`
   includes goal, constraints, base commit, effective policy version, review
   mode and scope revision; author and timestamp are excluded. A golden test
   pins the value (cross-checked with Python's `json.dumps(sort_keys=True)`).
   The effective policy digest (`EffectivePolicy::version`) is the "policy
   version" referenced by plans and routing decisions. Approvals bind to a
   digest (`Approval::authorizes`).
7. **Absent ≡ default in digests** (fix round 1, review M2). Canonical JSON
   omits object members that are `null`, `[]` or objects made only of such
   members, so adding an `Option`/collection field to a digested type leaves
   existing digests unchanged. `PlanRevision` and `SecurityScope` record
   `digest_schema` (default 1); `verify_digest` refuses unknown schemas. New
   non-collection, non-`Option` fields in digested types need
   `skip_serializing_if` for their default; map values must never be
   null/empty.
