# 0007 — Redaction

Status: Accepted (Task 1)

- `rookery_core::redact::redact(&str) -> Cow<str>` masks: PEM private keys,
  URL user-info, `Bearer/Basic/Token <value>`, `key=value`/`"key": "value"`
  pairs whose key contains api_key/secret/token/password/authorization/
  credential/cookie, and provider key shapes (`sk-…`, GitHub `gh?_`/
  `github_pat_`, AWS `AKIA…`, Slack `xox?-`, Google `AIza…`/`ya29.`, JWTs).
- Exact runtime secrets (operator token, worker credentials) are registered
  with `register_secret` (≥ 8 chars) and unregistered on revocation.
- Tracing layers cannot rewrite events seen by other layers, so log
  redaction is applied at the output: `RedactingMakeWriter` buffers each
  formatted record and writes it redacted. Every daemon/CLI subscriber must
  use it. Callers still redact strings before persisting events, messages or
  errors.
- Canary tests assert registered and pattern secrets never reach tracing
  output while surrounding text survives.
- Redaction is defense in depth: secrets must still never be put in argv,
  URLs, transcripts, exports or peer messages in the first place.
  `CommandSpec`'s `Debug` prints env keys only.
