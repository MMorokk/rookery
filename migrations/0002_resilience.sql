-- Resilience state (health registry, recovery, dispatch intents, usage
-- idempotency, effect intents). Rows live in `records` under the kinds
-- cooldown, recovery, attempt, failover, usage_key and effect; only the
-- constraints and lookups below are new.

-- One dispatch intent per (task, generation): a replay after a crash is a no-op.
CREATE UNIQUE INDEX attempt_generation ON records(json_extract(data,'$.task'),json_extract(data,'$.generation')) WHERE kind='attempt';

-- One usage record per (attempt, provider event).
CREATE UNIQUE INDEX usage_events ON records(json_extract(data,'$.attempt'),json_extract(data,'$.provider_event')) WHERE kind='usage_key';

-- Unresolved-effect lookup per task.
CREATE INDEX effect_state ON records(json_extract(data,'$.task'),json_extract(data,'$.state')) WHERE kind='effect';
