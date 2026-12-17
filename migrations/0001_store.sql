CREATE TABLE records (
    ordinal INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    key TEXT NOT NULL,
    owner TEXT NOT NULL,
    data TEXT NOT NULL CHECK(json_valid(data)),
    UNIQUE(kind,key)
);
CREATE INDEX by_owner ON records(kind,owner,ordinal);
CREATE UNIQUE INDEX launches ON records(json_extract(data,'$.launch_key')) WHERE kind='process';
CREATE UNIQUE INDEX dedup ON records(owner,json_extract(data,'$.sender'),json_extract(data,'$.idempotency_key')) WHERE kind='message';
CREATE UNIQUE INDEX inbox ON records(json_extract(data,'$.recipient'),json_extract(data,'$.sequence')) WHERE kind='message';
CREATE TABLE events (
    sequence INTEGER PRIMARY KEY AUTOINCREMENT,
    run TEXT,
    data TEXT NOT NULL CHECK(json_valid(data))
);
CREATE INDEX run_events ON events(run,sequence);
