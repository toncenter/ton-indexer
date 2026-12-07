create type subscription_status as enum ('active', 'paused', 'expired');
create table owners (
    id text primary key check (id <> ''),
    suspended boolean not null default false
);
create table subscriptions (
    id uuid primary key default uuidv7(),
    owner text not null references owners(id),
    network text not null check (network in ('mainnet', 'testnet')),
    event_type text not null check (event_type in ('transactions', 'jetton_transfers')),
    url text not null,
    description text not null default '',
    filters jsonb not null default '{}' check (jsonb_typeof(filters) = 'object'),
    max_events integer not null default 500 check (max_events between 1 and 500),
    max_bytes integer not null default 1048576 check (max_bytes between 1024 and 1048576),
    start_mc_seqno integer not null check (start_mc_seqno >= 0),
    config_version bigint not null default 1 check (config_version > 0),
    address_count bigint not null default 0 check (address_count >= 0),
    status subscription_status not null default 'paused',
    status_reason text default 'manual',
    status_changed_at timestamptz not null default now(),
    secret_enc bytea not null,
    created_at timestamptz not null default now(),
    updated_at timestamptz not null default now()
);
create index subscriptions_owner_idx on subscriptions(owner, id);
create index subscriptions_active_idx on subscriptions(id) where status = 'active';
create table subscription_addresses (
    subscription_id uuid not null references subscriptions(id) on delete cascade,
    address bytea not null check (octet_length(address) = 33),
    primary key (subscription_id, address)
);
create table delivery_state (
    subscription_id uuid primary key references subscriptions(id) on delete cascade,
    cursor jsonb not null check (jsonb_typeof(cursor) = 'object' and cursor @> '{"version":1}'),
    blocked_reason text check (blocked_reason = 'source_not_ready'),
    failing_since timestamptz,
    last_success_at timestamptz,
    last_error jsonb,
    last_retention_warning_at timestamptz,
    updated_at timestamptz not null default now()
);
create table leases (
    subscription_id uuid primary key references subscriptions(id) on delete cascade,
    worker_id text,
    lease_token bigint not null default 0 check (lease_token >= 0),
    lease_until timestamptz,
    check ((worker_id is null) = (lease_until is null))
);
create index leases_until_idx on leases(lease_until);
create table pending_batches (
    subscription_id uuid primary key references subscriptions(id) on delete cascade,
    config_version bigint not null check (config_version > 0),
    webhook_id text not null unique check (webhook_id <> ''),
    from_cursor jsonb not null,
    to_cursor jsonb not null,
    body bytea not null,
    event_count integer not null check (event_count > 0),
    body_bytes bigint not null check (body_bytes = octet_length(body)),
    attempt integer not null default 0 check (attempt >= 0),
    consecutive_failures integer not null default 0 check (consecutive_failures >= 0),
    next_attempt_at timestamptz,
    created_at timestamptz not null default now()
);
-- A test has no cursor or accounting record. Its durable slot serializes it
-- with real attempts and enforces the rate limit across API replicas/restarts.
create table subscription_tests (
    subscription_id uuid primary key references subscriptions(id) on delete cascade,
    token uuid not null,
    started_at timestamptz not null,
    reserved_until timestamptz
);
-- A reservation survives a worker crash. An unfinished row records an unknown
-- HTTP outcome; its deadline prevents concurrent attempts under the same lease.
create table delivery_log (
    id bigint generated always as identity primary key,
    subscription_id uuid not null,
    owner text not null,
    worker_id text not null,
    attempted_at timestamptz not null,
    reserved_until timestamptz not null,
    completed_at timestamptz,
    webhook_id text not null,
    stream text not null,
    attempt integer not null check (attempt > 0),
    lease_token bigint not null,
    from_cursor jsonb not null,
    to_cursor jsonb not null,
    events integer not null,
    bytes bigint not null,
    result text not null default 'unknown',
    http_status smallint,
    duration_ms integer,
    error text,
    response_excerpt text,
    applied_to_state boolean not null default false,
    unique (subscription_id, webhook_id, attempt)
);
create index delivery_log_subscription_idx on delivery_log(subscription_id, attempted_at desc, id desc);
create index delivery_log_failed_idx on delivery_log(subscription_id, attempted_at desc, id desc) where result <> 'succeeded';
create index delivery_log_webhook_idx on delivery_log(subscription_id, webhook_id);
create index delivery_log_attempted_idx on delivery_log(attempted_at);
create table idempotency_keys (
    owner text not null,
    method text not null,
    path text not null,
    key text not null,
    request_hash bytea not null check (octet_length(request_hash) = 32),
    response_status integer not null,
    response_enc bytea not null,
    created_at timestamptz not null default now(),
    expires_at timestamptz not null,
    primary key (owner, method, path, key)
);
create index idempotency_expiry_idx on idempotency_keys(expires_at);
create table outbox (
    id uuid primary key default uuidv7(),
    owner text not null,
    subscription_id uuid,
    kind text not null,
    payload jsonb not null,
    created_at timestamptz not null default now(),
    claim_token uuid,
    claim_until timestamptz,
    acked_at timestamptz,
    check ((claim_token is null) = (claim_until is null))
);
create index outbox_pending_idx on outbox(claim_until, id) where acked_at is null;
create index outbox_acked_idx on outbox(acked_at) where acked_at is not null;
