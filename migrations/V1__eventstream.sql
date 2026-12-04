-- The eventstream schema of qits-eventstream-golib: what the library keeps in
-- the service's eventstream database. Three tables, nothing else.

-- Events whose delivery to qits-events is still owed. Empty in a healthy
-- process: a delivered event never gets a row, and a row is deleted once a
-- retry lands. The envelope fields are stored so a retry sends the same
-- request as the first attempt.
create table outbox_event (
    id              text        primary key,   -- the event's UUID, the {id} of the PUT
    name            text        not null,
    occurred_at     timestamptz not null,
    payload         text,
    description     text,
    parent_id       text,
    environment     text,
    publisher       text,
    origin_trace_id text,
    on_behalf_of    text,
    status          text        not null check (status in ('PENDING', 'FAILED')),
    attempts        int         not null,       -- every attempt; spaces the backoff
    refusals        int         not null,       -- attempts that got an answer; bounded by MaxAttempts
    next_attempt_at timestamptz,                -- null once FAILED
    last_error      text,
    created_at      timestamptz not null,
    updated_at      timestamptz not null
);

-- The sweeper's query: the PENDING rows that are due.
create index outbox_event_due on outbox_event (next_attempt_at) where status = 'PENDING';

-- Which events each durable listener has handled. The primary key is the
-- claim: it makes the effect happen once per (listener, event).
create table consumed_event (
    listener_id text        not null,
    event_id    text        not null,
    handled_at  timestamptz not null,
    primary key (listener_id, event_id)
);

-- Pruning reads by listener and age.
create index consumed_event_prune on consumed_event (listener_id, handled_at);

-- How far each durable listener has read the log: the (occurred_at, id) cursor
-- of the last event it read past. event_id is null for "the start of the log".
create table consumer_watermark (
    listener_id text        primary key,
    occurred_at timestamptz not null,
    event_id    text
);
