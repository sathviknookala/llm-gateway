-- Webhooks through an outbox, and what reconciliation against the provider's
-- usage export needs: one row per provider call, and one row per
-- (run, model, hour) compared. All hours are UTC.

-- Added here, first used at runtime: a value added by ALTER TYPE can't be used
-- in the transaction that adds it.
ALTER TYPE posting_kind ADD VALUE 'correction';

-- Database-clock time of the job's latest lease: when its provider call started.
-- Workers of the previous version leave it null, so readers coalesce it.
ALTER TABLE jobs ADD COLUMN leased_at timestamptz;
UPDATE jobs SET leased_at = updated_at WHERE state = 'running';

-- open:       a synchronous call in flight
-- reported:   finished with the provider's usage
-- estimated:  finished without it; tokens are counted
-- unbilled:   refused by the provider, or never reached it
-- unknown:    nobody reported: the hold expired or the job's lease was lost
CREATE TYPE call_state AS ENUM ('open', 'reported', 'estimated', 'unbilled', 'unknown');

CREATE TABLE provider_calls (
    id                 bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id             bigint      NOT NULL REFERENCES orgs (id),
    team_id            bigint      NOT NULL REFERENCES teams (id),
    hold_id            bigint      NOT NULL REFERENCES holds (id),
    -- both set for a job attempt, both null for a synchronous call
    job_id             bigint,
    attempt            integer,
    model              text        NOT NULL,
    -- micro-credits per token at the time of the call
    price_input        bigint      CHECK (price_input >= 0),
    price_output       bigint      CHECK (price_output >= 0),
    state              call_state  NOT NULL,
    prompt_tokens      bigint      CHECK (prompt_tokens >= 0),
    completion_tokens  bigint      CHECK (completion_tokens >= 0),
    -- what the ledger recorded for this call: the settled charge or the retry loss
    booked             bigint      NOT NULL DEFAULT 0 CHECK (booked >= 0),
    sent_at            timestamptz NOT NULL,
    finished_at        timestamptz,
    UNIQUE (job_id, attempt),
    FOREIGN KEY (job_id, attempt) REFERENCES job_attempts (job_id, attempt),
    CONSTRAINT call_job_and_attempt CHECK ((job_id IS NULL) = (attempt IS NULL)),
    CONSTRAINT call_open_is_sync CHECK (state <> 'open' OR job_id IS NULL),
    CONSTRAINT call_finished_at CHECK ((state = 'open') = (finished_at IS NULL)),
    CONSTRAINT call_tokens CHECK (
        (state IN ('reported', 'estimated')) = (prompt_tokens IS NOT NULL)
        AND (prompt_tokens IS NULL) = (completion_tokens IS NULL)
    ),
    CONSTRAINT call_price CHECK (
        (price_input IS NULL) = (price_output IS NULL)
        AND (price_input IS NOT NULL OR state = 'unknown')
    ),
    CONSTRAINT call_booked CHECK (booked = 0 OR state IN ('reported', 'estimated'))
);

CREATE UNIQUE INDEX provider_calls_one_per_sync_hold ON provider_calls (hold_id) WHERE job_id IS NULL;
CREATE INDEX provider_calls_by_time ON provider_calls (sent_at);
CREATE INDEX provider_calls_by_model ON provider_calls (model, sent_at, id);

-- One endpoint per team, set by an operator. The secret signs every message, so
-- it is stored as is.
CREATE TABLE team_webhooks (
    team_id     bigint      PRIMARY KEY REFERENCES teams (id),
    url         text        NOT NULL,
    secret      text        NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now()
);

CREATE TYPE webhook_state AS ENUM ('pending', 'delivered', 'dead');

-- Written in the transaction that ends the job, delivered later by the sweeper.
CREATE TABLE webhook_outbox (
    id               bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_id         uuid          NOT NULL UNIQUE DEFAULT gen_random_uuid(),
    team_id          bigint        NOT NULL REFERENCES teams (id),
    -- a job ends once, so it has one event
    job_id           bigint        NOT NULL UNIQUE REFERENCES jobs (id),
    type             text          NOT NULL,
    -- the exact text signed and sent on every attempt
    body             text          NOT NULL,
    state            webhook_state NOT NULL DEFAULT 'pending',
    attempts         integer       NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    -- +1 on every lease: the fencing token
    lease_token      bigint        NOT NULL DEFAULT 0,
    next_attempt_at  timestamptz   NOT NULL DEFAULT now(),
    locked_until     timestamptz,
    last_error       text,
    created_at       timestamptz   NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    CONSTRAINT webhook_finished_at CHECK ((state = 'pending') = (finished_at IS NULL)),
    CONSTRAINT webhook_lease CHECK (state = 'pending' OR locked_until IS NULL)
);

CREATE INDEX webhook_outbox_ready ON webhook_outbox (next_attempt_at, id) WHERE state = 'pending';
CREATE INDEX webhook_outbox_dead ON webhook_outbox (id) WHERE state = 'dead';

-- One row per reconciler run, whether or not it posted corrections.
CREATE TABLE reconciliations (
    id           bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id       bigint      NOT NULL REFERENCES orgs (id),
    window_from  timestamptz NOT NULL,
    window_to    timestamptz NOT NULL,
    applied      boolean     NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT reconciliation_window CHECK (
        window_from < window_to
        AND mod(extract(epoch FROM window_from), 3600) = 0
        AND mod(extract(epoch FROM window_to), 3600) = 0
    )
);

CREATE TABLE reconciliation_lines (
    run_id             bigint      NOT NULL REFERENCES reconciliations (id),
    model              text        NOT NULL,
    hour               timestamptz NOT NULL CHECK (mod(extract(epoch FROM hour), 3600) = 0),
    export_requests    bigint      NOT NULL,
    export_input       bigint      NOT NULL,
    export_output      bigint      NOT NULL,
    export_cached      bigint      NOT NULL,
    export_cost        bigint      NOT NULL,
    calls              bigint      NOT NULL,
    calls_estimated    bigint      NOT NULL,
    calls_unknown      bigint      NOT NULL,
    booked             bigint      NOT NULL,
    -- corrections earlier runs posted for this model and hour
    prior_corrections  bigint      NOT NULL,
    -- values the tokens no recorded call accounts for; a later run reuses it
    price_input        bigint      NOT NULL,
    price_output       bigint      NOT NULL,
    drift              bigint      NOT NULL,
    correction         bigint      NOT NULL DEFAULT 0,
    -- null when the model's corrections net to zero
    posting_id         bigint      REFERENCES postings (id),
    PRIMARY KEY (run_id, model, hour),
    CONSTRAINT line_drift CHECK (drift = export_cost - booked - prior_corrections),
    CONSTRAINT line_correction CHECK (correction IN (0, drift)),
    CONSTRAINT line_posting CHECK (posting_id IS NULL OR correction <> 0)
);

CREATE INDEX reconciliation_lines_by_model_hour ON reconciliation_lines (model, hour);

-- Later runs subtract the corrections recorded here, so they are as permanent as
-- the postings they explain.
CREATE TRIGGER reconciliations_append_only
    BEFORE UPDATE OR DELETE ON reconciliations
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();

CREATE TRIGGER reconciliation_lines_append_only
    BEFORE UPDATE OR DELETE ON reconciliation_lines
    FOR EACH ROW EXECUTE FUNCTION ledger_reject_mutation();
