-- Fair scheduling across teams (milestone 6). Scheduling state only, never
-- money: approximate, and safe to lose. Every write is an upsert and every read
-- coalesces, so no row is required in advance.

-- Per-team virtual time: tokens served divided by the team's weight (or jobs
-- served, under round robin), raised to the system clock when the team goes
-- from idle to backlogged.
CREATE TABLE team_sched (
    team_id        bigint           PRIMARY KEY REFERENCES teams (id),
    vtime          double precision NOT NULL DEFAULT 0,
    -- the team's own rate limit refused it; the pick skips it until then
    blocked_until  timestamptz
);

-- One row (id = true): the system virtual clock, the start tag of the last job
-- leased, monotonic. Read only when a team activates.
CREATE TABLE sched_clock (
    id      boolean          PRIMARY KEY DEFAULT true CHECK (id),
    vclock  double precision NOT NULL DEFAULT 0
);

-- First lease of the job: queue wait = started_at - created_at.
ALTER TABLE jobs ADD COLUMN started_at timestamptz;

-- The fair pick looks up each team's head of line.
CREATE INDEX jobs_team_ready ON jobs (team_id, run_after, id) WHERE state = 'queued';
