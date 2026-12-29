-- What is still to be said and done of a deployment's verdict (qits-5758): written in the transaction of the
-- verdict, so that a restart after it loses neither the event nor the cleaning up, and deleted once both are
-- done. In the order of seq.
CREATE TABLE IF NOT EXISTS pd_pending_verdict (
    id            uuid         PRIMARY KEY, -- of the event: sent again under it, it is the same event
    seq           bigint       GENERATED ALWAYS AS IDENTITY,
    deployment_id varchar(255),             -- a release refused as a whole has none
    event_name    varchar(64),              -- NULL when there is nothing to announce, or no more
    payload       jsonb,
    causation_id  uuid,
    occurred_at   timestamptz  NOT NULL,
    cleanup       jsonb,                    -- what follows the cutover, NULL for nothing
    CHECK (event_name IS NULL OR payload IS NOT NULL)
);
