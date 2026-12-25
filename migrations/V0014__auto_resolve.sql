-- qits-5209: what a held deployment waits for, so that it starts by itself. A table of its own, so the
-- deployer before this one, when it is put back, reads its rows as before.
CREATE TABLE pd_auto_resolve (
    request_id      varchar(255) PRIMARY KEY REFERENCES pd_deployment_request (id) ON DELETE CASCADE,
    -- new each time the criterion is set, so that nothing decided on an older one counts; never shown
    revision        varchar(36)  NOT NULL,
    -- the qualified id of a release request, as qits-release spells it, that has to be FINALIZED
    release_request text,
    -- the request that took its place, when it was replaced
    follows         text,
    -- or the slug of a toggle, and the value it has to have
    toggle          text,
    toggle_value    boolean,
    state           varchar(16)  NOT NULL CHECK (state IN ('WAITING', 'MET', 'IMPOSSIBLE')),
    -- why it is IMPOSSIBLE; while it waits, why the last look at it failed
    detail          text,
    set_by          text         NOT NULL,
    set_at          timestamptz  NOT NULL,
    ended_at        timestamptz, -- when it was MET or became IMPOSSIBLE
    -- the issue that tells people the cause of IMPOSSIBLE
    issue           text,
    CHECK ((release_request IS NOT NULL AND toggle IS NULL AND toggle_value IS NULL)
        OR (release_request IS NULL AND follows IS NULL AND toggle IS NOT NULL AND toggle_value IS NOT NULL))
);
CREATE INDEX idx_pd_auto_resolve_state ON pd_auto_resolve (state);
