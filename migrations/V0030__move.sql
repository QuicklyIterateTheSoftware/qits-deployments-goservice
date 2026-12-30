-- The moves of a service to the swarm of another node (qits-5939), each with the step that it is in. A restart goes on
-- from there. The words are what nodes-control knows the definitions of the new copy by: it decides each word once.
CREATE TABLE IF NOT EXISTS pd_move (
    id               uuid         PRIMARY KEY,
    application_name varchar(255) NOT NULL,
    environment_id   varchar(255) NOT NULL,
    environment_name varchar(255) NOT NULL,
    service          varchar(255) NOT NULL,
    node             varchar(255) NOT NULL, -- the new one, its id
    from_node        varchar(255) NOT NULL,
    from_swarm       varchar(255) NOT NULL, -- as nodes-control knows it, also the platform's own
    from_id          varchar(255) NOT NULL, -- the old copy at nodes-control
    from_address     varchar(64)  NOT NULL DEFAULT '',
    to_node          varchar(255) NOT NULL,
    to_swarm         varchar(255) NOT NULL,
    to_id            varchar(255) NOT NULL,
    to_address       varchar(64)  NOT NULL DEFAULT '',
    own_swarm        varchar(255) NOT NULL,
    word_start       varchar(255) NOT NULL,
    word_name        varchar(255) NOT NULL,
    word_back        varchar(255) NOT NULL,
    step             varchar(32)  NOT NULL CHECK (step IN ('checking', 'starting', 'testing', 'switching', 'draining', 'ending', 'done',
                                                          'switching-back', 'draining-back', 'removing')),
    step_since       timestamptz  NOT NULL,
    deadline         timestamptz,           -- of the step, or when a wait is over
    silent_since     timestamptz,           -- nobody has answered what the step needs to know since then
    told             boolean      NOT NULL DEFAULT false, -- that it is silent
    result           varchar(16)  CHECK (result IN ('moved', 'failed')), -- NULL while it is under way
    reason           text         NOT NULL DEFAULT '',
    created_at       timestamptz  NOT NULL,
    created_by       varchar(255) NOT NULL
);

-- One at a time on the whole platform.
CREATE UNIQUE INDEX IF NOT EXISTS pd_move_open ON pd_move ((true)) WHERE result IS NULL;
