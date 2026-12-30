-- qits-5995: support moving public-ingress between Swarm and public-endpoint nodes.
-- Adds the registering step and records node kinds and previous/target public ingress node names.
ALTER TABLE pd_move
    DROP CONSTRAINT IF EXISTS pd_move_step_check;

ALTER TABLE pd_move
    ADD CONSTRAINT pd_move_step_check CHECK (step IN (
        'checking', 'starting', 'testing', 'registering', 'switching', 'draining', 'ending', 'done',
        'switching-back', 'draining-back', 'removing'
    ));

ALTER TABLE pd_move
    ADD COLUMN IF NOT EXISTS kind             varchar(32)  NOT NULL DEFAULT 'service' CHECK (kind IN ('service', 'public-ingress')),
    ADD COLUMN IF NOT EXISTS from_kind        varchar(32)  NOT NULL DEFAULT 'node'    CHECK (from_kind IN ('node', 'public-endpoint')),
    ADD COLUMN IF NOT EXISTS to_kind          varchar(32)  NOT NULL DEFAULT 'node'    CHECK (to_kind IN ('node', 'public-endpoint')),
    ADD COLUMN IF NOT EXISTS from_public_node varchar(255) NOT NULL DEFAULT '',
    ADD COLUMN IF NOT EXISTS to_public_node   varchar(255) NOT NULL DEFAULT '';
