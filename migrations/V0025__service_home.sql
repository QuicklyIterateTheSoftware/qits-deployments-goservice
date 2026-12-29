-- Who writes a swarm service (qits-5343): this deployer with the Docker command line, which is also what no
-- row means, or nodes-control under the id it was requested with. The id is stored before the first call.
-- A row whose home is docker is the record of the last move.
CREATE TABLE IF NOT EXISTS pd_service_home (
    service     varchar(255) PRIMARY KEY,
    application varchar(255) NOT NULL,
    home        varchar(16)  NOT NULL CHECK (home IN ('docker', 'taking-over', 'nodes', 'handing-back', 'removing')),
    nodes_id    uuid,
    problem     text,
    changed_at  timestamptz  NOT NULL,
    changed_by  varchar(255) NOT NULL,
    CHECK (home = 'docker' OR nodes_id IS NOT NULL)
);
