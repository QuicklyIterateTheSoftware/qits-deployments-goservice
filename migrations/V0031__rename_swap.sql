-- A rename whose predecessor is stopped before its successor is made (qits-5967): what a restarted deployer needs to
-- know to bring the predecessor back, or to leave it alone. It is stored before the stop, and deleted in the
-- transaction that settles the deployment in charge.
CREATE TABLE IF NOT EXISTS pd_rename_swap (
    environment_id         varchar(255) NOT NULL,
    predecessor            varchar(255) NOT NULL, -- the application
    deployment_id          varchar(255) NOT NULL, -- the successor's deployment that is in charge
    predecessor_deployment varchar(255) NOT NULL, -- the last ACTIVE one, which a restore puts back
    predecessor_service    varchar(255) NOT NULL,
    predecessor_swarm      varchar(255) NOT NULL DEFAULT '', -- '' for the platform's own
    predecessor_nodes_id   varchar(255) NOT NULL DEFAULT '', -- at nodes-control before the stop: one that is put back has another
    successor              varchar(255) NOT NULL, -- the application
    successor_service      varchar(255) NOT NULL,
    successor_was_there    boolean      NOT NULL,
    opened_at              timestamptz  NOT NULL,
    -- Why the deployment in charge failed. Once that is stored it is never deployed again.
    failed_status          varchar(32),
    failed_detail          text         NOT NULL DEFAULT '',
    failed_event           text         NOT NULL DEFAULT '',
    failed_interrupted     boolean      NOT NULL DEFAULT false,
    PRIMARY KEY (environment_id, predecessor)
);

CREATE UNIQUE INDEX IF NOT EXISTS pd_rename_swap_deployment ON pd_rename_swap (deployment_id);
