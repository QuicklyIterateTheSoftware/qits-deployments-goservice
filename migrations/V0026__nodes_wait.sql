-- Since when a service is between its two homes (qits-5343): every try to end the move writes the row, so
-- changed_at does not say it. NULL while it is not moving.
ALTER TABLE pd_service_home ADD COLUMN IF NOT EXISTS moving_since timestamptz;
UPDATE pd_service_home SET moving_since = changed_at WHERE home IN ('taking-over', 'handing-back', 'removing');

-- What waits for nodes-control: a deployment, by its id, or a move, by the id of the service there. It is kept
-- so that a restart neither begins to count anew nor tells twice. A row goes when the wait is over.
CREATE TABLE IF NOT EXISTS pd_nodes_wait (
    id          varchar(255) PRIMARY KEY,
    kind        varchar(16)  NOT NULL CHECK (kind IN ('deployment', 'move')),
    service     varchar(255) NOT NULL,
    application varchar(255) NOT NULL,
    since       timestamptz  NOT NULL,
    told_at     timestamptz, -- when the log said it
    filing_at   timestamptz, -- when qits-projects was asked for the issue, perhaps without an answer
    issue       varchar(255)
);
