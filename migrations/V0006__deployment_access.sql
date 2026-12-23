-- qits-4992: what a deployment announced beside the columns of its row, so that its name can be
-- answered without docker. Written when a row becomes ACTIVE; rows from before get theirs from the
-- labels of their service on the next observation.
CREATE TABLE pd_deployment_access (
    deployment_id varchar(255) PRIMARY KEY,
    exposure      varchar(32)  NOT NULL,
    public_name   boolean      NOT NULL,
    -- the application this deployment replaced by a rename: it has no name any more
    replaces      varchar(64)
);
