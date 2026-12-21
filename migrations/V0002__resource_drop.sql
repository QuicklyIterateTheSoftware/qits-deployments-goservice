-- qits-4313: the drop date of a retired application's database resource.
-- One row per pd_resource row that is due to go. No foreign key: other code and tests
-- truncate pd_resource on its own; the drop sweep removes rows whose resource is gone.
CREATE TABLE IF NOT EXISTS pd_resource_drop (
    resource_id varchar(255)                NOT NULL PRIMARY KEY,
    drop_after  timestamp(6) with time zone NOT NULL,
    marked_at   timestamp(6) with time zone NOT NULL,
    reason      varchar(32)                 NOT NULL
);
