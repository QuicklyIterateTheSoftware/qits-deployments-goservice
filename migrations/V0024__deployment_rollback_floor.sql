ALTER TABLE pd_deployment
    ADD COLUMN IF NOT EXISTS rollback_floor varchar(64),
    ADD COLUMN IF NOT EXISTS rollback_floor_reason text;
