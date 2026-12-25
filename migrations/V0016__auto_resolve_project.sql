-- qits-5209: the slug of the project that the release request belongs to, as qits-release names it. NULL for
-- a toggle, and while it is not known: a row from before has none until it is read again. There is no CHECK
-- on it, because the deployer before this one, when it is put back, writes the other columns only.
ALTER TABLE pd_auto_resolve ADD COLUMN release_request_project_slug text;
