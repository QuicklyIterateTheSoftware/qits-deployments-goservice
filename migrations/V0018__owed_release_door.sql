-- qits-5297: a release that somebody asks for by hand is owed too, as MANUAL. The default is for the rows
-- from before, and for the deployer before this one, when it is put back: it writes the other columns only.
-- Each of the three tables has a file of its own, so that no transaction waits for two of them.
ALTER TABLE pd_owed_release ADD COLUMN door varchar(16) NOT NULL DEFAULT 'RELEASE_EVENT';
