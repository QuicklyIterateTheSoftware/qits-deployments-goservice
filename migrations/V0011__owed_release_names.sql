-- qits-4901: the same for the owed releases (V0010).
CREATE INDEX idx_pd_owed_release_repository ON pd_owed_release (repo_id, seq);
CREATE INDEX idx_pd_owed_release_repository_name ON pd_owed_release (repo_name, repo_id);
