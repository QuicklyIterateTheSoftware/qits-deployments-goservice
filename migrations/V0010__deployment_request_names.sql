-- qits-4901: an answer names the repositories in it by the newest request of each, and finds a release
-- by its repository's name. Without these, each answer reads the whole history.
-- A build keeps writers of its table waiting, for about 0.1 s per 100,000 rows and index; readers go
-- on. The owed releases have a file of their own, so that no transaction waits for both tables.
CREATE INDEX idx_pd_deployment_request_repository ON pd_deployment_request (repo_id, seq);
CREATE INDEX idx_pd_deployment_request_repository_name ON pd_deployment_request (repo_name, repo_id);
CREATE INDEX idx_pd_deployment_request_application_seq ON pd_deployment_request (application_name, seq);
