CREATE TABLE pd_repository_component (
    repo_id       TEXT PRIMARY KEY,
    project_slug  TEXT NOT NULL,
    repo_name     TEXT NOT NULL,
    component     TEXT NOT NULL,
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_pd_repository_component_project_repo
    ON pd_repository_component (project_slug, repo_name);
