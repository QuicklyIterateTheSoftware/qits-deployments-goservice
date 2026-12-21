package peers

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// BlobError distinguishes retryable transport/5xx/401/403/408/429 errors from non-retryable 4xx/parse errors.
type BlobError struct {
	Message   string
	Retryable bool
}

func (e *BlobError) Error() string { return e.Message }

// BlobResult is the result of reading a file from qits-githost.
type BlobResult struct {
	Found     bool
	Content   string
	CommitSha string
}

// RepositoryRef identifies a repository either by (projectId, repoName) or by repoId alone.
type RepositoryRef struct {
	RepoID    string
	ProjectID string
	RepoName  string
}

// GitHostClient reads files and repository listings from qits-githost-goservice.
type GitHostClient struct {
	BaseURL     string
	Environment string
	Tokens      TokenSource
	HTTP        *http.Client
	Log         *slog.Logger
}

func (c *GitHostClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 10 * time.Second}
}

func (c *GitHostClient) bearer(ctx context.Context) (string, error) {
	if c.Tokens == nil {
		return "", &BlobError{Message: "no bearer token source configured", Retryable: true}
	}
	tok, err := c.Tokens.Token(ctx)
	if err != nil || strings.TrimSpace(tok) == "" {
		return "", &BlobError{Message: fmt.Sprintf("could not mint bearer token: %v", err), Retryable: true}
	}
	return tok, nil
}

// ReadBlob fetches path at rev (e.g. "refs/tags/<ver>" or "refs/heads/main").
// Uses name-addressed path when ProjectID and RepoName are both present, else id-addressed,
// with NO 404 fallback between them (qits-883).
func (c *GitHostClient) ReadBlob(ctx context.Context, ref RepositoryRef, rev, path string) (BlobResult, error) {
	if strings.TrimSpace(c.BaseURL) == "" {
		return BlobResult{}, &BlobError{Message: "githost URL is not configured", Retryable: true}
	}
	tok, err := c.bearer(ctx)
	if err != nil {
		return BlobResult{}, err
	}
	var address string
	if strings.TrimSpace(ref.ProjectID) != "" && strings.TrimSpace(ref.RepoName) != "" {
		address = url.PathEscape(ref.ProjectID) + "/" + url.PathEscape(ref.RepoName)
	} else {
		address = url.PathEscape(ref.RepoID)
	}
	encodedRev := strings.ReplaceAll(url.PathEscape(rev), "/", "%2F")
	// Path keeps its slashes (e.g. .config/qits/deployments.yml).
	cleanPath := strings.TrimPrefix(path, "/")
	targetURL := strings.TrimRight(c.BaseURL, "/") + "/git/" + address + "/blob/" + encodedRev + "/" + cleanPath

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, targetURL, nil)
	if err != nil {
		return BlobResult{}, &BlobError{Message: err.Error(), Retryable: false}
	}
	req.Header.Set("Authorization", "Bearer "+tok)

	bg := BreakGlass{
		Client:      c.httpClient(),
		Environment: c.Environment,
		Application: "qits-githost-goservice",
		Log:         c.Log,
	}
	resp, err := bg.Do(req)
	if err != nil {
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost request failed: %v", err), Retryable: true}
	}
	defer resp.Body.Close()
	body, readErr := io.ReadAll(resp.Body)
	if readErr != nil {
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("reading githost response: %v", readErr), Retryable: true}
	}

	switch resp.StatusCode {
	case http.StatusOK:
		return BlobResult{
			Found:     true,
			Content:   string(body),
			CommitSha: strings.TrimSpace(resp.Header.Get("Git-Commit-Sha")),
		}, nil
	case http.StatusNotFound:
		return BlobResult{Found: false}, nil
	case http.StatusUnauthorized, http.StatusForbidden, http.StatusRequestTimeout, http.StatusTooManyRequests:
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s", resp.StatusCode, path), Retryable: true}
	default:
		if resp.StatusCode >= 500 {
			return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s", resp.StatusCode, path), Retryable: true}
		}
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s: %s", resp.StatusCode, path, strings.TrimSpace(string(body))), Retryable: false}
	}
}

// ProjectWrapperInfo holds a project's wrapper repository ID and optional name.
type ProjectWrapperInfo struct {
	WrapperRepoID string
	WrapperName   string
}

// ProjectWrapper fetches GET /githost/api/projects/{projectId}/repositories. A project without a
// wrapper is answered "wrapper": null; an answer without the field is an error.
func (c *GitHostClient) ProjectWrapper(ctx context.Context, projectID string) (ProjectWrapperInfo, error) {
	tok, err := c.bearer(ctx)
	if err != nil {
		return ProjectWrapperInfo{}, err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/githost/api/projects/" + url.PathEscape(projectID) + "/repositories"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return ProjectWrapperInfo{}, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return ProjectWrapperInfo{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return ProjectWrapperInfo{}, fmt.Errorf("githost repositories answered %d", resp.StatusCode)
	}
	var payload struct {
		Wrapper json.RawMessage `json:"wrapper"`
		Entries []struct {
			Repository struct {
				ID   string `json:"id"`
				Name string `json:"name"`
			} `json:"repository"`
		} `json:"entries"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return ProjectWrapperInfo{}, err
	}
	if payload.Wrapper == nil {
		return ProjectWrapperInfo{}, fmt.Errorf("githost repositories answered without its wrapper")
	}
	var wrapper struct {
		RepositoryID string `json:"repositoryId"`
	}
	if err := json.Unmarshal(payload.Wrapper, &wrapper); err != nil {
		return ProjectWrapperInfo{}, err
	}
	if wrapper.RepositoryID == "" {
		return ProjectWrapperInfo{}, nil
	}
	info := ProjectWrapperInfo{WrapperRepoID: wrapper.RepositoryID}
	for _, e := range payload.Entries {
		if e.Repository.ID == info.WrapperRepoID && e.Repository.Name != "" {
			info.WrapperName = e.Repository.Name
			break
		}
	}
	return info, nil
}

// RepositoryName fetches GET /githost/api/repository-records/{repoId}.
func (c *GitHostClient) RepositoryName(ctx context.Context, repoID string) (string, error) {
	tok, err := c.bearer(ctx)
	if err != nil {
		return "", err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/githost/api/repository-records/" + url.PathEscape(repoID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "", nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", fmt.Errorf("githost repository-records answered %d", resp.StatusCode)
	}
	var payload struct {
		Repository struct {
			Name string `json:"name"`
		} `json:"repository"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return "", err
	}
	return strings.TrimSpace(payload.Repository.Name), nil
}
