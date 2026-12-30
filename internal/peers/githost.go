package peers

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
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

// RepositoryRef identifies a repository either by its project (slug or id) and name, or by repoId alone.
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
	// SlugOf is the slug of a project given by its id, or "" when it is not known or none was given.
	// Without it a project is named as it came.
	SlugOf func(ctx context.Context, project string) string
	// NameOf is the name a repository has now, or "" when the git host does not have it. It is asked
	// when nothing is at a stored name, which a rename leaves behind (qits-5162). Without it that
	// answer is that there is no file.
	NameOf func(ctx context.Context, ref RepositoryRef) (string, error)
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
// The project is named by its slug where SlugOf knows it. Uses name-addressed path when ProjectID and RepoName are both present, else id-addressed,
// with NO 404 fallback between them (qits-883). A repository that has another name by now is read
// under that one: a file is only known to be missing once the name is known to be right.
func (c *GitHostClient) ReadBlob(ctx context.Context, ref RepositoryRef, rev, path string) (BlobResult, error) {
	return c.read(ctx, ref, "blob", rev, path)
}

// Commit is the commit that rev names, or "" when the repository has no such tag, branch or commit.
// ReadBlob answers that in the same way as a commit without the file (qits-5523).
func (c *GitHostClient) Commit(ctx context.Context, ref RepositoryRef, rev string) (string, error) {
	tree, err := c.read(ctx, ref, "tree", rev, "")
	if err == nil && tree.Found && tree.CommitSha == "" {
		return "", &BlobError{Message: "githost did not name the commit of " + rev, Retryable: true}
	}
	return tree.CommitSha, err
}

// read reads a path at rev, as a blob or a tree, under the name the repository has now.
func (c *GitHostClient) read(ctx context.Context, ref RepositoryRef, kind, rev, path string) (BlobResult, error) {
	blob, err := c.readNamed(ctx, ref, kind, rev, path)
	if err != nil || blob.Found || c.NameOf == nil || ref.RepoID == "" || ref.ProjectID == "" || ref.RepoName == "" {
		return blob, err
	}
	name, err := c.NameOf(ctx, ref)
	if err != nil {
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost has no %s of %s, and whether that repository was renamed is not known: %v", cmp.Or(path, rev), ref.RepoName, err), Retryable: true}
	}
	if name == "" || name == ref.RepoName {
		return blob, nil
	}
	ref.RepoName = name
	return c.readNamed(ctx, ref, kind, rev, path)
}

func (c *GitHostClient) readNamed(ctx context.Context, ref RepositoryRef, kind, rev, path string) (BlobResult, error) {
	if strings.TrimSpace(c.BaseURL) == "" {
		return BlobResult{}, &BlobError{Message: "githost URL is not configured", Retryable: true}
	}
	tok, err := c.bearer(ctx)
	if err != nil {
		return BlobResult{}, err
	}
	var address string
	if strings.TrimSpace(ref.ProjectID) != "" && strings.TrimSpace(ref.RepoName) != "" {
		project := ref.ProjectID
		if c.SlugOf != nil {
			project = cmp.Or(c.SlugOf(ctx, project), project)
		}
		address = url.PathEscape(project) + "/" + url.PathEscape(ref.RepoName)
	} else {
		address = url.PathEscape(ref.RepoID)
	}
	encodedRev := strings.ReplaceAll(url.PathEscape(rev), "/", "%2F")
	// Path keeps its slashes (e.g. .config/qits/deployments.yml).
	cleanPath := strings.TrimPrefix(path, "/")
	targetURL := strings.TrimRight(c.BaseURL, "/") + "/git/" + address + "/" + kind + "/" + encodedRev
	if cleanPath != "" {
		targetURL += "/" + cleanPath
	}
	what := cmp.Or(path, rev)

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
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s", resp.StatusCode, what), Retryable: true}
	default:
		if resp.StatusCode >= 500 {
			return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s", resp.StatusCode, what), Retryable: true}
		}
		return BlobResult{}, &BlobError{Message: fmt.Sprintf("githost answered %d for %s: %s", resp.StatusCode, what, strings.TrimSpace(string(body))), Retryable: false}
	}
}

// ErrNoRepositories is the answer for a project that the git host has no repository of. It answers a
// project that it does not know the same way, so this never says that the project has no wrapper.
var ErrNoRepositories = errors.New("the githost has no repository of the project")

// wrapperArchetype is the archetype of a project's wrapper repository, which no other one has.
const wrapperArchetype = "PROJECT"

// ProjectWrapper is the name of a project's wrapper repository, by GET
// /githost/api/projects/{project}/repositories, or "" for a project whose repositories have no wrapper
// among them ("wrapper": null). project is its slug, or its id. An answer without the field, a wrapper
// without a name and a project without repositories (ErrNoRepositories) are errors.
func (c *GitHostClient) ProjectWrapper(ctx context.Context, project string) (string, error) {
	var payload struct {
		Wrapper json.RawMessage `json:"wrapper"`
		Entries []struct {
			Repository struct {
				Name      string `json:"name"`
				Archetype string `json:"archetype"`
			} `json:"repository"`
		} `json:"entries"`
	}
	if err := c.projectRepositories(ctx, project, &payload); err != nil {
		return "", err
	}
	if payload.Wrapper == nil {
		return "", errors.New("githost repositories answered without its wrapper")
	}
	var wrapper *struct {
		RepositoryName string `json:"repositoryName"`
	}
	if err := json.Unmarshal(payload.Wrapper, &wrapper); err != nil {
		return "", err
	}
	if wrapper == nil {
		if len(payload.Entries) == 0 {
			return "", ErrNoRepositories
		}
		return "", nil
	}
	if name := strings.TrimSpace(wrapper.RepositoryName); name != "" {
		return name, nil
	}
	// A githost before 2026.1224.31924, which a rollback can bring back, names the wrapper in its row
	// only. Several such rows do not say which one it is.
	var rows, name = 0, ""
	for _, e := range payload.Entries {
		if e.Repository.Archetype == wrapperArchetype {
			rows, name = rows+1, strings.TrimSpace(e.Repository.Name)
		}
	}
	if rows != 1 || name == "" {
		return "", errors.New("githost repositories answered a wrapper without its name")
	}
	return name, nil
}

// RepositoryNames is the name of each of a project's repositories, archived ones included, by its id,
// by the listing ProjectWrapper reads. project is its slug, or its id.
func (c *GitHostClient) RepositoryNames(ctx context.Context, project string) (map[string]string, error) {
	if c.SlugOf != nil {
		project = cmp.Or(c.SlugOf(ctx, project), project)
	}
	var payload struct {
		Repositories []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"repositories"`
	}
	if err := c.projectRepositories(ctx, project, &payload); err != nil {
		return nil, err
	}
	names := make(map[string]string, len(payload.Repositories))
	for _, r := range payload.Repositories {
		names[r.ID] = strings.TrimSpace(r.Name)
	}
	return names, nil
}

// RepositoryCatalogEntry is one repository from GET /githost/api/projects/{project}/repositories.
type RepositoryCatalogEntry struct {
	ID        string
	Name      string
	Component string
}

// RepositoryCatalog returns every repository in project with its catalog component name.
func (c *GitHostClient) RepositoryCatalog(ctx context.Context, project string) ([]RepositoryCatalogEntry, error) {
	if c.SlugOf != nil {
		project = cmp.Or(c.SlugOf(ctx, project), project)
	}
	var payload struct {
		Repositories []struct {
			ID        string `json:"id"`
			Name      string `json:"name"`
			Component string `json:"component"`
		} `json:"repositories"`
		Entries []struct {
			Repository struct {
				ID        string `json:"id"`
				Name      string `json:"name"`
				Component string `json:"component"`
			} `json:"repository"`
		} `json:"entries"`
	}
	if err := c.projectRepositories(ctx, project, &payload); err != nil {
		return nil, err
	}
	byKey := map[string]RepositoryCatalogEntry{}
	var order []string
	record := func(id, name, component string) {
		id = strings.TrimSpace(id)
		name = strings.TrimSpace(name)
		component = strings.TrimSpace(component)
		if id == "" && name == "" {
			return
		}
		key := cmp.Or(id, "name:"+name)
		if prev, exists := byKey[key]; exists {
			if prev.ID == "" {
				prev.ID = id
			}
			if prev.Name == "" {
				prev.Name = name
			}
			if prev.Component == "" {
				prev.Component = component
			}
			byKey[key] = prev
			return
		}
		byKey[key] = RepositoryCatalogEntry{ID: id, Name: name, Component: component}
		order = append(order, key)
	}
	for _, r := range payload.Repositories {
		record(r.ID, r.Name, r.Component)
	}
	for _, e := range payload.Entries {
		record(e.Repository.ID, e.Repository.Name, e.Repository.Component)
	}
	out := make([]RepositoryCatalogEntry, 0, len(order))
	for _, k := range order {
		out = append(out, byKey[k])
	}
	return out, nil
}

// RepositoryComponents returns the catalog component name for each repository in project, indexed by
// both repository id and repository name. When a repository has no explicit component, it is omitted
// so callers can fall back to the repository or application name.
func (c *GitHostClient) RepositoryComponents(ctx context.Context, project string) (map[string]string, error) {
	entries, err := c.RepositoryCatalog(ctx, project)
	if err != nil {
		return nil, err
	}
	out := map[string]string{}
	for _, e := range entries {
		if e.Component == "" {
			continue
		}
		if e.ID != "" {
			out[e.ID] = e.Component
		}
		if e.Name != "" {
			out[e.Name] = e.Component
		}
	}
	return out, nil
}

// projectRepositories reads GET /githost/api/projects/{project}/repositories into payload.
func (c *GitHostClient) projectRepositories(ctx context.Context, project string, payload any) error {
	tok, err := c.bearer(ctx)
	if err != nil {
		return err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/githost/api/projects/" + url.PathEscape(project) + "/repositories"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := c.httpClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("githost repositories answered %d", resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(payload)
}
