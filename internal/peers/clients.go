package peers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// RemovedArtifact matches ArtifactPurge.RemovedArtifact.
type RemovedArtifact struct {
	Type       string   `json:"type"`
	Repository string   `json:"repository"`
	Name       string   `json:"name"`
	Versions   []string `json:"versions"`
}

// ArtifactsClient calls qits-artifacts-goservice to purge decommissioned artifacts.
type ArtifactsClient struct {
	BaseURL string
	Tokens  TokenSource
	HTTP    *http.Client
}

// Purge calls POST /artifacts/api/applications/{application}/purge. It
// removes what those repositories of the project, named by its slug, published.
func (c *ArtifactsClient) Purge(ctx context.Context, application, project string, repositories []string) ([]RemovedArtifact, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 60 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return nil, err
	}
	if repositories == nil {
		repositories = []string{}
	}
	rawBody, _ := json.Marshal(map[string]any{"project": project, "repositories": repositories})
	target := strings.TrimRight(c.BaseURL, "/") + "/artifacts/api/applications/" + url.PathEscape(application) + "/purge"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(rawBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("qits-artifacts answered %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var payload struct {
		Removed []RemovedArtifact `json:"removed"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	if payload.Removed == nil {
		return []RemovedArtifact{}, nil
	}
	return payload.Removed, nil
}

// DaemonVersion is one version entry returned by GET /artifacts/api/repositories/daemons/daemons/{daemon}/versions.
type DaemonVersion struct {
	Version string `json:"version"`
	Digest  string `json:"digest"`
}

// ListDaemonVersions returns published versions of daemon (newest first) from qits-artifacts.
func (c *ArtifactsClient) ListDaemonVersions(ctx context.Context, daemon string) ([]DaemonVersion, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return nil, domain.NotReached(fmt.Errorf("qits-artifacts is not configured"))
	}
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 15 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return nil, err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/artifacts/api/repositories/daemons/daemons/" + url.PathEscape(daemon) + "/versions"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, domain.NotReached(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, domain.NotReached(err)
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("qits-artifacts answered %d for %s versions: %s", resp.StatusCode, daemon, strings.TrimSpace(string(body)))
	}
	var payload struct {
		Versions []DaemonVersion `json:"versions"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return nil, err
	}
	return payload.Versions, nil
}

// LatestSignedPublicIngress returns the newest version that has both public-ingress-linux-<arch>
// and public-ingress-linux-<arch>.sig published in qits-artifacts.
func (c *ArtifactsClient) LatestSignedPublicIngress(ctx context.Context, arch string) (string, error) {
	daemon := "public-ingress-linux-" + arch
	bins, err := c.ListDaemonVersions(ctx, daemon)
	if err != nil {
		return "", err
	}
	sigs, err := c.ListDaemonVersions(ctx, daemon+".sig")
	if err != nil {
		return "", err
	}
	sigSet := make(map[string]bool, len(sigs))
	for _, s := range sigs {
		sigSet[s.Version] = true
	}
	for _, b := range bins {
		if sigSet[b.Version] {
			return b.Version, nil
		}
	}
	return "", fmt.Errorf("no signed %s release is published in qits-artifacts", daemon)
}

// DownloadDaemon opens a streaming GET /artifacts/daemons/{daemon}/{version} response.
// The caller must close the returned ReadCloser.
func (c *ArtifactsClient) DownloadDaemon(ctx context.Context, daemon, version string) (io.ReadCloser, int64, error) {
	if c == nil || strings.TrimSpace(c.BaseURL) == "" {
		return nil, 0, domain.NotReached(fmt.Errorf("qits-artifacts is not configured"))
	}
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 2 * time.Minute}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return nil, 0, err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/artifacts/daemons/" + url.PathEscape(daemon) + "/" + url.PathEscape(version)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := client.Do(req)
	if err != nil {
		return nil, 0, domain.NotReached(err)
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		_ = resp.Body.Close()
		return nil, 0, fmt.Errorf("qits-artifacts answered %d for %s@%s: %s", resp.StatusCode, daemon, version, strings.TrimSpace(string(body)))
	}
	return resp.Body, resp.ContentLength, nil
}

// DownloadDaemonSignature fetches the base64-encoded Ed25519 signature for daemon@version.
func (c *ArtifactsClient) DownloadDaemonSignature(ctx context.Context, daemon, version string) (string, error) {
	rc, _, err := c.DownloadDaemon(ctx, daemon+".sig", version)
	if err != nil {
		return "", err
	}
	defer rc.Close()
	raw, err := io.ReadAll(io.LimitReader(rc, 4096))
	if err != nil {
		return "", err
	}
	sig := strings.TrimSpace(string(raw))
	if sig == "" {
		return "", fmt.Errorf("empty signature for %s@%s", daemon, version)
	}
	return sig, nil
}

// EgressClient reads and pushes grant tables to qits-egress-service.
type EgressClient struct {
	BaseURL string // .../egress/api
	Tokens  TokenSource
	HTTP    *http.Client
}

// HeldVersion returns (version, found, err) from GET /egress/api/grant-table.
func (c *EgressClient) HeldVersion(ctx context.Context) (int64, bool, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return 0, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(c.BaseURL, "/")+"/grant-table", nil)
	if err != nil {
		return 0, false, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return 0, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return 0, false, fmt.Errorf("qits-egress GET grant-table answered %d", resp.StatusCode)
	}
	var payload struct {
		Version int64 `json:"version"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&payload); err != nil {
		return 0, false, err
	}
	return payload.Version, true, nil
}

// PutGrantTable pushes raw JSON to PUT /egress/api/grant-table -> (stored, heldNewer, err).
func (c *EgressClient) PutGrantTable(ctx context.Context, tableJSON []byte) (stored bool, heldNewer int64, err error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return false, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, strings.TrimRight(c.BaseURL, "/")+"/grant-table", bytes.NewReader(tableJSON))
	if err != nil {
		return false, 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return false, 0, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNoContent || resp.StatusCode == http.StatusOK {
		return true, 0, nil
	}
	if resp.StatusCode == http.StatusConflict {
		var payload struct {
			Held int64 `json:"held"`
		}
		_ = json.NewDecoder(resp.Body).Decode(&payload)
		return false, payload.Held, nil
	}
	body, _ := io.ReadAll(resp.Body)
	return false, 0, fmt.Errorf("qits-egress PUT grant-table answered %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
}

// PublicCert is a certificate bundle returned by qits-certificates.
type PublicCert struct {
	Serial string
	Names  []string
	Chain  string
	Key    string
	// Temporary is a pair of the platform's own CA, served until Let's Encrypt has issued one. Nobody
	// outside the platform trusts it.
	Temporary bool
}

// CertificatesClient fetches wildcard and per-app own certificates from qits-certificates.
type CertificatesClient struct {
	PublicCertURL string // .../certificates/api/public-certificate
	Tokens        TokenSource
	HTTP          *http.Client
}

func (c *CertificatesClient) ownBaseURL() string {
	u := strings.TrimRight(c.PublicCertURL, "/")
	if strings.HasSuffix(u, "/public-certificate") {
		return strings.TrimSuffix(u, "/public-certificate") + "/own-certificates"
	}
	return u + "/own-certificates"
}

// FetchWildcard calls GET /certificates/api/public-certificate -> (cert, available, err).
func (c *CertificatesClient) FetchWildcard(ctx context.Context) (PublicCert, bool, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return PublicCert{}, false, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.PublicCertURL, nil)
	if err != nil {
		return PublicCert{}, false, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return PublicCert{}, false, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusServiceUnavailable {
		return PublicCert{}, false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return PublicCert{}, false, domain.Answered(resp.StatusCode, fmt.Errorf("qits-certificates answered %d", resp.StatusCode))
	}
	cert, err := decodePublicCert(resp.Body)
	return cert, err == nil, err
}

// OwnCertificateError is an answer of PutOwn that is no certificate.
type OwnCertificateError struct {
	Application string
	Status      int
	Body        string
}

func (e *OwnCertificateError) Error() string {
	return fmt.Sprintf("qits-certificates PUT own-certificates/%s answered %d: %s", e.Application, e.Status, e.Body)
}

// PutOwn calls PUT /certificates/api/own-certificates/{application}.
func (c *CertificatesClient) PutOwn(ctx context.Context, app string, names []string) (PublicCert, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return PublicCert{}, err
	}
	raw, _ := json.Marshal(map[string]any{"names": names})
	target := c.ownBaseURL() + "/" + url.PathEscape(app)
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, target, bytes.NewReader(raw))
	if err != nil {
		return PublicCert{}, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return PublicCert{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(resp.Body)
		return PublicCert{}, domain.Answered(resp.StatusCode, &OwnCertificateError{Application: app, Status: resp.StatusCode, Body: strings.TrimSpace(string(body))})
	}
	return decodePublicCert(resp.Body)
}

// DeleteOwn calls DELETE /certificates/api/own-certificates/{application}.
func (c *CertificatesClient) DeleteOwn(ctx context.Context, app string) error {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return err
	}
	target := c.ownBaseURL() + "/" + url.PathEscape(app)
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, target, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 || resp.StatusCode == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("qits-certificates DELETE own-certificates/%s answered %d", app, resp.StatusCode)
}

// decodePublicCert reads a certificate; one without its serial, chain or key is an error.
func decodePublicCert(r io.Reader) (PublicCert, error) {
	var payload struct {
		Serial      string   `json:"serial"`
		Names       []string `json:"names"`
		Chain       string   `json:"chain"`
		Certificate string   `json:"certificate"`
		Key         string   `json:"key"`
		Temporary   bool     `json:"temporary"`
	}
	if err := json.NewDecoder(r).Decode(&payload); err != nil {
		return PublicCert{}, err
	}
	chain := payload.Chain
	if chain == "" {
		chain = payload.Certificate
	}
	var missing []string
	for _, part := range [][2]string{{"serial", payload.Serial}, {"chain", chain}, {"key", payload.Key}} {
		if strings.TrimSpace(part[1]) == "" {
			missing = append(missing, part[0])
		}
	}
	if len(missing) > 0 {
		return PublicCert{}, fmt.Errorf("qits-certificates answered a certificate without its %s", strings.Join(missing, ", "))
	}
	return PublicCert{
		Serial: payload.Serial,
		Names:  payload.Names,
		Chain:  chain,
		Key:    payload.Key,

		Temporary: payload.Temporary,
	}, nil
}

// ProjectsClient reads projects and manages hold issues in qits-projects-goservice.
type ProjectsClient struct {
	BaseURL string // .../projects/api
	Tokens  TokenSource
	HTTP    *http.Client
}

// ListProjects calls GET /projects/api/projects, which answers every project at once, and gives their
// slugs. An answer without its entries, or with one that has no slug, is an error: callers drop what
// is not listed.
func (c *ProjectsClient) ListProjects(ctx context.Context) ([]string, error) {
	var payload struct {
		Entries []struct {
			Project struct {
				Slug string `json:"slug"`
			} `json:"project"`
		} `json:"entries"`
	}
	status, err := c.get(ctx, "/projects", &payload)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("qits-projects GET /projects answered %d", status)
	}
	if payload.Entries == nil {
		return nil, fmt.Errorf("qits-projects GET /projects answered without its entries")
	}
	out := make([]string, 0, len(payload.Entries))
	for _, e := range payload.Entries {
		if e.Project.Slug == "" {
			return nil, fmt.Errorf("qits-projects GET /projects answered an entry without a slug")
		}
		out = append(out, e.Project.Slug)
	}
	return out, nil
}

// ProjectSlug calls GET /projects/api/projects/{id}, which takes a project's id, slug or name: the
// slug of that project, "" when there is none. A 404 without the refusal's message is no such answer:
// it may come from whatever stands in for a qits-projects that is away.
func (c *ProjectsClient) ProjectSlug(ctx context.Context, named string) (string, error) {
	var payload struct {
		Project struct {
			Slug string `json:"slug"`
		} `json:"project"`
		Message string `json:"message"` // of a refusal
	}
	status, err := c.get(ctx, "/projects/"+url.PathEscape(named), &payload)
	switch {
	case err != nil:
		return "", err
	case status == http.StatusNotFound && payload.Message != "":
		return "", nil
	case status != http.StatusOK:
		return "", fmt.Errorf("qits-projects GET /projects/%s answered %d", named, status)
	case payload.Project.Slug == "":
		return "", fmt.Errorf("qits-projects GET /projects/%s answered without a slug", named)
	}
	return payload.Project.Slug, nil
}

// get reads path into payload and answers its status. A refusal's body is read as far as it is JSON.
func (c *ProjectsClient) get(ctx context.Context, path string, payload any) (int, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(c.BaseURL, "/")+path, nil)
	if err != nil {
		return 0, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, err
	}
	defer resp.Body.Close()
	if err := json.NewDecoder(resp.Body).Decode(payload); err != nil && resp.StatusCode == http.StatusOK {
		return 0, err
	}
	return resp.StatusCode, nil
}

// OpenHoldIssue calls POST /projects/api/work and returns qualifiedId.
func (c *ProjectsClient) OpenHoldIssue(ctx context.Context, projectID, title, description, relatedTo string) (string, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return "", err
	}
	bodyMap := map[string]any{
		"archetype":   "ISSUE",
		"project":     projectID,
		"title":       title,
		"description": description,
	}
	if relatedTo != "" {
		bodyMap["relatedTo"] = relatedTo
	}
	raw, _ := json.Marshal(bodyMap)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, strings.TrimRight(c.BaseURL, "/")+"/work", bytes.NewReader(raw))
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusCreated {
		b, _ := io.ReadAll(resp.Body)
		return "", fmt.Errorf("qits-projects POST /work answered %d: %s", resp.StatusCode, strings.TrimSpace(string(b)))
	}
	var out struct {
		QualifiedID string `json:"qualifiedId"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	return out.QualifiedID, nil
}

// FindOpenIssue is the qualified id of the open issue with that title, "" when there is none. It calls
// GET /projects/api/work.
func (c *ProjectsClient) FindOpenIssue(ctx context.Context, title string) (string, error) {
	var list struct {
		Entities []struct {
			Title       string `json:"title"`
			QualifiedID string `json:"qualifiedId"`
		} `json:"entities"`
	}
	status, err := c.get(ctx, "/work?archetype=ISSUE&status=OPEN", &list)
	if err != nil {
		return "", err
	}
	if status != http.StatusOK {
		return "", fmt.Errorf("qits-projects GET /work answered %d", status)
	}
	for _, i := range list.Entities {
		if i.Title == title {
			return i.QualifiedID, nil
		}
	}
	return "", nil
}

// ResolveHoldIssue calls POST /projects/api/work/{qualifiedId}/status; 404/409 treated as already closed.
func (c *ProjectsClient) ResolveHoldIssue(ctx context.Context, qualifiedID, reason string) error {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return err
	}
	raw, _ := json.Marshal(map[string]string{"target": "RESOLVED", "reason": reason})
	target := strings.TrimRight(c.BaseURL, "/") + "/work/" + url.PathEscape(qualifiedID) + "/status"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, target, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusConflict {
		return nil
	}
	return fmt.Errorf("qits-projects resolve %s answered %d", qualifiedID, resp.StatusCode)
}

// HeldReleaseRequest is the metadata HoldIssues reads from qits-release-service.
type HeldReleaseRequest struct {
	Holder   string
	Reason   string
	WorkItem string
}

// ReleaseClient reads held release requests from qits-release-service.
type ReleaseClient struct {
	BaseURL string // .../release/api
	Tokens  TokenSource
	HTTP    *http.Client
}

// get asks for a release request and answers the status and the body.
func (c *ReleaseClient) get(ctx context.Context, repoID, qualifiedID string) (int, []byte, error) {
	client := c.HTTP
	if client == nil {
		client = &http.Client{Timeout: 5 * time.Second}
	}
	tok, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return 0, nil, err
	}
	target := strings.TrimRight(c.BaseURL, "/") + "/repositories/" + url.PathEscape(repoID) + "/release-requests/" + url.PathEscape(qualifiedID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Authorization", "Bearer "+tok)
	req.Header.Set("Accept", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	return resp.StatusCode, body, err
}

// read reads a release request into answer; false when qits-release answers 404.
func (c *ReleaseClient) read(ctx context.Context, repoID, qualifiedID string, answer any) (bool, error) {
	status, body, err := c.get(ctx, repoID, qualifiedID)
	if err != nil {
		return false, err
	}
	if status == http.StatusNotFound {
		return false, nil
	}
	if status != http.StatusOK {
		return false, fmt.Errorf("qits-release answered %d", status)
	}
	return true, json.Unmarshal(body, answer)
}

// GetReleaseRequest calls GET /release/api/repositories/{repoId}/release-requests/{qualifiedId}.
func (c *ReleaseClient) GetReleaseRequest(ctx context.Context, repoID, qualifiedID string) (HeldReleaseRequest, bool, error) {
	var payload struct {
		Request struct {
			DeployHoldBy     string `json:"deployHoldBy"`
			DeployHoldReason string `json:"deployHoldReason"`
			Sources          []struct {
				Name string `json:"name"`
			} `json:"sources"`
		} `json:"request"`
	}
	if found, err := c.read(ctx, repoID, qualifiedID, &payload); err != nil || !found {
		return HeldReleaseRequest{}, false, err
	}
	workItem := ""
	for _, src := range payload.Request.Sources {
		if workItem = workItemOf(src.Name); workItem != "" {
			break
		}
	}
	return HeldReleaseRequest{
		Holder:   payload.Request.DeployHoldBy,
		Reason:   payload.Request.DeployHoldReason,
		WorkItem: workItem,
	}, true, nil
}

// Automatic reports whether the platform opened a release request by itself and nobody asked for it;
// found is false when qits-release does not know the request.
func (c *ReleaseClient) Automatic(ctx context.Context, repoID, qualifiedID string) (automatic, found bool, err error) {
	var payload struct {
		Request struct {
			Automatic *bool `json:"automatic"`
		} `json:"request"`
	}
	if found, err := c.read(ctx, repoID, qualifiedID, &payload); err != nil || !found {
		return false, false, err
	}
	if payload.Request.Automatic == nil {
		return false, false, fmt.Errorf("qits-release does not say whether %s is automatic", qualifiedID)
	}
	return *payload.Request.Automatic, true, nil
}

// workItemOf is the qualified id a source branch names (ticket/qits-12 is qits-12), or "" for a
// branch that names no work item, such as main, ticket/ or ticket/qits-12/wip.
func workItemOf(branch string) string {
	for _, prefix := range []string{"ticket/", "epic/"} {
		if id, ok := strings.CutPrefix(branch, prefix); ok {
			if id = strings.TrimSpace(id); !strings.Contains(id, "/") {
				return id
			}
		}
	}
	return ""
}

func mintBearer(ctx context.Context, tokens TokenSource) (string, error) {
	if tokens == nil {
		return "", fmt.Errorf("no bearer token source configured")
	}
	tok, err := tokens.Token(ctx)
	if err != nil || strings.TrimSpace(tok) == "" {
		return "", domain.NotReached(fmt.Errorf("could not mint bearer token: %v", err)) // the git host waits for one too
	}
	return tok, nil
}
