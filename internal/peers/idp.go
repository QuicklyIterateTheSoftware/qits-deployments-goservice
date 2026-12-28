package peers

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/publicgrant"
)

var validClientID = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,127}$`)

// IdpServiceClient manages service clients via qits-idp's Basic-auth API matching HttpIdpClientProvisioner.
type IdpServiceClient struct {
	BaseURL      string // e.g. https://idp.qits.<domain>/idp/api/service-clients
	ClientID     string
	ClientSecret string
	Environment  string
	Attempts     int
	Pause        time.Duration
	HTTP         *http.Client
	Log          *slog.Logger
}

func (c *IdpServiceClient) httpClient() *http.Client {
	if c.HTTP != nil {
		return c.HTTP
	}
	return &http.Client{Timeout: 5 * time.Second}
}

func (c *IdpServiceClient) basicAuth() (string, error) {
	if strings.TrimSpace(c.ClientID) == "" || strings.TrimSpace(c.ClientSecret) == "" {
		return "", fmt.Errorf("idp basic credentials are not configured")
	}
	return "Basic " + base64.StdEncoding.EncodeToString([]byte(c.ClientID+":"+c.ClientSecret)), nil
}

func (c *IdpServiceClient) doWithRetry(ctx context.Context, method, path string, body []byte) (int, []byte, error) {
	authHeader, err := c.basicAuth()
	if err != nil {
		return 0, nil, err
	}
	attempts := c.Attempts
	if attempts <= 0 {
		attempts = 2
	}
	pause := c.Pause
	if pause <= 0 {
		pause = time.Second
	}
	target := strings.TrimRight(c.BaseURL, "/") + path
	bg := BreakGlass{
		Client:      c.httpClient(),
		Environment: c.Environment,
		Application: "qits-idp",
		Log:         c.Log,
	}

	var lastErr error
	var lastStatus int
	var lastBody []byte
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-ctx.Done():
				return 0, nil, ctx.Err()
			case <-time.After(pause):
			}
		}
		var r io.Reader
		if body != nil {
			r = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, r)
		if err != nil {
			return 0, nil, err
		}
		req.Header.Set("Authorization", authHeader)
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Accept", "application/json")

		resp, err := bg.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		raw, readErr := io.ReadAll(resp.Body)
		resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			continue
		}
		lastStatus, lastBody, lastErr = resp.StatusCode, raw, nil
		if resp.StatusCode < 500 {
			return resp.StatusCode, raw, nil
		}
	}
	if lastErr != nil {
		return 0, nil, lastErr
	}
	return lastStatus, lastBody, nil
}

// Exists checks GET /idp/api/service-clients/{clientId}; true iff 200 and source in {"database","both"}.
func (c *IdpServiceClient) Exists(ctx context.Context, clientID string) (bool, error) {
	if !validClientID.MatchString(clientID) {
		return false, fmt.Errorf("invalid idp clientId %q", clientID)
	}
	status, body, err := c.doWithRetry(ctx, http.MethodGet, "/"+url.PathEscape(clientID), nil)
	if err != nil {
		return false, err
	}
	if status == http.StatusNotFound {
		return false, nil
	}
	if status != http.StatusOK {
		return false, domain.Answered(status, fmt.Errorf("qits-idp GET service client %s answered %d", clientID, status))
	}
	var payload struct {
		Source string `json:"source"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return false, err
	}
	return payload.Source == "database" || payload.Source == "both", nil
}

// Create calls POST /idp/api/service-clients -> (secret, conflict, err).
func (c *IdpServiceClient) Create(ctx context.Context, clientID string) (secret string, conflict bool, err error) {
	if !validClientID.MatchString(clientID) {
		return "", false, fmt.Errorf("invalid idp clientId %q", clientID)
	}
	rawReq, _ := json.Marshal(map[string]string{"clientId": clientID})
	status, body, err := c.doWithRetry(ctx, http.MethodPost, "", rawReq)
	if err != nil {
		return "", false, err
	}
	if status == http.StatusConflict {
		return "", true, nil
	}
	if status != http.StatusCreated {
		return "", false, domain.Answered(status, fmt.Errorf("qits-idp create service client %s answered %d", clientID, status))
	}
	sec, err := parseSecret(body)
	if err != nil {
		return "", false, err
	}
	return sec, false, nil
}

// Rotate calls POST /idp/api/service-clients/{clientId}/secret -> (secret, found, err).
func (c *IdpServiceClient) Rotate(ctx context.Context, clientID string) (secret string, found bool, err error) {
	if !validClientID.MatchString(clientID) {
		return "", false, fmt.Errorf("invalid idp clientId %q", clientID)
	}
	status, body, err := c.doWithRetry(ctx, http.MethodPost, "/"+url.PathEscape(clientID)+"/secret", []byte{})
	if err != nil {
		return "", false, err
	}
	if status == http.StatusNotFound {
		return "", false, nil
	}
	if status != http.StatusOK {
		return "", false, domain.Answered(status, fmt.Errorf("qits-idp rotate service client %s answered %d", clientID, status))
	}
	sec, err := parseSecret(body)
	if err != nil {
		return "", false, err
	}
	return sec, true, nil
}

// Delete calls DELETE /idp/api/service-clients/{clientId}; 2xx and 404 both succeed.
func (c *IdpServiceClient) Delete(ctx context.Context, clientID string) error {
	if !validClientID.MatchString(clientID) {
		return fmt.Errorf("invalid idp clientId %q", clientID)
	}
	status, _, err := c.doWithRetry(ctx, http.MethodDelete, "/"+url.PathEscape(clientID), nil)
	if err != nil {
		return err
	}
	if (status >= 200 && status < 300) || status == http.StatusNotFound {
		return nil
	}
	return fmt.Errorf("qits-idp delete service client %s answered %d", clientID, status)
}

// ErrNoPublicEndpoints: qits-idp has the client, but not yet the route that takes what it may publish.
var ErrNoPublicEndpoints = errors.New("qits-idp is too old to state what a service may publish")

// PutPublicEndpoints calls PUT /idp/api/service-clients/{clientId}/public-endpoints: from then on the
// client's bearer states grant, one without paths nothing.
func (c *IdpServiceClient) PutPublicEndpoints(ctx context.Context, clientID string, grant publicgrant.Grant) error {
	if !validClientID.MatchString(clientID) {
		return fmt.Errorf("invalid idp clientId %q", clientID)
	}
	body, err := grant.Encode()
	if err != nil {
		return err
	}
	return c.state(ctx, clientID, "public-endpoints", body, ErrNoPublicEndpoints)
}

// ErrNoServiceProject: qits-idp has the client, but not yet the route that takes its project.
var ErrNoServiceProject = errors.New("qits-idp is too old to state the project of a service")

// PutServiceProject calls PUT /idp/api/service-clients/{clientId}/service-project: from then on the
// client's bearer names project, a slug, as the one its service belongs to (qits-5401).
func (c *IdpServiceClient) PutServiceProject(ctx context.Context, clientID, project string) error {
	if !validClientID.MatchString(clientID) {
		return fmt.Errorf("invalid idp clientId %q", clientID)
	}
	body, err := json.Marshal(map[string]string{"project": project})
	if err != nil {
		return err
	}
	return c.state(ctx, clientID, "service-project", body, ErrNoServiceProject)
}

// state puts what is stated of a client; tooOld is the answer of an idp that has the client, not the route.
func (c *IdpServiceClient) state(ctx context.Context, clientID, route string, body []byte, tooOld error) error {
	status, _, err := c.doWithRetry(ctx, http.MethodPut, "/"+url.PathEscape(clientID)+"/"+route, body)
	if err != nil {
		return err
	}
	switch status {
	case http.StatusOK:
		return nil
	case http.StatusNotFound, http.StatusMethodNotAllowed:
		// The client is missing, or the route is.
		exists, err := c.Exists(ctx, clientID)
		if err != nil {
			return err
		}
		if exists {
			return tooOld
		}
		return fmt.Errorf("qits-idp has no service client %s", clientID)
	}
	return domain.Answered(status, fmt.Errorf("qits-idp %s of service client %s answered %d", strings.ReplaceAll(route, "-", " "), clientID, status))
}

// Statement is what a client's bearer states of its service. What it does not state, or what the idp
// cannot say, is empty.
type Statement struct {
	PublicEndpoints publicgrant.Grant
	Project         string
}

// Statements calls GET /idp/api/service-clients: what each client's bearer states, by client id.
func (c *IdpServiceClient) Statements(ctx context.Context) (map[string]Statement, error) {
	status, body, err := c.doWithRetry(ctx, http.MethodGet, "", nil)
	if err != nil {
		return nil, err
	}
	if status != http.StatusOK {
		return nil, fmt.Errorf("qits-idp list service clients answered %d", status)
	}
	var views []struct {
		ClientID        string             `json:"clientId"`
		PublicEndpoints *publicgrant.Grant `json:"publicEndpoints"`
		ServiceProject  string             `json:"serviceProject"`
	}
	if err := json.Unmarshal(body, &views); err != nil {
		return nil, err
	}
	out := make(map[string]Statement, len(views))
	for _, v := range views {
		s := Statement{Project: v.ServiceProject}
		if v.PublicEndpoints != nil {
			s.PublicEndpoints = *v.PublicEndpoints
		}
		out[v.ClientID] = s
	}
	return out, nil
}

func parseSecret(body []byte) (string, error) {
	var payload struct {
		Secret string `json:"secret"`
	}
	if err := json.Unmarshal(body, &payload); err != nil {
		return "", err
	}
	if payload.Secret == "" || len(payload.Secret) > 128 {
		return "", fmt.Errorf("idp returned invalid secret length")
	}
	for _, r := range payload.Secret {
		if r < 0x20 || r == 0x7f {
			return "", fmt.Errorf("idp returned control character in secret")
		}
	}
	return payload.Secret, nil
}
