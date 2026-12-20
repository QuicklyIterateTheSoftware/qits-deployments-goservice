package peers

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"time"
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
		return false, fmt.Errorf("qits-idp GET service client %s answered %d", clientID, status)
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
		return "", false, fmt.Errorf("qits-idp create service client %s answered %d", clientID, status)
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
		return "", false, fmt.Errorf("qits-idp rotate service client %s answered %d", clientID, status)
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
