// Package peers holds the outbound HTTP clients for qits-deployments-goservice's peer services
// plus the EdgeBreakGlass internal fallback matching qits-deployments-service.
package peers

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
)

// TokenSource mints Bearer tokens for machine-to-machine peer calls.
type TokenSource interface {
	Token(ctx context.Context) (string, error)
}

// BreakGlass wraps an http.Client and falls back once to http://<env>-<app>:8080 when the edge
// fails with a connection-class error or 502/503/504 (epic qits-428 E3).
type BreakGlass struct {
	Client      *http.Client
	Environment string
	Application string
	Log         *slog.Logger
}

// Do sends req to its configured URL and, on edge unavailability, retries once against the
// internal overlay wire alias http://<env>-<app>:8080 preserving method, path, query, headers, body.
func (b BreakGlass) Do(req *http.Request) (*http.Response, error) {
	client := b.Client
	if client == nil {
		client = http.DefaultClient
	}
	var bodyBytes []byte
	if req.Body != nil && req.Body != http.NoBody {
		var err error
		bodyBytes, err = io.ReadAll(req.Body)
		req.Body.Close()
		if err != nil {
			return nil, err
		}
		req.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	}

	resp, err := client.Do(req)
	fallbackHost := b.internalHost()
	if fallbackHost == "" || strings.EqualFold(req.URL.Host, fallbackHost) {
		return resp, err
	}

	useFallback := false
	reason := ""
	if err != nil {
		if isConnectionClassError(err) {
			useFallback = true
			reason = err.Error()
		}
	} else if resp.StatusCode == http.StatusBadGateway || resp.StatusCode == http.StatusServiceUnavailable || resp.StatusCode == http.StatusGatewayTimeout {
		useFallback = true
		reason = resp.Status
		io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
	}
	if !useFallback {
		return resp, err
	}

	if b.Log != nil {
		b.Log.Warn("edge unavailable; using internal address", "application", b.Application, "fallback", fallbackHost, "reason", reason)
	}
	altURL := *req.URL
	altURL.Scheme = "http"
	altURL.Host = fallbackHost
	var altBody io.Reader
	if len(bodyBytes) > 0 {
		altBody = bytes.NewReader(bodyBytes)
	}
	altReq, err := http.NewRequestWithContext(req.Context(), req.Method, altURL.String(), altBody)
	if err != nil {
		return nil, err
	}
	altReq.Header = req.Header.Clone()
	return client.Do(altReq)
}

func (b BreakGlass) internalHost() string {
	env := strings.TrimSpace(b.Environment)
	app := strings.TrimSpace(b.Application)
	if env == "" || app == "" {
		return ""
	}
	return domain.WireAlias(env, app) + ":8080"
}

func isConnectionClassError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return false
	}
	var netErr net.Error
	if errors.As(err, &netErr) && netErr.Timeout() {
		// Post-send read timeout is not retried via break-glass; connect/dial errors are.
		msg := strings.ToLower(err.Error())
		if !strings.Contains(msg, "dial") && !strings.Contains(msg, "handshake") {
			return false
		}
	}
	var opErr *net.OpError
	if errors.As(err, &opErr) {
		return opErr.Op == "dial" || opErr.Op == "read"
	}
	var dnsErr *net.DNSError
	if errors.As(err, &dnsErr) {
		return true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return true
	}
	var urlErr *url.Error
	if errors.As(err, &urlErr) {
		return isConnectionClassError(urlErr.Err)
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "connection refused") ||
		strings.Contains(msg, "connection reset") ||
		strings.Contains(msg, "tls") ||
		strings.Contains(msg, "eof") ||
		strings.Contains(msg, "no such host")
}
