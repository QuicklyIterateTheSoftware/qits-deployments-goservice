// Package publicmgmt is the deployer's mTLS management client for standalone
// public-endpoint nodes speaking ALPN public-ingress-mgmt/1 on port 8443
// (public-154 / qits-5995).
package publicmgmt

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// ALPN is the TLS application protocol for platform-initiated management.
const ALPN = "public-ingress-mgmt/1"

// DefaultPort is the default management port on a public-endpoint node.
const DefaultPort = 8443

const (
	defaultDialTimeout    = 10 * time.Second
	defaultRequestTimeout = 15 * time.Second
	defaultBinaryTimeout  = 2 * time.Minute
	maxResponseBytes      = 4 << 20
)

// EnrollResponse is returned by POST /mgmt/enroll on public-ingress.
type EnrollResponse struct {
	CertDER         string `json:"certDer"`
	CertFingerprint string `json:"certFingerprint"`
	HMAC            string `json:"hmac"`
	Version         string `json:"version"`
}

// CertSummary describes the public TLS certificate currently loaded by public-ingress.
type CertSummary struct {
	Present   bool     `json:"present"`
	Serial    string   `json:"serial,omitempty"`
	Subject   string   `json:"subject,omitempty"`
	NotBefore string   `json:"notBefore,omitempty"`
	NotAfter  string   `json:"notAfter,omitempty"`
	Hosts     []string `json:"hosts,omitempty"`
}

// TrustAnchorsSummary describes the trust anchor bundle currently loaded by public-ingress.
type TrustAnchorsSummary struct {
	Present bool   `json:"present"`
	SHA256  string `json:"sha256,omitempty"`
}

// PathStatus matches public-ingress register.PathStatus.
type PathStatus struct {
	Host          string    `json:"host"`
	Path          string    `json:"path"`
	Principal     string    `json:"principal"`
	Source        string    `json:"source,omitempty"`
	Live          bool      `json:"live"`
	Remembered    bool      `json:"remembered,omitempty"`
	LiveSince     time.Time `json:"liveSince,omitzero"`
	Sessions      int       `json:"sessions,omitempty"`
	Requests      int64     `json:"requests,omitempty"`
	LastRequestAt time.Time `json:"lastRequestAt,omitzero"`
}

// ConflictStatus matches public-ingress register.ConflictStatus.
type ConflictStatus struct {
	Host     string    `json:"host"`
	Path     string    `json:"path"`
	Holder   string    `json:"holder"`
	Claimant string    `json:"claimant"`
	Since    time.Time `json:"since"`
}

// RegisterStatus matches public-ingress register.Status.
type RegisterStatus struct {
	StartedAt time.Time        `json:"startedAt"`
	Now       time.Time        `json:"now"`
	Paths     []PathStatus     `json:"paths"`
	Conflicts []ConflictStatus `json:"conflicts"`
}

// StatusResponse is returned by GET /mgmt/status.
type StatusResponse struct {
	Version       string              `json:"version"`
	Arch          string              `json:"arch"`
	BinarySHA256  string              `json:"binarySha256"`
	Certificate   CertSummary         `json:"certificate"`
	TrustAnchors  TrustAnchorsSummary `json:"trustAnchors"`
	EgressLocked  bool                `json:"egressLocked"`
	Enrolled      bool                `json:"enrolled"`
	UptimeSeconds int64               `json:"uptimeSeconds"`
	Status        RegisterStatus      `json:"status"`
}

// BinaryResponse is returned by PUT /mgmt/binary.
type BinaryResponse struct {
	Version string `json:"version"`
	Arch    string `json:"arch"`
	SHA256  string `json:"sha256"`
}

// APIError is a non-2xx HTTP response returned by public-ingress management API.
type APIError struct {
	Status  int
	Message string
}

func (e *APIError) Error() string {
	if e.Message != "" {
		return fmt.Sprintf("public-ingress mgmt answered %d: %s", e.Status, e.Message)
	}
	return fmt.Sprintf("public-ingress mgmt answered %d", e.Status)
}

// Address builds host:port for a public-endpoint management connection.
func Address(host string, port int) string {
	if port <= 0 {
		port = DefaultPort
	}
	return net.JoinHostPort(strings.TrimSpace(host), strconv.Itoa(port))
}

// Client speaks public-ingress-mgmt/1 over mTLS to standalone public-endpoint nodes.
type Client struct {
	// Certificate returns qits-deployments's workload certificate (application:qits-deployments-goservice).
	Certificate    func(*tls.CertificateRequestInfo) (*tls.Certificate, error)
	DialTimeout    time.Duration
	RequestTimeout time.Duration
	BinaryTimeout  time.Duration
}

func (c *Client) dialTimeout() time.Duration {
	if c.DialTimeout > 0 {
		return c.DialTimeout
	}
	return defaultDialTimeout
}

func (c *Client) requestTimeout() time.Duration {
	if c.RequestTimeout > 0 {
		return c.RequestTimeout
	}
	return defaultRequestTimeout
}

func (c *Client) binaryTimeout() time.Duration {
	if c.BinaryTimeout > 0 {
		return c.BinaryTimeout
	}
	return defaultBinaryTimeout
}

// dialTLS opens a TLS 1.3 connection with ALPN public-ingress-mgmt/1 and client workload cert.
// If pinnedFingerprint is non-empty, the server leaf certificate SHA-256 must match it.
// If onPeerDER is non-nil, it is called with the verified leaf certificate DER bytes.
func (c *Client) dialTLS(ctx context.Context, address, pinnedFingerprint string, onPeerDER func([]byte)) (*tls.Conn, error) {
	if c == nil || c.Certificate == nil {
		return nil, errors.New("publicmgmt: workload client certificate is not configured")
	}
	wantFP := strings.ToLower(strings.TrimSpace(pinnedFingerprint))
	dialCtx, cancel := context.WithTimeout(ctx, c.dialTimeout())
	defer cancel()

	var peerDER []byte
	cfg := &tls.Config{
		MinVersion:           tls.VersionTLS13,
		NextProtos:           []string{ALPN},
		GetClientCertificate: c.Certificate,
		// mgmt-host.crt is machine-local self-signed; identity is verified strictly via
		// SHA-256 fingerprint pinning (or HMAC-SHA256 enrollment proof bound to peerDER).
		InsecureSkipVerify: true, //nolint:gosec
		VerifyPeerCertificate: func(rawCerts [][]byte, _ [][]*x509.Certificate) error {
			if len(rawCerts) == 0 || len(rawCerts[0]) == 0 {
				return errors.New("publicmgmt: server presented no certificate")
			}
			der := rawCerts[0]
			if wantFP != "" {
				sum := sha256.Sum256(der)
				gotFP := hex.EncodeToString(sum[:])
				if subtle.ConstantTimeCompare([]byte(gotFP), []byte(wantFP)) != 1 {
					return fmt.Errorf("publicmgmt: server certificate fingerprint %s does not match pinned %s", gotFP, wantFP)
				}
			}
			peerDER = append([]byte(nil), der...)
			return nil
		},
	}

	rawConn, err := (&tls.Dialer{
		NetDialer: &net.Dialer{Timeout: c.dialTimeout()},
		Config:    cfg,
	}).DialContext(dialCtx, "tcp", address)
	if err != nil {
		return nil, err
	}
	tlsConn := rawConn.(*tls.Conn)
	state := tlsConn.ConnectionState()
	if state.NegotiatedProtocol != ALPN {
		_ = tlsConn.Close()
		return nil, fmt.Errorf("publicmgmt: %s negotiated protocol %q, want %s", address, state.NegotiatedProtocol, ALPN)
	}
	if len(peerDER) == 0 {
		_ = tlsConn.Close()
		return nil, errors.New("publicmgmt: server presented no leaf certificate")
	}
	if onPeerDER != nil {
		onPeerDER(peerDER)
	}
	return tlsConn, nil
}

func (c *Client) httpClient(address, pinnedFingerprint string, timeout time.Duration, onPeerDER func([]byte)) *http.Client {
	transport := &http.Transport{
		DialTLSContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return c.dialTLS(ctx, address, pinnedFingerprint, onPeerDER)
		},
		ForceAttemptHTTP2: false,
		TLSNextProto:      make(map[string]func(string, *tls.Conn) http.RoundTripper),
		DisableKeepAlives: true,
	}
	return &http.Client{Transport: transport, Timeout: timeout}
}

func (c *Client) doJSON(ctx context.Context, address, pinnedFingerprint, method, path string, in, out any, wantStatus int, onPeerDER func([]byte)) error {
	reqCtx, cancel := context.WithTimeout(ctx, c.requestTimeout())
	defer cancel()

	var body io.Reader
	if in != nil {
		raw, err := json.Marshal(in)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(reqCtx, method, "https://"+address+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	if in != nil {
		req.Header.Set("Content-Type", "application/json")
	}

	resp, err := c.httpClient(address, pinnedFingerprint, c.requestTimeout(), onPeerDER).Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return fmt.Errorf("publicmgmt: read %s %s response: %w", method, path, err)
	}
	if resp.StatusCode != wantStatus {
		return parseAPIError(resp.StatusCode, raw)
	}
	if out != nil && len(raw) > 0 {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("publicmgmt: decode %s %s response: %w", method, path, err)
		}
	}
	return nil
}

func parseAPIError(status int, raw []byte) error {
	var body struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(raw, &body) == nil && body.Error != "" {
		return &APIError{Status: status, Message: body.Error}
	}
	return &APIError{Status: status, Message: strings.TrimSpace(string(raw))}
}

// Enroll calls POST /mgmt/enroll on an unpinned public-endpoint node and verifies that the
// returned certDer and certFingerprint match the TLS server certificate presented on the
// connection itself (preventing MITM on first dial).
func (c *Client) Enroll(ctx context.Context, address string) (EnrollResponse, error) {
	var peerDER []byte
	var resp EnrollResponse
	err := c.doJSON(ctx, address, "", http.MethodPost, "/mgmt/enroll", nil, &resp, http.StatusOK, func(der []byte) {
		peerDER = der
	})
	if err != nil {
		return EnrollResponse{}, err
	}
	if len(peerDER) == 0 {
		return EnrollResponse{}, errors.New("publicmgmt: enrollment connection did not capture peer certificate")
	}
	claimedDER, err := base64.StdEncoding.DecodeString(strings.TrimSpace(resp.CertDER))
	if err != nil {
		return EnrollResponse{}, fmt.Errorf("publicmgmt: invalid certDer in enroll response: %w", err)
	}
	if !bytes.Equal(claimedDER, peerDER) {
		return EnrollResponse{}, errors.New("publicmgmt: enroll certDer does not match TLS server certificate")
	}
	sum := sha256.Sum256(peerDER)
	peerFP := hex.EncodeToString(sum[:])
	if !strings.EqualFold(strings.TrimSpace(resp.CertFingerprint), peerFP) {
		return EnrollResponse{}, fmt.Errorf("publicmgmt: enroll certFingerprint %q does not match TLS certificate %s", resp.CertFingerprint, peerFP)
	}
	resp.CertFingerprint = peerFP
	return resp, nil
}

// ConfirmEnroll calls DELETE /mgmt/enroll over a pinned connection so the endpoint removes its
// one-time enroll.secret file after nodes-control has pinned its certificate.
func (c *Client) ConfirmEnroll(ctx context.Context, address, pinnedFingerprint string) error {
	if strings.TrimSpace(pinnedFingerprint) == "" {
		return errors.New("publicmgmt: pinned fingerprint is required")
	}
	return c.doJSON(ctx, address, pinnedFingerprint, http.MethodDelete, "/mgmt/enroll", nil, nil, http.StatusNoContent, nil)
}

// Status calls GET /mgmt/status over a pinned mTLS management connection.
func (c *Client) Status(ctx context.Context, address, pinnedFingerprint string) (StatusResponse, error) {
	if strings.TrimSpace(pinnedFingerprint) == "" {
		return StatusResponse{}, errors.New("publicmgmt: pinned fingerprint is required")
	}
	var out StatusResponse
	err := c.doJSON(ctx, address, pinnedFingerprint, http.MethodGet, "/mgmt/status", nil, &out, http.StatusOK, nil)
	return out, err
}

// PutCertificate pushes a *.public.<domain> certificate and private key via PUT /mgmt/certificate.
func (c *Client) PutCertificate(ctx context.Context, address, pinnedFingerprint, certPEM, keyPEM string) (CertSummary, error) {
	if strings.TrimSpace(pinnedFingerprint) == "" {
		return CertSummary{}, errors.New("publicmgmt: pinned fingerprint is required")
	}
	var out CertSummary
	body := map[string]string{"certPem": certPEM, "keyPem": keyPEM}
	err := c.doJSON(ctx, address, pinnedFingerprint, http.MethodPut, "/mgmt/certificate", body, &out, http.StatusOK, nil)
	return out, err
}

// PutTrustAnchors pushes QITS_TRUST_ANCHORS via PUT /mgmt/trust-anchors and returns its SHA-256 hex digest.
func (c *Client) PutTrustAnchors(ctx context.Context, address, pinnedFingerprint, anchorsPEM string) (string, error) {
	if strings.TrimSpace(pinnedFingerprint) == "" {
		return "", errors.New("publicmgmt: pinned fingerprint is required")
	}
	var out struct {
		SHA256 string `json:"sha256"`
	}
	body := map[string]string{"anchorsPem": anchorsPEM}
	if err := c.doJSON(ctx, address, pinnedFingerprint, http.MethodPut, "/mgmt/trust-anchors", body, &out, http.StatusOK, nil); err != nil {
		return "", err
	}
	return out.SHA256, nil
}

// PutBinary streams a signed public-ingress binary via PUT /mgmt/binary.
func (c *Client) PutBinary(ctx context.Context, address, pinnedFingerprint, version, arch, signatureB64 string, binary io.Reader, contentLength int64) (BinaryResponse, error) {
	if strings.TrimSpace(pinnedFingerprint) == "" {
		return BinaryResponse{}, errors.New("publicmgmt: pinned fingerprint is required")
	}
	reqCtx, cancel := context.WithTimeout(ctx, c.binaryTimeout())
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPut, "https://"+address+"/mgmt/binary", binary)
	if err != nil {
		return BinaryResponse{}, err
	}
	if contentLength >= 0 {
		req.ContentLength = contentLength
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Qits-Version", strings.TrimSpace(version))
	req.Header.Set("X-Qits-Arch", strings.TrimSpace(arch))
	req.Header.Set("X-Qits-Signature", strings.TrimSpace(signatureB64))

	resp, err := c.httpClient(address, pinnedFingerprint, c.binaryTimeout(), nil).Do(req)
	if err != nil {
		return BinaryResponse{}, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return BinaryResponse{}, fmt.Errorf("publicmgmt: read PUT /mgmt/binary response: %w", err)
	}
	if resp.StatusCode != http.StatusAccepted {
		return BinaryResponse{}, parseAPIError(resp.StatusCode, raw)
	}
	var out BinaryResponse
	if err := json.Unmarshal(raw, &out); err != nil {
		return BinaryResponse{}, fmt.Errorf("publicmgmt: decode PUT /mgmt/binary response: %w", err)
	}
	return out, nil
}
