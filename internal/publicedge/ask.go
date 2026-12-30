package publicedge

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/hashicorp/yamux"

	"qits.wohlben.eu/qits-deployments-goservice/internal/publicmgmt"
	"qits.wohlben.eu/qits-deployments-goservice/internal/spec"
	"qits.wohlben.eu/qits-integrations-golib/publicclaim"
)

// How long each step of one question may take, and how much the ingress may send in all.
const (
	askWithin  = 15 * time.Second
	dialWithin = 5 * time.Second
	// answerWithin is below the 10 seconds after which an ingress ends, with a line in its log, a
	// session that claims nothing.
	answerWithin = 5 * time.Second
	pingWithin   = 3 * time.Second
	maxAnswer    = 2 << 20
)

// errUnsupported: the ingress is there and says nothing to the question.
var errUnsupported = errors.New("the ingress gives this service no status: it is too old, or its QITS_PUBLIC_STATUS_PRINCIPAL is another application")

type message struct {
	Op     string  `json:"op"`
	Status *status `json:"status,omitempty"`
}

// status is what the ingress says of itself.
type status struct {
	StartedAt time.Time    `json:"startedAt"`
	Paths     []pathStatus `json:"paths"`
	// Conflicts is missing in the answer of an ingress from before qits-5263.
	Conflicts []conflict `json:"conflicts"`
}

// conflict is a path that one service holds and that another one, whose certificate states it too,
// asks for in vain.
type conflict struct {
	Host     string    `json:"host"`
	Path     string    `json:"path"`
	Holder   string    `json:"holder"`
	Claimant string    `json:"claimant"`
	Since    time.Time `json:"since"`
}

// between is c without its time, which another start of the ingress begins again.
func (c conflict) between() conflict {
	c.Since = time.Time{}
	return c
}

type pathStatus struct {
	Host          string     `json:"host"`
	Path          string     `json:"path"`
	Principal     string     `json:"principal"`
	Live          bool       `json:"live"`
	LiveSince     *time.Time `json:"liveSince"`
	Requests      int64      `json:"requests"`
	LastRequestAt *time.Time `json:"lastRequestAt"`
}

// asker asks the ingress the way services register there: TLS with the workload certificate, then
// yamux with this side as the client. It sends no bearer: the ingress is reachable from the internet
// only, and a platform token must not go there.
type asker struct {
	certificate func(*tls.CertificateRequestInfo) (*tls.Certificate, error)
	roots       *x509.CertPool
	address     string        // the tests' ingress, host:8443 without it
	wait        time.Duration // the tests' answerWithin
}

func (a asker) ask(ctx context.Context, host string) (*status, error) {
	ctx, cancel := context.WithTimeout(ctx, askWithin)
	defer cancel()
	address := a.address
	if address == "" {
		address = net.JoinHostPort(host, strconv.Itoa(spec.PublicIngressPort))
	}
	dialCtx, cancelDial := context.WithTimeout(ctx, dialWithin)
	defer cancelDial()
	raw, err := (&tls.Dialer{Config: &tls.Config{
		MinVersion: tls.VersionTLS13, ServerName: host, RootCAs: a.roots,
		GetClientCertificate: a.certificate, NextProtos: []string{publicclaim.IngressALPN},
	}}).DialContext(dialCtx, "tcp", address)
	if err != nil {
		return nil, err
	}
	conn := &limited{Conn: raw, left: maxAnswer}
	defer conn.Close()
	// Whatever yamux waits for, it ends with the connection.
	defer context.AfterFunc(ctx, func() { conn.Close() })()
	if p := raw.(*tls.Conn).ConnectionState().NegotiatedProtocol; p != publicclaim.IngressALPN {
		return nil, fmt.Errorf("%s speaks %q, not %s", address, p, publicclaim.IngressALPN)
	}

	cfg := yamux.DefaultConfig()
	cfg.LogOutput, cfg.EnableKeepAlive, cfg.ConnectionWriteTimeout = io.Discard, false, pingWithin
	session, err := yamux.Client(conn, cfg)
	if err != nil {
		return nil, err
	}
	defer session.Close()
	control, err := session.OpenStream()
	if err != nil {
		return nil, conn.because(err)
	}
	wait := a.wait
	if wait == 0 {
		wait = answerWithin
	}
	_ = control.SetDeadline(time.Now().Add(wait))
	if _, err := io.WriteString(control, `{"op":"status"}`+"\n"); err != nil {
		return nil, conn.because(err)
	}
	for in := bufio.NewReader(control); ; {
		line, err := in.ReadBytes('\n')
		if errors.Is(err, yamux.ErrTimeout) {
			// An ingress that answers a ping has read the question too.
			if _, err := session.Ping(); err != nil {
				return nil, fmt.Errorf("no answer within %s", wait)
			}
			return nil, errUnsupported
		}
		if err != nil {
			return nil, conn.because(err)
		}
		var m message
		if err := json.Unmarshal(line, &m); err != nil {
			return nil, fmt.Errorf("the answer cannot be read: %w", err)
		}
		if m.Op != "status" {
			continue // goaway, when the ingress stops
		}
		if m.Status == nil || m.Status.StartedAt.IsZero() {
			return nil, errors.New("the answer has no status")
		}
		return m.Status, nil
	}
}

// limited ends the connection after left bytes, and keeps why it ended: yamux says only that it did.
type limited struct {
	net.Conn
	mu   sync.Mutex
	left int
	err  error
}

func (l *limited) Read(p []byte) (int, error) {
	n, err := l.Conn.Read(p)
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.left -= n; l.left < 0 {
		n, err = 0, fmt.Errorf("the ingress sent more than %d bytes", maxAnswer)
	}
	if err != nil && l.err == nil {
		l.err = err
	}
	return n, err
}

func (l *limited) because(err error) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.err != nil {
		return fmt.Errorf("the ingress ended the session: %w", l.err)
	}
	return err
}

// AskAtAddress queries a specific ingress address (ip:port) over ALPN public-ingress/1 using
// serverName for TLS SNI, returning its routing status snapshot (used during public-ingress moves).
func (s *Service) AskAtAddress(ctx context.Context, address, serverName string) (publicmgmt.RegisterStatus, error) {
	if s == nil || s.Certificate == nil {
		return publicmgmt.RegisterStatus{}, errors.New("workload certificate is not configured for public-ingress status query")
	}
	st, err := (asker{
		certificate: s.Certificate.GetClientCertificate,
		address:     address,
	}).ask(ctx, serverName)
	if err != nil {
		return publicmgmt.RegisterStatus{}, err
	}
	out := publicmgmt.RegisterStatus{
		StartedAt: st.StartedAt,
		Paths:     make([]publicmgmt.PathStatus, 0, len(st.Paths)),
		Conflicts: make([]publicmgmt.ConflictStatus, 0, len(st.Conflicts)),
	}
	for _, p := range st.Paths {
		ps := publicmgmt.PathStatus{
			Host:      p.Host,
			Path:      p.Path,
			Principal: p.Principal,
			Live:      p.Live,
			Requests:  p.Requests,
		}
		if p.LiveSince != nil {
			ps.LiveSince = *p.LiveSince
		}
		if p.LastRequestAt != nil {
			ps.LastRequestAt = *p.LastRequestAt
		}
		out.Paths = append(out.Paths, ps)
	}
	for _, c := range st.Conflicts {
		out.Conflicts = append(out.Conflicts, publicmgmt.ConflictStatus{
			Host: c.Host, Path: c.Path, Holder: c.Holder, Claimant: c.Claimant, Since: c.Since,
		})
	}
	return out, nil
}
