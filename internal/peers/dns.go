package peers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/httpx"
)

// DNSClient reads what qits-dns answers for the names of a service (qits-5939).
type DNSClient struct {
	BaseURL string // https://dns.qits.<domain>/dns/api
	Tokens  httpx.TokenSource
	HTTP    *http.Client
}

// DNSRecord is a name with its answers: in the public zone, to devices in the tunnel, and in the overlay network.
type DNSRecord struct {
	FQDN        string `json:"fqdn"`
	Environment string `json:"environment"`
	Application string `json:"application"`
	Target      string `json:"target"`
	Answers     struct {
		Zone    string `json:"zone"`
		Tunnel  string `json:"tunnel"`
		Overlay string `json:"overlay"`
	} `json:"answers"`
}

// Everywhere reports whether the name leads to that address, and to no other, whoever asks.
func (r DNSRecord) Everywhere(address string) bool {
	only := func(answer string) bool {
		list, is := strings.CutPrefix(answer, "A ")
		return is && !slices.ContainsFunc(strings.Split(list, ","), func(a string) bool { return strings.TrimSpace(a) != address })
	}
	return address != "" && only(r.Answers.Zone) && only(r.Answers.Tunnel) && only(r.Answers.Overlay)
}

// PointsToPublic reports whether a public-host DNS record leads to targetCNAME or address in the
// public zone (and in tunnel/overlay when present).
func (r DNSRecord) PointsToPublic(targetCNAME, address string) bool {
	matches := func(answer string) bool {
		answer = strings.TrimSpace(answer)
		if targetCNAME != "" {
			if cname, ok := strings.CutPrefix(answer, "CNAME "); ok {
				return strings.EqualFold(strings.TrimSuffix(strings.TrimSpace(cname), "."), strings.TrimSuffix(targetCNAME, "."))
			}
		}
		if address != "" {
			if list, ok := strings.CutPrefix(answer, "A "); ok {
				parts := strings.Split(list, ",")
				return len(parts) > 0 && !slices.ContainsFunc(parts, func(a string) bool { return strings.TrimSpace(a) != address })
			}
		}
		return false
	}
	if !matches(r.Answers.Zone) {
		return false
	}
	if r.Answers.Tunnel != "" && !matches(r.Answers.Tunnel) {
		return false
	}
	if r.Answers.Overlay != "" && !matches(r.Answers.Overlay) {
		return false
	}
	return true
}

// String is the answers as a refusal has them.
func (r DNSRecord) String() string {
	return fmt.Sprintf("%s has %q in the zone, %q in the tunnel and %q in the overlay", r.FQDN, r.Answers.Zone, r.Answers.Tunnel, r.Answers.Overlay)
}

// Records are the names of an application that lead to its service. Any error says nothing about them.
func (c *DNSClient) Records(ctx context.Context, application, environment string) ([]DNSRecord, error) {
	out, err := c.records(ctx, application)
	if err != nil {
		return nil, domain.NotReached(fmt.Errorf("qits-dns did not say which address %s has: %w", application, err))
	}
	return slices.DeleteFunc(out, func(r DNSRecord) bool {
		return r.Target != "service" || r.Application != application || r.Environment != environment
	}), nil
}

// AllRecords returns all DNS records known to qits-dns.
func (c *DNSClient) AllRecords(ctx context.Context) ([]DNSRecord, error) {
	out, err := c.records(ctx, "")
	if err != nil {
		return nil, domain.NotReached(fmt.Errorf("qits-dns did not list records: %w", err))
	}
	return out, nil
}

func (c *DNSClient) records(ctx context.Context, application string) (out []DNSRecord, _ error) {
	if c == nil || c.BaseURL == "" {
		return nil, errors.New("this deployer has no address of qits-dns")
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	token, err := mintBearer(ctx, c.Tokens)
	if err != nil {
		return nil, err
	}
	u := strings.TrimRight(c.BaseURL, "/") + "/records"
	if application != "" {
		u += "?application=" + url.QueryEscape(application)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	client := c.HTTP
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK { // 503 until it has read its events once
		return nil, fmt.Errorf("it answered %d", resp.StatusCode)
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, err
	}
	if out == nil {
		return nil, errors.New("it answered no list")
	}
	return out, nil
}
