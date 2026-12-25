package peers

// What a held deployment can wait for (qits-5209): a release request of any project, and a toggle.

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"net/http"

	"qits.wohlben.eu/qits-integrations-golib/httpx"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
)

// ReleaseTarget is a release request as somebody who waits for it sees it.
type ReleaseTarget struct {
	QualifiedID string // as qits-release spells it
	State       string
	Detail      string
	// SupersededBy is the qualified id of the request that took its place, or "".
	SupersededBy string
	Branches     []string
	ProjectSlug  string // "" for an old request that has none
	RepoName     string
}

const (
	// anyRepository stands, in a path, for the repository of the request that is named.
	anyRepository = "-"
	// noSuchReleaseRequest is the code of qits-release's own 404.
	noSuchReleaseRequest = "NO_SUCH_RELEASE_REQUEST"
)

// Target reads the release request with this qualified id, whichever repository has it. It is unknown
// only when qits-release itself says so: any other 404, such as a proxy's, is an error.
func (c *ReleaseClient) Target(ctx context.Context, qualifiedID string) (target ReleaseTarget, known bool, err error) {
	status, body, err := c.get(ctx, anyRepository, qualifiedID)
	if err != nil {
		return ReleaseTarget{}, false, err
	}
	if status == http.StatusNotFound {
		var refusal struct {
			Code string `json:"code"`
		}
		if json.Unmarshal(body, &refusal) == nil && refusal.Code == noSuchReleaseRequest {
			return ReleaseTarget{}, false, nil
		}
	}
	if status != http.StatusOK {
		return ReleaseTarget{}, false, fmt.Errorf("qits-release answered %d", status)
	}
	var answer struct {
		Request struct {
			QualifiedID  string `json:"qualifiedId"`
			State        string `json:"state"`
			Detail       string `json:"detail"`
			SupersededBy string `json:"supersededByQualifiedId"`
			ProjectSlug  string `json:"projectSlug"`
			RepoName     string `json:"repoName"`
			Sources      []struct {
				Name string `json:"name"`
			} `json:"sources"`
		} `json:"request"`
	}
	if err := json.Unmarshal(body, &answer); err != nil {
		return ReleaseTarget{}, false, fmt.Errorf("the answer of qits-release is no release request: %w", err)
	}
	r := answer.Request
	if r.QualifiedID == "" || r.State == "" {
		return ReleaseTarget{}, false, fmt.Errorf("the answer of qits-release names no release request or no state")
	}
	target = ReleaseTarget{
		QualifiedID: r.QualifiedID, State: r.State, Detail: r.Detail, SupersededBy: r.SupersededBy,
		ProjectSlug: r.ProjectSlug, RepoName: r.RepoName,
	}
	for _, s := range r.Sources {
		target.Branches = append(target.Branches, s.Name)
	}
	return target, true, nil
}

// ErrUndeclaredToggle is Toggles.Value's error for a slug that qits-toggles does not declare.
var ErrUndeclaredToggle = toggles.ErrUndeclared

// Toggles reads toggles as this service itself. Its Client must keep no answers.
type Toggles struct {
	Client *toggles.Client
}

// Value is the value that the toggle has now for everybody whom no USER rule names. qits-toggles keeps
// one answer for each call chain, for an hour, so each read is a chain of its own, and for nobody: the
// chain of ctx and whom it acts for are left out.
func (t *Toggles) Value(ctx context.Context, slug string) (bool, error) {
	origin := make([]byte, 16)
	_, _ = rand.Read(origin) // it never fails
	return t.Client.Bool(httpx.With(ctx, httpx.Incoming{OriginTraceID: hex.EncodeToString(origin)}), slug)
}
