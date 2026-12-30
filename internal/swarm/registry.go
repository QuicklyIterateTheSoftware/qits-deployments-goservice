package swarm

// Whether the registry has an image (qits-5768). It is asked before a deployment changes anything: the node pulls the
// image only once the version is requested, and then a hand-started copy of the service is gone already.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"

	"qits.wohlben.eu/qits-deployments-goservice/internal/nodescontrol"
)

// Registry is the platform's image registry.
type Registry struct {
	// BaseURL is its origin, https://registry.qits.<domain>.
	BaseURL  string
	HTTP     *http.Client
	Username string
	Password nodescontrol.Secret
}

const registryWithin = 20 * time.Second

// manifestTypes are the kinds of an image, for one platform or for several.
var manifestTypes = []string{
	"application/vnd.oci.image.index.v1+json", "application/vnd.oci.image.manifest.v1+json",
	"application/vnd.docker.distribution.manifest.list.v2+json", "application/vnd.docker.distribution.manifest.v2+json",
}

// Pull asks the registry for the image ref, <host>/<name>:<tag> or @<digest>. Nothing is pulled.
func (d *Driver) Pull(ctx context.Context, ref string) PullResult {
	if d.Registry == nil {
		return PullResult{Status: PullOK}
	}
	return d.Registry.has(ctx, ref)
}

func (r *Registry) has(ctx context.Context, ref string) PullResult {
	unreached := func(why string) PullResult {
		return PullResult{Status: PullError, Detail: "the registry did not say whether it has " + ref + ": " + why, Unreached: true}
	}
	name, reference := splitImage(ref)
	ctx, cancel := context.WithTimeout(ctx, registryWithin)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(r.BaseURL, "/")+"/v2/"+name+"/manifests/"+reference, nil)
	if err != nil {
		return PullResult{Status: PullError, Detail: "the image " + ref + " cannot be asked for: " + err.Error()}
	}
	req.Header.Set("Accept", strings.Join(manifestTypes, ", "))
	if r.Username != "" {
		req.SetBasicAuth(r.Username, string(r.Password))
	}
	res, err := r.HTTP.Do(req)
	if err != nil {
		return unreached(err.Error())
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 4<<20))
	if err != nil {
		return unreached(err.Error())
	}
	switch res.StatusCode {
	case http.StatusOK:
		return PullResult{Status: PullOK, Digest: res.Header.Get("Docker-Content-Digest")}
	case http.StatusUnauthorized, http.StatusForbidden:
		return PullResult{Status: PullAuthRefused, Detail: fmt.Sprintf("the registry refused this deployer the image %s: %d", ref, res.StatusCode)}
	case http.StatusNotFound:
		var said struct {
			Errors []struct{ Code string }
		}
		_ = json.Unmarshal(body, &said)
		for _, e := range said.Errors {
			if slices.Contains([]string{"MANIFEST_UNKNOWN", "NAME_UNKNOWN", "NOT_FOUND"}, e.Code) {
				return PullResult{Status: PullImageMissing, Detail: "the registry has no image " + ref + " (" + e.Code + ")"}
			}
		}
		return unreached("something else answered 404")
	}
	return unreached(fmt.Sprintf("it answered %d", res.StatusCode))
}

// splitImage is the name of an image without its registry, and its tag or digest.
func splitImage(ref string) (name, reference string) {
	_, name, _ = strings.Cut(ref, "/")
	if n, digest, ok := strings.Cut(name, "@"); ok {
		return n, digest
	}
	if i := strings.LastIndex(name, ":"); i >= 0 {
		return name[:i], name[i+1:]
	}
	return name, "latest"
}

// WithDigest is an image named by its digest instead of its tag, ref itself without a digest.
func WithDigest(ref, digest string) string {
	if digest == "" || strings.Contains(ref, "@") {
		return ref
	}
	if i := strings.LastIndex(ref, ":"); i > strings.LastIndex(ref, "/") {
		ref = ref[:i]
	}
	return ref + "@" + digest
}
