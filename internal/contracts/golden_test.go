package contracts_test

import (
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const goldenDir = "../../golden-masters"

// TestGoldenMastersHaveTheAnswersMembers asks for each recorded answer again: the status is the
// recorded one, and every object has the recorded members. The values are frozen, so they differ.
func TestGoldenMastersHaveTheAnswersMembers(t *testing.T) {
	var index struct {
		States []struct {
			Name       string
			Operations []struct {
				OperationID, Method, Path, File string
				Query                           map[string]string
				Body                            json.RawMessage
				Status                          int
			}
		}
	}
	raw, err := os.ReadFile(filepath.Join(goldenDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &index); err != nil {
		t.Fatal(err)
	}
	for _, state := range index.States {
		if state.Name == "the machine gate is on" || state.Name == "an egress grant table with a project route" {
			continue // the first needs a caller without a token, the second a project's wrapper
		}
		for _, op := range state.Operations {
			t.Run(state.Name+"/"+op.OperationID, func(t *testing.T) {
				b := newStateBackend(t, nil)
				params, _ := seedProviderState(t, b, state.Name)
				fill := func(text string, escape func(string) string) string {
					for k, v := range params {
						text = strings.ReplaceAll(text, "{"+k+"}", escape(v))
					}
					return text
				}
				plain := func(s string) string { return s }
				inJSON := func(s string) string {
					raw, _ := json.Marshal(s)
					return string(raw[1 : len(raw)-1])
				}
				q := url.Values{}
				for k, v := range op.Query {
					q.Set(k, fill(v, plain))
				}
				target := b.srv.URL + fill(op.Path, url.PathEscape)
				if len(q) > 0 {
					target += "?" + q.Encode()
				}
				req, err := http.NewRequest(op.Method, target, strings.NewReader(fill(string(op.Body), inJSON)))
				if err != nil {
					t.Fatal(err)
				}
				resp, err := http.DefaultClient.Do(req)
				if err != nil {
					t.Fatal(err)
				}
				defer resp.Body.Close()
				got, _ := io.ReadAll(resp.Body)
				if resp.StatusCode != op.Status {
					t.Fatalf("%s %s: %d, recorded %d: %s", op.Method, target, resp.StatusCode, op.Status, got)
				}
				if op.File == "" || op.Status == http.StatusNoContent {
					return
				}
				want, err := os.ReadFile(filepath.Join(goldenDir, op.File))
				if err != nil {
					t.Fatal(err)
				}
				var gotValue, wantValue any
				if json.Unmarshal(got, &gotValue) != nil || json.Unmarshal(want, &wantValue) != nil {
					return // no JSON on both sides
				}
				sameMembers(t, "$", gotValue, wantValue)
			})
		}
	}
}

// TestGoldenMastersHoldNoOtherFile fails for a file that the index does not name: an answer, or the
// payload of an event of an operation or a scenario. Nothing replays such a file, but it is released.
func TestGoldenMastersHoldNoOtherFile(t *testing.T) {
	type events []struct{ File string }
	var index struct {
		States []struct {
			Operations []struct {
				File   string
				Events events
			}
		}
		Scenarios []struct{ Events events }
	}
	raw, err := os.ReadFile(filepath.Join(goldenDir, "index.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &index); err != nil {
		t.Fatal(err)
	}
	named := map[string]bool{"index.json": true}
	name := func(list events) {
		for _, e := range list {
			named[e.File] = true
		}
	}
	for _, state := range index.States {
		for _, op := range state.Operations {
			named[op.File] = true
			name(op.Events)
		}
	}
	for _, scenario := range index.Scenarios {
		name(scenario.Events)
	}
	if err := fs.WalkDir(os.DirFS(goldenDir), ".", func(file string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && !named[file] {
			t.Errorf("golden-masters/%s is not named by index.json; delete it", file)
		}
		return err
	}); err != nil {
		t.Fatal(err)
	}
}

func sameMembers(t *testing.T, at string, got, want any) {
	t.Helper()
	switch w := want.(type) {
	case map[string]any:
		g, ok := got.(map[string]any)
		if !ok {
			if got != nil {
				t.Errorf("%s: an object is recorded, not %T", at, got)
			}
			return
		}
		if a, b := keys(g), keys(w); !slices.Equal(a, b) {
			t.Errorf("%s: the answer has %v, recorded are %v", at, a, b)
		}
		for k := range w {
			sameMembers(t, at+"."+k, g[k], w[k])
		}
	case []any:
		if g, _ := got.([]any); len(g) > 0 && len(w) > 0 {
			sameMembers(t, fmt.Sprintf("%s[0]", at), g[0], w[0])
		}
	}
}

func keys(m map[string]any) []string {
	var out []string
	for k := range m {
		out = append(out, k)
	}
	slices.Sort(out)
	return out
}
