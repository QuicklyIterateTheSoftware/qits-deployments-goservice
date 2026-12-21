package swarm

import (
	"context"
	"encoding/base64"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const credSecret = "s3cr3t-value"

func TestTheFileIsTheBootstrapsDockerConfigJsonShape(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "docker")
	if err := (CredentialFile{Dir: dir}).Write("dev-qits-deployments", credSecret, "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "config.json"))
	if err != nil {
		t.Fatal(err)
	}
	auth := base64.StdEncoding.EncodeToString([]byte("dev-qits-deployments:" + credSecret))
	// Byte for byte what qits-bootstrap-cli's SeedPhases.dockerConfigJson produces for this host.
	if want := `{"auths":{"registry.qits.wohlben.eu":{"auth":"` + auth + `"}}}` + "\n"; string(raw) != want {
		t.Fatalf("got  %s\nwant %s", raw, want)
	}
}

func TestTheDirectoryIs0700AndTheFile0600AndNoTemporaryFileIsLeft(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "docker")
	if err := (CredentialFile{Dir: dir}).Write("dev-qits-deployments", credSecret, "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	di, _ := os.Stat(dir)
	fi, _ := os.Stat(filepath.Join(dir, "config.json"))
	if di.Mode().Perm() != 0o700 || fi.Mode().Perm() != 0o600 {
		t.Fatalf("dir %v file %v", di.Mode().Perm(), fi.Mode().Perm())
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 || entries[0].Name() != "config.json" {
		t.Fatalf("no temporary file left behind: %v", entries)
	}
}

func TestAWiderDirectoryIsNarrowedAndAnOldFileReplaced(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.json"), []byte(`{"auths":{}}`), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (CredentialFile{Dir: dir}).Write("dev-qits-deployments", credSecret, "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	raw, _ := os.ReadFile(filepath.Join(dir, "config.json"))
	fi, _ := os.Stat(filepath.Join(dir, "config.json"))
	if !strings.Contains(string(raw), "registry.qits.wohlben.eu") || fi.Mode().Perm() != 0o600 {
		t.Fatalf("got %s %v", raw, fi.Mode().Perm())
	}
	if di, _ := os.Stat(dir); di.Mode().Perm() != 0o700 {
		t.Fatalf("dir %v", di.Mode().Perm())
	}
}

func TestWithoutThePairOrADomainNothingIsWritten(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "absent")
	c := CredentialFile{Dir: dir}
	for _, args := range [][3]string{
		{"", credSecret, "wohlben.eu"},
		{"dev-qits-deployments", "", "wohlben.eu"},
		{"dev-qits-deployments", credSecret, ""},
	} {
		if err := c.Write(args[0], args[1], args[2]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatal("no directory without a full triple")
	}
}

func TestWriteFromEnvReadsTheProvisionedIdpPairAndTheDomain(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "env")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_ID", " dev-qits-deployments ")
	t.Setenv("QITS_RESOURCE_IDP_CLIENT_SECRET", credSecret)
	t.Setenv("QITS_DOMAIN", "wohlben.eu\n")
	if err := (CredentialFile{Dir: dir}).WriteFromEnv(); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, "config.json"))
	auth := base64.StdEncoding.EncodeToString([]byte("dev-qits-deployments:" + credSecret))
	if err != nil || !strings.Contains(string(raw), `"registry.qits.wohlben.eu":{"auth":"`+auth+`"}`) {
		t.Fatalf("got %s %v", raw, err)
	}
}

func TestAnUnwritableDirectoryIsAnError(t *testing.T) {
	blocked := filepath.Join(t.TempDir(), "blocked")
	if err := os.WriteFile(blocked, []byte("not a directory"), 0o600); err != nil {
		t.Fatal(err)
	}
	err := (CredentialFile{Dir: blocked}).Write("dev-qits-deployments", credSecret, "wohlben.eu")
	if err == nil || !strings.Contains(err.Error(), "create docker config dir") {
		t.Fatalf("got %v", err)
	}
	if strings.Contains(err.Error(), credSecret) {
		t.Fatal("the error never carries the secret")
	}

	ro := filepath.Join(t.TempDir(), "ro")
	if err := os.Mkdir(ro, 0o500); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(ro, 0o700) })
	if os.Geteuid() != 0 {
		if err := (CredentialFile{Dir: ro}).Write("dev-qits-deployments", credSecret, "wohlben.eu"); err == nil || !strings.Contains(err.Error(), "create temp docker config") {
			t.Fatalf("got %v", err)
		}
	}
}

func TestAConfigJsonThatIsADirectoryCannotBeReplaced(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "config.json", "x"), 0o700); err != nil {
		t.Fatal(err)
	}
	err := (CredentialFile{Dir: dir}).Write("dev-qits-deployments", credSecret, "wohlben.eu")
	if err == nil || !strings.Contains(err.Error(), "rename docker config") {
		t.Fatalf("got %v", err)
	}
	entries, _ := os.ReadDir(dir)
	if len(entries) != 1 {
		t.Fatalf("the temporary file is cleaned up: %v", entries)
	}
}

func TestDockerConfigIsSetOnlyWhenTheFileExists(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "decide")
	c := CredentialFile{Dir: dir}
	has := func() bool { return slices.Contains(c.ChildEnv(), "DOCKER_CONFIG="+dir) }
	if has() {
		t.Fatal("no directory at all")
	}
	if err := os.MkdirAll(filepath.Join(dir, "config.json"), 0o700); err != nil {
		t.Fatal(err)
	}
	if has() {
		t.Fatal("a directory named config.json is no config")
	}
	_ = os.Remove(filepath.Join(dir, "config.json"))
	if err := c.Write("dev-qits-deployments", credSecret, "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	if !has() {
		t.Fatal("the file exists")
	}
}

func TestABlankDirectoryMeansTheDefault(t *testing.T) {
	if (CredentialFile{Dir: "  "}).dir() != DefaultCredentialDir || (CredentialFile{}).dir() != DefaultCredentialDir {
		t.Fatal("default dir")
	}
}

func TestADockerChildSeesTheDirectoryOnlyWhenTheFileExists(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "child")
	c := CredentialFile{Dir: dir}
	t.Setenv("DOCKER_CONFIG", "/inherited")
	echo := func() string {
		res, err := ExecRunner{}.Run(context.Background(), c.ChildEnv(), "", "sh", "-c", `echo "DC=${DOCKER_CONFIG:-unset}"`)
		if err != nil {
			t.Fatal(err)
		}
		return strings.TrimSpace(res.Stdout)
	}
	if got := echo(); got != "DC=/inherited" {
		t.Fatalf("no file: the inherited value, untouched: %q", got)
	}
	if err := c.Write("dev-qits-deployments", credSecret, "wohlben.eu"); err != nil {
		t.Fatal(err)
	}
	if got := echo(); got != "DC="+dir {
		t.Fatalf("got %q", got)
	}
}
