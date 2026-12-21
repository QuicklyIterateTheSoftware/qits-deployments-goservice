package swarm

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
)

// CredentialFile manages the private registry Docker config.json atomically matching
// qits-deployments-service's DockerCredentialFile.
type CredentialFile struct {
	Dir string
}

// DefaultCredentialDir matches qits.deployments.docker-config-dir.
const DefaultCredentialDir = "/tmp/qits-docker"

// WriteFromEnv writes <Dir>/config.json when QITS_RESOURCE_IDP_CLIENT_ID,
// QITS_RESOURCE_IDP_CLIENT_SECRET, and QITS_DOMAIN are all non-empty.
func (c CredentialFile) WriteFromEnv() error {
	return c.Write(
		strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_ID")),
		strings.TrimSpace(os.Getenv("QITS_RESOURCE_IDP_CLIENT_SECRET")),
		strings.TrimSpace(os.Getenv("QITS_DOMAIN")),
	)
}

// Write atomically writes Docker auth config for registry.qits.<domain>.
func (c CredentialFile) Write(clientID, clientSecret, domain string) error {
	if clientID == "" || clientSecret == "" || domain == "" {
		return nil
	}
	dir := c.dir()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return fmt.Errorf("create docker config dir %s: %w", dir, err)
	}
	// MkdirAll leaves an existing directory's mode alone.
	if info, err := os.Stat(dir); err == nil && info.Mode().Perm()&0o077 != 0 {
		if err := os.Chmod(dir, 0o700); err != nil {
			return fmt.Errorf("narrow docker config dir %s: %w", dir, err)
		}
	}
	registryHost := "registry.qits." + domain
	encoded := base64.StdEncoding.EncodeToString([]byte(clientID + ":" + clientSecret))
	payload := map[string]any{
		"auths": map[string]any{
			registryHost: map[string]string{
				"auth": encoded,
			},
		},
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')

	tmp, err := os.CreateTemp(dir, "config-*.json")
	if err != nil {
		return fmt.Errorf("create temp docker config: %w", err)
	}
	tmpPath := tmp.Name()
	if err := tmp.Chmod(0o600); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		os.Remove(tmpPath)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpPath)
		return err
	}
	if err := os.Chmod(tmpPath, 0o600); err != nil {
		os.Remove(tmpPath)
		return err
	}
	target := filepath.Join(dir, "config.json")
	if err := os.Rename(tmpPath, target); err != nil {
		os.Remove(tmpPath)
		return fmt.Errorf("rename docker config: %w", err)
	}
	return nil
}

// ChildEnv returns the environment slice for a docker child process, adding DOCKER_CONFIG=<dir>
// only if <dir>/config.json currently exists as a regular file.
func (c CredentialFile) ChildEnv() []string {
	env := os.Environ()
	target := filepath.Join(c.dir(), "config.json")
	if info, err := os.Stat(target); err == nil && info.Mode().IsRegular() {
		env = append(env, "DOCKER_CONFIG="+c.dir())
	}
	return env
}

func (c CredentialFile) dir() string {
	if strings.TrimSpace(c.Dir) != "" {
		return c.Dir
	}
	return DefaultCredentialDir
}
