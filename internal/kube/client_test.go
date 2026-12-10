package kube

import (
	"context"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
)

const localConfig = `apiVersion: v1
kind: Config
current-context: test
contexts:
- name: test
  context:
    cluster: test
    user: tester
clusters:
- name: test
  cluster:
    server: https://example.invalid
    certificate-authority: ca.pem
users:
- name: tester
  user:
`

func writeConfig(t *testing.T, user string) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "token"), []byte("test-token"), 0600); err != nil {
		t.Fatal(err)
	}
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: server.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(dir, "ca.pem"), ca, 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "kubeconfig")
	if err := os.WriteFile(path, []byte(localConfig+user), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestRelativeCAAndTokenBelongToKubeconfigDirectory(t *testing.T) {
	path := writeConfig(t, "    tokenFile: token\n")
	cfg, _, _, err := loadConfig(Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if cfg.CAFile != filepath.Join(filepath.Dir(path), "ca.pem") ||
		cfg.BearerTokenFile != filepath.Join(filepath.Dir(path), "token") {
		t.Fatalf("relative credentials were not resolved: %q %q", cfg.CAFile, cfg.BearerTokenFile)
	}
}

func TestExternalCredentialPluginRejected(t *testing.T) {
	config := writeConfig(t, "    exec:\n      command: invalid-test-plugin\n      apiVersion: client.authentication.k8s.io/v1\n      interactiveMode: Never\n")
	_, _, _, err := loadConfig(Options{Path: config})
	if err == nil || !strings.Contains(err.Error(), "external credential plugin") {
		t.Fatalf("credential plugin was not rejected: %v", err)
	}
}

func TestClientDoesNotFollowAPIRedirect(t *testing.T) {
	var received atomic.Int32
	destination := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		received.Add(1)
	}))
	defer destination.Close()
	source := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer source.Close()
	work := t.TempDir()
	path := filepath.Join(work, "kubeconfig")
	ca := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: source.Certificate().Raw})
	if err := os.WriteFile(filepath.Join(work, "ca.pem"), ca, 0600); err != nil {
		t.Fatal(err)
	}
	config := strings.Replace(localConfig, "https://example.invalid", source.URL, 1) + "    token: fake-credential\n"
	if err := os.WriteFile(path, []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	client, err := Connect(Options{Path: path})
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := client.List(context.Background(), Resource{Version: "v1", Name: "pods", Namespaced: true}, "test", ""); err == nil {
		t.Fatal("an unexpected redirect was accepted as an API response")
	}
	if received.Load() != 0 {
		t.Fatal("a request was sent to an address outside the configured API server")
	}
}
