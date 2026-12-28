package worker

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMirror_RequiresClientToken(t *testing.T) {
	m := NewMirror(nil, "n1", testToken, "http://controller")
	m.RequireClientToken("client-token")
	call := func(auth string) int {
		req := httptest.NewRequest(http.MethodGet, "/v2/", nil)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		rec := httptest.NewRecorder()
		m.Handler().ServeHTTP(rec, req)
		return rec.Code
	}
	if c := call(""); c != http.StatusUnauthorized {
		t.Errorf("no token: %d, want 401", c)
	}
	if c := call("Bearer " + testToken); c != http.StatusUnauthorized {
		t.Errorf("the shared token must not open the mirror: %d", c)
	}
	if c := call("Bearer client-token"); c != http.StatusOK {
		t.Errorf("valid token: %d, want 200", c)
	}
}

func TestHostsConfig_TokenHeaderAndRemoveOwn(t *testing.T) {
	dir := t.TempDir()
	h := &HostsConfig{ConfigDir: dir, Mirror: "10.233.64.7:18082", Token: "tok", NodeID: "n1", Extra: []string{"registry.example.com"}}
	h.Sync(nil, true)
	p := filepath.Join(dir, "registry.example.com", "hosts.toml")
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`[host."http://10.233.64.7:18082"]`, `[host."http://10.233.64.7:18082".header]`, `Authorization = "Bearer tok"`} {
		if !strings.Contains(string(b), want) {
			t.Errorf("hosts.toml lacks %q:\n%s", want, b)
		}
	}
	if st, _ := os.Stat(p); st.Mode().Perm() != 0o600 {
		t.Errorf("hosts.toml mode %v: it holds a token", st.Mode().Perm())
	}

	// Another worker pod's file (surge rollout) and a hand-written one stay.
	other := filepath.Join(dir, "other.example.com", "hosts.toml")
	os.MkdirAll(filepath.Dir(other), 0o755)
	os.WriteFile(other, []byte(hostsToml("other.example.com", "10.233.64.99:18082", "x", true)), 0o600)
	manual := filepath.Join(dir, "manual.example.com", "hosts.toml")
	os.MkdirAll(filepath.Dir(manual), 0o755)
	os.WriteFile(manual, []byte(`server = "https://manual.example.com"`), 0o644)

	if n := h.RemoveOwn(); n != 1 {
		t.Fatalf("RemoveOwn removed %d, want 1", n)
	}
	if _, err := os.Stat(filepath.Dir(p)); !os.IsNotExist(err) {
		t.Error("our empty registry directory was left behind")
	}
	for _, keep := range []string{other, manual} {
		if _, err := os.Stat(keep); err != nil {
			t.Errorf("%s removed: %v", keep, err)
		}
	}
	h.Sync(nil, true)
	if _, err := os.Stat(p); !os.IsNotExist(err) {
		t.Error("Sync wrote again after RemoveOwn")
	}
}

// Registry names come from image references on the node: none may lead a
// write out of containerd's directory.
func TestHostsConfig_RefusesNamesThatArentHosts(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "a", "certs.d")
	h := &HostsConfig{ConfigDir: dir, Mirror: "127.0.0.1:18082", NodeID: "n1", Extra: []string{`x".evil`}}
	h.Sync([]string{"../x:1", "..:1/x:1", "good.example.com:5000/x:1"}, true)
	ents, _ := os.ReadDir(dir)
	if len(ents) != 1 || ents[0].Name() != "good.example.com:5000" {
		t.Errorf("wrote %v", ents)
	}
	if ents, _ := os.ReadDir(filepath.Join(root, "a")); len(ents) != 1 {
		t.Errorf("wrote outside: %v", ents)
	}
	if ents, _ := os.ReadDir(filepath.Join(dir, "good.example.com:5000")); len(ents) != 1 {
		t.Errorf("left more than hosts.toml: %v", ents)
	}
}

// A worker that was killed can't remove its files: the next one takes them
// over, also those of registries with no image on the node.
func TestHostsConfig_TakesOverAKilledWorkersFiles(t *testing.T) {
	dir := t.TempDir()
	old := &HostsConfig{ConfigDir: dir, Mirror: "10.0.0.1:18082", Token: "old", NodeID: "n1", Extra: []string{"gone.example.com"}}
	old.Sync(nil, true)
	p := filepath.Join(dir, "gone.example.com", "hosts.toml")

	h := &HostsConfig{ConfigDir: dir, Mirror: "10.0.0.2:18082", Token: "new", NodeID: "n1"}
	h.Sync(nil, true)
	if b, _ := os.ReadFile(p); !strings.Contains(string(b), "10.0.0.2:18082") || strings.Contains(string(b), "old") {
		t.Errorf("still the old worker's:\n%s", b)
	}

	// While the mirror can't listen, nothing points at its address, and
	// Sync may write again later.
	if n := h.RemoveStale(); n != 1 {
		t.Errorf("RemoveStale removed %d, want 1", n)
	}
	h.Sync([]string{"gone.example.com/x:1"}, true)
	if _, err := os.Stat(p); err != nil {
		t.Error(err)
	}
}
