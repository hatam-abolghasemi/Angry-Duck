package kube

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"
)

func eventJSON(kind, name, rv string) map[string]any {
	return map[string]any{"type": kind, "object": map[string]any{
		"metadata":       map[string]any{"resourceVersion": rv},
		"involvedObject": map[string]any{"namespace": "ns", "name": name},
		"source":         map[string]any{"host": "w1"}, "message": "m"}}
}

// The watch starts from now, resumes where it ended, and starts from now
// again only when the API server no longer has that version.
func TestEventWatchResumes(t *testing.T) {
	var mu sync.Mutex
	var lists int
	var from, got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/events" {
			t.Errorf("path %s", r.URL.Path)
		}
		q := r.URL.Query()
		mu.Lock()
		if q.Get("watch") == "" {
			lists++
			rv := fmt.Sprint(lists * 100)
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{"metadata": map[string]any{"resourceVersion": rv}, "items": []any{eventJSON("", "old", "7")["object"]}})
			return
		}
		if q.Get("fieldSelector") != "reason=Pulled" {
			t.Errorf("selector %q", q.Get("fieldSelector"))
		}
		from = append(from, q.Get("resourceVersion"))
		n := len(from)
		mu.Unlock()
		enc := json.NewEncoder(w)
		switch n {
		case 1:
			_ = enc.Encode(eventJSON("ADDED", "a", "101"))
			_ = enc.Encode(eventJSON("DELETED", "expired", "102"))
		case 2:
			_ = enc.Encode(map[string]any{"type": "ERROR", "object": map[string]any{"code": 410}})
		case 3:
			_ = enc.Encode(eventJSON("ADDED", "b", "201"))
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go NewEventWatch(New(srv.URL, "", srv.Client()), "reason=Pulled", func(_ context.Context, ev Event) {
		mu.Lock()
		got = append(got, ev.InvolvedObject.Name+"@"+ev.Source.Host)
		mu.Unlock()
	}).Run(ctx)
	eventually(t, "both events", func() bool { mu.Lock(); defer mu.Unlock(); return len(got) >= 2 })
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(got, []string{"a@w1", "b@w1"}) || !slices.Equal(from, []string{"100", "102", "200"}) || lists != 2 {
		t.Fatalf("got %v, watched from %v, %d lists", got, from, lists)
	}
}

func TestFindPod(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/namespaces/ns/pods" {
			t.Errorf("path %s", r.URL.Path)
		}
		var items []any
		if r.URL.Query().Get("fieldSelector") == "metadata.name=a" {
			items = append(items, podJSON("a", "1"))
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"items": items})
	}))
	defer srv.Close()
	c := New(srv.URL, "", srv.Client())
	if p, ok, err := c.FindPod(context.Background(), "ns", "a"); err != nil || !ok || p.Metadata.Name != "a" {
		t.Fatalf("%v %v %v", p, ok, err)
	}
	if _, ok, err := c.FindPod(context.Background(), "ns", "gone"); err != nil || ok {
		t.Fatalf("a pod that is gone: %v %v", ok, err)
	}
}

func TestComponent(t *testing.T) {
	minutes := time.Now().Unix() / 60
	owned := func(kind, name, labels string) string {
		return fmt.Sprintf(`{"metadata":{"name":"p","labels":{%s},"ownerReferences":[{"kind":"Other","name":"x"},{"kind":%q,"name":%q,"controller":true}]}}`, labels, kind, name)
	}
	for _, c := range []struct{ pod, kind, name string }{
		{owned("ReplicaSet", "web-api-6d4cf56db6", `"pod-template-hash":"6d4cf56db6"`), "Deployment", "web-api"},
		{owned("ReplicaSet", "web-5b8", `"rollouts-pod-template-hash":"5b8"`), "Rollout", "web"},
		{owned("ReplicaSet", "bare-rs", ""), "ReplicaSet", "bare-rs"},
		{owned("StatefulSet", "db", ""), "StatefulSet", "db"},
		{owned("DaemonSet", "agent", ""), "DaemonSet", "agent"},
		{owned("Job", fmt.Sprintf("nightly-%d", minutes), ""), "CronJob", "nightly"},
		{owned("Job", "import-20261228", ""), "Job", "import-20261228"},
		{owned("Job", "import-9223372036854775807", ""), "Job", "import-9223372036854775807"},
		{owned("Job", "import", ""), "Job", "import"},
		{`{"metadata":{"name":"p"}}`, "Pod", ""},
	} {
		var p Pod
		if err := json.Unmarshal([]byte(c.pod), &p); err != nil {
			t.Fatal(err)
		}
		if kind, name := p.Component(); kind != c.kind || name != c.name {
			t.Errorf("%s: got %s %q, want %s %q", c.pod, kind, name, c.kind, c.name)
		}
	}
}
