package kube

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestWantedPods(t *testing.T) {
	answers := map[string]string{
		"/apis/apps/v1/namespaces/n/deployments/a":  `{"spec":{"replicas":4}}`,
		"/apis/apps/v1/namespaces/n/deployments/d":  `{"spec":{}}`,
		"/apis/apps/v1/namespaces/n/statefulsets/a": `{"spec":{"replicas":5,"updateStrategy":{"rollingUpdate":{"partition":3}}}}`,
		"/apis/apps/v1/namespaces/n/daemonsets/a":   `{"status":{"desiredNumberScheduled":7}}`,
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a, ok := answers[r.URL.Path]; ok {
			_, _ = w.Write([]byte(a))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()
	c := New(srv.URL, "", srv.Client())
	for _, tc := range []struct {
		kind, name string
		want       int
		ok         bool
	}{{"Deployment", "a", 4, true}, {"Deployment", "d", 1, true}, {"StatefulSet", "a", 2, true}, {"DaemonSet", "a", 7, true}, {"Deployment", "gone", 0, false}} {
		n, ok, err := c.WantedPods(context.Background(), tc.kind, "n", tc.name)
		if err != nil || n != tc.want || ok != tc.ok {
			t.Errorf("%s %s: %d %v %v", tc.kind, tc.name, n, ok, err)
		}
	}
	if _, _, err := c.WantedPods(context.Background(), "Job", "n", "a"); err == nil {
		t.Error("a Job has no replica count")
	}
}

func TestVersionWatchAndOnPod(t *testing.T) {
	var watches atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if r.URL.Path != "/api/v1/namespaces/n/pods" || q.Get("labelSelector") != "pod-template-hash=h" || q.Has("fieldSelector") {
			t.Errorf("asked for %s", r.URL)
		}
		if q.Get("watch") == "" {
			_, _ = w.Write([]byte(`{"metadata":{"resourceVersion":"1"},"items":[{"metadata":{"namespace":"n","name":"a"}}]}`))
			return
		}
		if watches.Add(1) == 1 {
			_, _ = w.Write([]byte(`{"type":"ADDED","object":{"metadata":{"namespace":"n","name":"b","resourceVersion":"2","creationTimestamp":"2026-12-28T10:00:00Z"},"status":{"phase":"Running","conditions":[{"type":"Ready","status":"True","lastTransitionTime":"2026-12-28T10:00:09Z"}]}}}` + "\n" +
				`{"type":"DELETED","object":{"metadata":{"namespace":"n","name":"a","resourceVersion":"3"}}}`))
			return
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	heard := make(chan string, 9)
	w := NewVersionWatch(New(srv.URL, "", srv.Client()), "n", "pod-template-hash=h", time.Hour, time.Hour, func() {})
	w.OnPod(func(kind string, p *Pod) { heard <- kind + " " + p.Metadata.Name })
	if _, ok := w.Pods(); ok {
		t.Fatal("answered before listing")
	}
	go w.Run(ctx)
	for _, want := range []string{"LIST a", "ADDED b", "DELETED a"} {
		if got := <-heard; got != want {
			t.Fatalf("heard %q, want %q", got, want)
		}
	}
	pods, _ := w.Pods()
	if len(pods) != 1 {
		t.Fatalf("%d pods", len(pods))
	}
	since, ok := pods[0].Ready()
	if !ok || since.Sub(pods[0].Metadata.CreationTimestamp) != 9*time.Second {
		t.Errorf("ready %v since %s", ok, since)
	}
}

func TestPodVersion(t *testing.T) {
	pod := func(kind, name, hash, revision, rollout string) *Pod {
		var p Pod
		p.Metadata.OwnerReferences = []OwnerReference{{Kind: kind, Name: name, Controller: true}}
		p.Metadata.Labels.TemplateHash, p.Metadata.Labels.RevisionHash, p.Metadata.Labels.RolloutTemplateHash = hash, revision, rollout
		return &p
	}
	for _, c := range []struct {
		p    *Pod
		want string
	}{
		{pod("ReplicaSet", "app-h", "h", "", ""), "pod-template-hash=h"},
		{pod("ReplicaSet", "app-h", "", "", "h"), ""}, // Argo Rollouts
		{pod("StatefulSet", "db", "", "db-1", ""), "controller-revision-hash=db-1"},
		{pod("DaemonSet", "agent", "", "1", ""), "controller-revision-hash=1"},
		{pod("Job", "j", "", "", ""), ""},
		{&Pod{}, ""},
	} {
		if got, ok := c.p.Version(); got != c.want || ok != (c.want != "") {
			t.Errorf("got %q %v, want %q", got, ok, c.want)
		}
	}
}
