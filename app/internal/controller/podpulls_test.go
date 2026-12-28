package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"angryduck/internal/kube"
)

func TestParsePulled(t *testing.T) {
	for _, c := range []struct {
		msg, image string
		took       time.Duration
		ok         bool
	}{
		{`Successfully pulled image "r.example.com/a/b:1" in 1.204s (3.4s including waiting). Image size: 123 bytes.`, "r.example.com/a/b:1", 3400 * time.Millisecond, true},
		{`Successfully pulled image "nginx" in 1m2.5s (1m2.5s including waiting)`, "nginx", 62500 * time.Millisecond, true},
		{`Container image "nginx" already present on machine`, "", 0, false},
		{`Container image "nginx" already present on machine and can be accessed by the pod`, "", 0, false},
		{`Successfully pulled image "nginx" in 1.2s`, "", 0, false},
		{`Successfully pulled image "nginx`, "", 0, false},
		{`Successfully pulled image "nginx" in x (y including waiting)`, "", 0, false},
		{"", "", 0, false},
	} {
		image, took, ok := parsePulled(c.msg)
		if ok != c.ok || ok && (image != c.image || took != c.took) {
			t.Errorf("%q: got %q %s %v", c.msg, image, took, ok)
		}
	}
}

func TestPodPulls(t *testing.T) {
	pod := func(kind, name string) kube.Pod {
		var p kube.Pod
		p.Metadata.OwnerReferences = []kube.OwnerReference{{Kind: kind, Name: name, Controller: true}}
		return p
	}
	var asked []string
	pp := NewPodPulls(
		func(_, name string) (kube.Pod, bool) { return pod("DaemonSet", "agent"), name == "pending" },
		func(_ context.Context, _, name string) (kube.Pod, bool, error) {
			asked = append(asked, name)
			switch name {
			case "running":
				return pod("StatefulSet", "db"), true, nil
			case "broken":
				return kube.Pod{}, false, errors.New("boom")
			}
			return kube.Pod{}, false, nil
		})
	pull := func(name, msg string) {
		var ev kube.Event
		ev.InvolvedObject.Namespace, ev.InvolvedObject.Name = "shop", name
		ev.Source.Host, ev.Message = "w1", msg
		pp.Handle(context.Background(), ev)
	}
	pulled := func(image, took string) string {
		return `Successfully pulled image "` + image + `" in 1s (` + took + ` including waiting). Image size: 1 bytes.`
	}
	pull("pending", pulled("nginx", "2s"))
	pull("pending", pulled("nginx", "2.5s")) // the latest one stays
	pull("running", pulled("r.example.com/db:2", "7s"))
	pull("gone", pulled("r.example.com/x:1", "1s"))
	pull("broken", pulled("r.example.com/y:1", "1s"))
	pull("present", `Container image "r.example.com/z:1" already present on machine`)

	const m = "angryduck_controller_pod_image_pull_seconds{"
	out := scrape(t)
	for _, want := range []string{
		m + `image="docker.io/library/nginx:latest",node="w1",component_namespace="shop",component_kind="DaemonSet",component="agent"} 2.5`,
		m + `image="r.example.com/db:2",node="w1",component_namespace="shop",component_kind="StatefulSet",component="db"} 7`,
		m + `image="r.example.com/x:1",node="w1",component_namespace="shop",component_kind="unknown",component=""} 1`,
		m + `image="r.example.com/y:1",node="w1",component_namespace="shop",component_kind="unknown",component=""} 1`,
	} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("missing %s", want)
		}
	}
	if n := strings.Count(out, m); n != 4 {
		t.Errorf("%d series, want 4:\n%s", n, out)
	}
	// Watched pods and images already present cost no API call.
	if got := strings.Join(asked, ","); got != "running,gone,broken" {
		t.Errorf("asked the API server for %s", got)
	}
}
