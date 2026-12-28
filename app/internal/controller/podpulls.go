package controller

import (
	"context"
	"strconv"
	"strings"
	"time"

	"angryduck/internal/imageref"
	"angryduck/internal/kube"
	"angryduck/internal/logging"
	"angryduck/internal/metrics"
)

// PodPullSelector is the events PodPulls reads: kubelet's Pulled, on pods.
const PodPullSelector = "involvedObject.kind=Pod,reason=Pulled"

// podLookupTimeout bounds reading the pod a pull was for.
const podLookupTimeout = 5 * time.Second

// PodPulls publishes how long pods waited for kubelet to pull their
// images: the time from a pod's Pulling event to its Pulled event.
//
// Only the Pulled event is read. The API server keeps event times in whole
// seconds, but kubelet starts a clock as it sends Pulling, stops it as it
// sends Pulled, and writes the result in Pulled's message ("including
// waiting"), to the millisecond. So nothing is held between the two events,
// and a pull that started before this process did still counts.
//
// An image already on the node has a Pulled event too, but no Pulling: it
// was never pulled, and is left out.
type PodPulls struct {
	watched func(namespace, name string) (kube.Pod, bool) // nil: no pod watch
	find    func(ctx context.Context, namespace, name string) (kube.Pod, bool, error)
	seconds *metrics.RecentGaugeVec
}

// NewPodPulls builds it. watched looks a pod up in the rescuer's watch of
// Pending pods, where a pod still pulling usually is; find asks the API
// server for any other. The metric exists only once this is called.
func NewPodPulls(watched func(namespace, name string) (kube.Pod, bool), find func(ctx context.Context, namespace, name string) (kube.Pod, bool, error)) *PodPulls {
	return &PodPulls{watched: watched, find: find, seconds: metrics.NewRecentGaugeVec(
		"angryduck_controller_pod_image_pull_seconds",
		"How long a pod's latest pull of the image took on the node, from kubelet's Pulling event to its Pulled event, waiting for other pulls included. Images already on the node are not pulls. component_kind and component are what the pod belongs to (Deployment, StatefulSet, DaemonSet, CronJob, ...; kind Pod without a component for a bare pod, unknown when the pod was gone already).",
		"image", "node", "component_namespace", "component_kind", "component",
	)}
}

// Handle takes one Pulled event.
func (pp *PodPulls) Handle(ctx context.Context, ev kube.Event) {
	image, took, ok := parsePulled(ev.Message)
	if !ok || ev.Source.Host == "" {
		return
	}
	ns, name := ev.InvolvedObject.Namespace, ev.InvolvedObject.Name
	kind, component := "unknown", ""
	if pod, ok := pp.pod(ctx, ns, name); ok {
		kind, component = pod.Component()
	}
	pp.seconds.Set(took.Seconds(), imageref.Normalize(image), ev.Source.Host, ns, kind, component)
	logging.Debugf("angryduck-controller: pod pull: %s/%s pulled image=%s on node=%s in %s", ns, name, image, ev.Source.Host, took)
}

func (pp *PodPulls) pod(ctx context.Context, ns, name string) (kube.Pod, bool) {
	if pp.watched != nil {
		if p, ok := pp.watched(ns, name); ok {
			return p, true
		}
	}
	ctx, cancel := context.WithTimeout(ctx, podLookupTimeout)
	defer cancel()
	p, ok, err := pp.find(ctx, ns, name)
	if err != nil {
		logging.Warnf("angryduck-controller: pod pull: reading pod %s/%s, to know its component: %v", ns, name, err)
	}
	return p, ok
}

// parsePulled reads kubelet's message about a finished pull:
//
//	Successfully pulled image "<image>" in 1.2s (3.4s including waiting). Image size: 123 bytes.
//
// and returns the image and the second duration. ok is false for anything
// else, "already present on machine" among them.
func parsePulled(msg string) (image string, took time.Duration, ok bool) {
	rest, ok := strings.CutPrefix(msg, "Successfully pulled image ")
	if !ok {
		return "", 0, false
	}
	quoted, err := strconv.QuotedPrefix(rest)
	if err != nil {
		return "", 0, false
	}
	if image, err = strconv.Unquote(quoted); err != nil || image == "" {
		return "", 0, false
	}
	_, rest, ok = strings.Cut(rest[len(quoted):], "(")
	if !ok {
		return "", 0, false
	}
	d, _, ok := strings.Cut(rest, " including waiting)")
	if !ok {
		return "", 0, false
	}
	took, err = time.ParseDuration(d)
	return image, took, err == nil && took >= 0
}
