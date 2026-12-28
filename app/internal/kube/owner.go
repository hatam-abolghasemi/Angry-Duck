package kube

import (
	"strconv"
	"strings"
	"time"
)

// OwnerReference is the part of an owner reference Component reads.
type OwnerReference struct {
	Kind       string `json:"kind"`
	Name       string `json:"name"`
	Controller bool   `json:"controller"`
}

// cronJobWindow is how far from now a Job's name may put its schedule for
// the Job to count as a CronJob's.
const cronJobWindow = 30 * 24 * time.Hour

// Component returns what p belongs to, as people name it: the Deployment
// rather than its ReplicaSet, the CronJob rather than its Job. Both are
// read off the names Kubernetes builds ("<deployment>-<pod-template-hash>",
// "<cronjob>-<scheduled time in minutes>"), which costs no API call and no
// permission. A pod without an owner is kind Pod with no name: pod names
// are never a component.
func (p *Pod) Component() (kind, name string) {
	var o *OwnerReference
	for i := range p.Metadata.OwnerReferences {
		if r := &p.Metadata.OwnerReferences[i]; r.Controller {
			o = r
			break
		}
	}
	if o == nil {
		return "Pod", ""
	}
	switch o.Kind {
	case "ReplicaSet":
		if d, ok := cutHash(o.Name, p.Metadata.Labels.RolloutTemplateHash); ok {
			return "Rollout", d // Argo Rollouts
		}
		if d, ok := cutHash(o.Name, p.Metadata.Labels.TemplateHash); ok {
			return "Deployment", d
		}
	case "Job":
		if i := strings.LastIndexByte(o.Name, '-'); i > 0 {
			if m, err := strconv.ParseInt(o.Name[i+1:], 10, 64); err == nil && m > 0 && m < 1<<31 {
				if d := time.Since(time.Unix(0, 0).Add(time.Duration(m) * time.Minute)); d.Abs() < cronJobWindow {
					return "CronJob", o.Name[:i]
				}
			}
		}
	}
	return o.Kind, o.Name
}

func cutHash(name, hash string) (string, bool) {
	if hash == "" {
		return "", false
	}
	base, ok := strings.CutSuffix(name, "-"+hash)
	return base, ok && base != ""
}
