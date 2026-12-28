package kube

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
)

// Version returns the label selector shared by exactly the pods that run
// the same version of their Deployment, StatefulSet or DaemonSet. ok is
// false for any other pod.
func (p *Pod) Version() (labelSelector string, ok bool) {
	switch kind, name := p.Component(); {
	case name == "":
		return "", false
	case kind == "Deployment":
		return "pod-template-hash=" + p.Metadata.Labels.TemplateHash, true
	case (kind == "StatefulSet" || kind == "DaemonSet") && p.Metadata.Labels.RevisionHash != "":
		return "controller-revision-hash=" + p.Metadata.Labels.RevisionHash, true
	}
	return "", false
}

var workloadPaths = map[string]string{"Deployment": "deployments", "StatefulSet": "statefulsets", "DaemonSet": "daemonsets"}

// WantedPods returns how many pods of its newest version a Deployment,
// StatefulSet or DaemonSet wants. ok is false when it is gone. It needs
// "get" on them in the apps group.
func (c *Client) WantedPods(ctx context.Context, kind, namespace, name string) (n int, ok bool, err error) {
	path := workloadPaths[kind]
	if path == "" {
		return 0, false, fmt.Errorf("no replica count for kind %q", kind)
	}
	var o struct {
		Spec struct {
			Replicas       *int `json:"replicas"`
			UpdateStrategy struct {
				RollingUpdate struct {
					Partition int `json:"partition"`
				} `json:"rollingUpdate"`
			} `json:"updateStrategy"`
		} `json:"spec"`
		Status struct {
			DesiredNumberScheduled int `json:"desiredNumberScheduled"`
		} `json:"status"`
	}
	err = c.get(ctx, "/apis/apps/v1/namespaces/"+url.PathEscape(namespace)+"/"+path+"/"+url.PathEscape(name), &o)
	var se *StatusError
	if errors.As(err, &se) && se.Code == http.StatusNotFound {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	if kind == "DaemonSet" {
		return o.Status.DesiredNumberScheduled, true, nil
	}
	n = 1 // the API's default
	if o.Spec.Replicas != nil {
		n = *o.Spec.Replicas
	}
	if kind == "StatefulSet" {
		// Pods below the partition stay on the old version.
		n = max(0, n-o.Spec.UpdateStrategy.RollingUpdate.Partition)
	}
	return n, true, nil
}
