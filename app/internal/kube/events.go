package kube

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"time"

	"angryduck/internal/logging"
)

// Event is the part of a core/v1 event the controller reads.
type Event struct {
	Metadata struct {
		ResourceVersion string `json:"resourceVersion"`
	} `json:"metadata"`
	InvolvedObject struct {
		Namespace string `json:"namespace"`
		Name      string `json:"name"`
	} `json:"involvedObject"`
	Message string `json:"message"`
	Source  struct {
		Host string `json:"host"` // the node, for kubelet's events
	} `json:"source"`
}

// eventsForbiddenRetry is how often a watch the service account isn't
// allowed to open is tried again: the ClusterRole may be updated later.
const eventsForbiddenRetry = 10 * time.Minute

// EventWatch hands every new event matching a field selector to on, one at
// a time, in order. It starts from now: events the API server already
// holds (it keeps them an hour) are not replayed. Nothing is kept here.
type EventWatch struct {
	c        *Client
	stream   *http.Client
	selector string
	on       func(context.Context, Event)
}

// NewEventWatch builds a watch of events matching fieldSelector.
func NewEventWatch(c *Client, fieldSelector string, on func(context.Context, Event)) *EventWatch {
	return &EventWatch{c: c, stream: &http.Client{Transport: c.http.Transport}, selector: fieldSelector, on: on}
}

// Run follows the events until ctx is done. A watch that ends resumes where
// it stopped; only when the API server no longer has that version does it
// start from now again, and the events in between are lost.
func (w *EventWatch) Run(ctx context.Context) {
	const minBackoff = time.Second
	rv, backoff := "", minBackoff
	for ctx.Err() == nil {
		var err error
		if rv == "" {
			rv, err = w.now(ctx)
		}
		if err == nil {
			opened := time.Now()
			rv, err = w.c.watch(ctx, w.stream, "/api/v1/events", url.Values{"fieldSelector": {w.selector}}, rv, watchTimeout, w.handle(ctx))
			if time.Since(opened) > time.Minute {
				backoff = minBackoff // it worked for a while: a new problem
			}
		}
		var se *StatusError
		switch {
		case ctx.Err() != nil:
			return
		case err == nil:
			backoff = minBackoff
			continue
		case errors.Is(err, errGone):
			rv = ""
		case errors.As(err, &se) && se.Code == http.StatusForbidden:
			logging.Warnf("angryduck-controller: not allowed to watch events, trying again in %s (add \"list\" and \"watch\" on events to the controller's ClusterRole): %v", eventsForbiddenRetry, err)
			if !sleep(ctx, eventsForbiddenRetry) {
				return
			}
			continue
		default:
			logging.Warnf("angryduck-controller: event watch (%s) broke, trying again in %s: %v", w.selector, backoff, err)
		}
		if !sleep(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, time.Minute)
	}
}

func (w *EventWatch) handle(ctx context.Context) func(string, json.RawMessage) (string, error) {
	return func(kind string, object json.RawMessage) (string, error) {
		var ev Event
		if err := json.Unmarshal(object, &ev); err != nil {
			return "", err
		}
		// MODIFIED: kubelet repeated the event and only its count moved.
		if kind == "ADDED" || kind == "MODIFIED" {
			w.on(ctx, ev)
		}
		return ev.Metadata.ResourceVersion, nil
	}
}

// now returns the version events are at, from a list of one.
func (w *EventWatch) now(ctx context.Context) (string, error) {
	lctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var list struct {
		Metadata struct {
			ResourceVersion string `json:"resourceVersion"`
		} `json:"metadata"`
	}
	if err := w.c.get(lctx, "/api/v1/events?limit=1", &list); err != nil {
		return "", err
	}
	if list.Metadata.ResourceVersion == "" {
		return "", errors.New("the event list has no resourceVersion")
	}
	return list.Metadata.ResourceVersion, nil
}

// FindPod reads one pod. ok is false when it is gone. It lists by name, so
// it needs no permission beyond the list the rescuer uses.
func (c *Client) FindPod(ctx context.Context, namespace, name string) (p Pod, ok bool, err error) {
	q := url.Values{}
	q.Set("fieldSelector", "metadata.name="+name)
	var page podList
	if err := c.get(ctx, "/api/v1/namespaces/"+url.PathEscape(namespace)+"/pods?"+q.Encode(), &page); err != nil {
		return Pod{}, false, err
	}
	if len(page.Items) == 0 {
		return Pod{}, false, nil
	}
	return page.Items[0], true, nil
}
