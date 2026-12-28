package kube

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/url"
	"time"
)

// watchTimeout is how long one watch request may run; the API server ends
// it then, and the watch resumes from the last version seen.
const watchTimeout = 5 * time.Minute

// minWatch is the least time between two watch requests in a row.
const minWatch = time.Second

var errGone = errors.New("resource version too old")

type watchEvent struct {
	Type   string          `json:"type"`
	Object json.RawMessage `json:"object"`
}

// watch follows one watch request on path, of the objects matching
// selector (fieldSelector, labelSelector), from rv for up to max and
// returns the last version seen. on gets every change (ADDED, MODIFIED,
// DELETED, BOOKMARK) and returns the object's version. A nil error means
// the server ended the watch on its timeout; errGone, that it no longer
// has rv.
func (c *Client) watch(ctx context.Context, stream *http.Client, path string, selector url.Values, rv string, max time.Duration, on func(kind string, object json.RawMessage) (string, error)) (string, error) {
	secs := int(min(max, watchTimeout) / time.Second)
	if secs < 1 {
		return rv, nil
	}
	q := maps.Clone(selector)
	q.Set("watch", "1")
	q.Set("resourceVersion", rv)
	q.Set("allowWatchBookmarks", "true")
	q.Set("timeoutSeconds", fmt.Sprint(secs))
	// The server ends it after secs; the margin only catches a dead stream.
	wctx, cancel := context.WithTimeout(ctx, time.Duration(secs)*time.Second+time.Minute)
	defer cancel()
	resp, err := c.open(wctx, stream, path+"?"+q.Encode())
	if err != nil {
		var se *StatusError
		if errors.As(err, &se) && se.Code == http.StatusGone {
			return rv, errGone
		}
		return rv, err
	}
	defer resp.Body.Close()
	opened := time.Now()
	dec := json.NewDecoder(resp.Body)
	for {
		var ev watchEvent
		if err := dec.Decode(&ev); err != nil {
			if ctx.Err() == nil && wctx.Err() == nil && errors.Is(err, io.EOF) {
				// A server that ends every watch at once isn't asked in a
				// tight loop.
				if early := minWatch - time.Since(opened); early > 0 {
					sleep(ctx, early)
				}
				return rv, nil
			}
			return rv, err
		}
		if ev.Type == "ERROR" {
			var st struct {
				Code int `json:"code"`
			}
			_ = json.Unmarshal(ev.Object, &st)
			if st.Code == http.StatusGone {
				return rv, errGone
			}
			return rv, fmt.Errorf("watch error %s", ev.Object)
		}
		next, err := on(ev.Type, ev.Object)
		if err != nil {
			return rv, err
		}
		if next != "" {
			rv = next
		}
	}
}
