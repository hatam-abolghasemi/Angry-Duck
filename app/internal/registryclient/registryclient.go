// Package registryclient reads an image's layer list straight from its
// registry: manifest (through an index when the image is multi-platform)
// and config, which gives every layer's digest, size and chainID. That is
// all the controller needs to score how much of a new image each node
// already holds, and, with those few KB kept, all a node needs besides
// the layer blobs to register the image. Workers use OpenBlob to stream a
// single layer blob, by digest, when the controller assigns them one.
//
// It speaks the OCI Distribution API every registry serves (GitLab, Nexus,
// Harbor, Docker Hub, ...) and needs no per-vendor code: it follows the
// WWW-Authenticate challenge the registry answers with, exactly like
// containerd does. A Bearer challenge is answered by fetching a token from
// the realm it names (with the registry's credentials from the
// dockerconfigjson, if any); a Basic challenge by sending the credentials
// directly. Registries that allow anonymous pulls need no credentials.
package registryclient

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"angryduck/internal/blobship"
	"angryduck/internal/imageref"
	"angryduck/internal/layerindex"
	"angryduck/internal/metrics"
	"angryduck/internal/registryauth"
)

// requestSeconds is how long the registry took to resolve an image: the
// whole manifest, index and config read, cache misses only, successful
// ones only (failures are counted where they are handled). The time to a
// blob's first byte is the worker's angryduck_worker_blob_open_seconds
// {path="registry"}, which spans the same request. No node or image
// label: both components import this package, and the image is bounded
// elsewhere (see docs/observability.md).
var requestSeconds = metrics.NewHistogramVec(
	"angryduck_registry_request_seconds",
	"Time the registry took to answer an Angry Duck request, by kind: resolve (manifest, index and config of an image; cache misses only; successful requests only).",
	[]float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30},
	"kind")

const acceptManifests = blobship.MediaTypeOCIIndex + ", " + blobship.MediaTypeDockerList + ", " +
	blobship.MediaTypeOCIManifest + ", " + blobship.MediaTypeDockerManifest

// maxMetadata caps manifest and config reads; real ones are a few KB.
const maxMetadata = 4 << 20

// Client resolves images to layer lists, caching results for a while.
type Client struct {
	creds    *registryauth.Store
	http     *http.Client // metadata and tokens: whole-request timeout
	blob     *http.Client // blob streams: no whole-request timeout, the caller's ctx bounds them
	cacheTTL time.Duration

	mu     sync.Mutex
	tokens map[string]token // host|scope -> bearer token
	cache  map[string]cached
}

type token struct {
	value   string
	expires time.Time
}

type cached struct {
	res Resolved
	err error
	at  time.Time
}

// Resolved is an image as one platform sees it: what its reference points
// at, the small metadata blobs a node needs to register it, and its layers.
type Resolved struct {
	// Top is what the reference resolves to at the registry: an index for
	// a multi-platform image, else the manifest.
	Top blobship.Descriptor
	// Metadata holds Top, the platform's manifest when Top is an index,
	// and the config, by digest. Every entry was checked against its
	// digest when read. A few KB in total.
	Metadata map[string][]byte
	// Layers is bottom first.
	Layers []layerindex.Layer
}

// New builds a Client. creds may be nil (anonymous only).
func New(creds *registryauth.Store, timeout, cacheTTL time.Duration) *Client {
	// At zero from the first client on: resolves come once per image, and
	// a series born holding them would never show them in rate().
	requestSeconds.Init("resolve")
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.ResponseHeaderTimeout = 30 * time.Second
	return &Client{
		creds:    creds,
		http:     &http.Client{Timeout: timeout},
		blob:     &http.Client{Transport: t},
		cacheTTL: cacheTTL,
		tokens:   map[string]token{},
		cache:    map[string]cached{},
	}
}

// WithHTTPClient replaces the HTTP clients (tests).
func (c *Client) WithHTTPClient(hc *http.Client) *Client {
	c.http, c.blob = hc, &http.Client{Transport: hc.Transport}
	return c
}

// Ref is an image reference split for the distribution API.
type Ref struct {
	Host      string // as named in the reference ("docker.io", "registry.example.com:5000")
	APIHost   string // where the API lives (docker.io -> registry-1.docker.io)
	Repo      string // path inside the registry ("team/app", "library/nginx")
	Reference string // tag or "sha256:..." digest
}

// ParseRef splits a (normalized) image reference.
func ParseRef(image string) (Ref, error) {
	image = imageref.Normalize(image)
	slash := strings.Index(image, "/")
	if slash < 0 {
		return Ref{}, fmt.Errorf("image %q has no registry host", image)
	}
	r := Ref{Host: image[:slash]}
	rest := image[slash+1:]
	if at := strings.Index(rest, "@"); at >= 0 {
		r.Repo, r.Reference = rest[:at], rest[at+1:]
	} else if colon := strings.LastIndex(rest, ":"); colon >= 0 {
		r.Repo, r.Reference = rest[:colon], rest[colon+1:]
	} else {
		r.Repo, r.Reference = rest, "latest"
	}
	if r.Repo == "" || r.Reference == "" || !imageref.Valid(image) {
		return Ref{}, fmt.Errorf("cannot parse image %q", image)
	}
	r.APIHost = r.Host
	if r.Host == "docker.io" || r.Host == "index.docker.io" {
		r.APIHost = "registry-1.docker.io"
	}
	return r, nil
}

// Layers returns image's layers for platform, bottom first.
func (c *Client) Layers(ctx context.Context, image, platform string) ([]layerindex.Layer, error) {
	res, err := c.Resolve(ctx, image, platform)
	return res.Layers, err
}

// Resolve returns image as platform sees it (see Resolved). Results, and
// failures, are cached for the client's cache TTL; the returned value is
// shared and must not be modified.
func (c *Client) Resolve(ctx context.Context, image, platform string) (Resolved, error) {
	key := image + "|" + platform
	c.mu.Lock()
	if e, ok := c.cache[key]; ok && time.Since(e.at) < c.cacheTTL {
		c.mu.Unlock()
		return e.res, e.err
	}
	c.mu.Unlock()

	began := time.Now()
	res, err := c.resolve(ctx, image, platform)
	if err == nil {
		requestSeconds.Observe(time.Since(began).Seconds(), "resolve")
	}
	c.mu.Lock()
	// Keep the cache small: drop what expired before adding.
	for k, e := range c.cache {
		if time.Since(e.at) >= c.cacheTTL {
			delete(c.cache, k)
		}
	}
	c.cache[key] = cached{res: res, err: err, at: time.Now()}
	c.mu.Unlock()
	return res, err
}

// sha256Digest is the OCI digest of b.
func sha256Digest(b []byte) string {
	sum := sha256.Sum256(b)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func (c *Client) resolve(ctx context.Context, image, platform string) (Resolved, error) {
	ref, err := ParseRef(image)
	if err != nil {
		return Resolved{}, err
	}
	want, err := blobship.ParsePlatform(platform)
	if err != nil {
		return Resolved{}, err
	}
	body, mediaType, err := c.get(ctx, ref, "manifests/"+ref.Reference, acceptManifests)
	if err != nil {
		return Resolved{}, err
	}
	res := Resolved{Metadata: make(map[string][]byte, 3)}
	topDigest := sha256Digest(body)
	if strings.HasPrefix(ref.Reference, "sha256:") && ref.Reference != topDigest {
		return Resolved{}, fmt.Errorf("image %s: registry returned content with digest %s", image, topDigest)
	}
	res.Metadata[topDigest] = body
	var doc struct {
		MediaType string                `json:"mediaType"`
		Manifests []blobship.Descriptor `json:"manifests"`
		Config    blobship.Descriptor   `json:"config"`
		Layers    []blobship.Descriptor `json:"layers"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return Resolved{}, fmt.Errorf("parsing manifest: %w", err)
	}
	if mediaType == "" || strings.HasPrefix(mediaType, "text/") || mediaType == "application/json" {
		mediaType = doc.MediaType
	}
	if mediaType == "" {
		if len(doc.Manifests) > 0 {
			mediaType = blobship.MediaTypeOCIIndex
		} else {
			mediaType = blobship.MediaTypeOCIManifest
		}
	}
	res.Top = blobship.Descriptor{MediaType: mediaType, Digest: topDigest, Size: int64(len(body))}
	if len(doc.Manifests) > 0 || mediaType == blobship.MediaTypeOCIIndex || mediaType == blobship.MediaTypeDockerList {
		chosen, err := pick(doc.Manifests, want)
		if err != nil {
			return Resolved{}, fmt.Errorf("image %s: %w", image, err)
		}
		if !imageref.ValidDigest(chosen) {
			return Resolved{}, fmt.Errorf("image %s: index has an unusable digest %q", image, chosen)
		}
		body, _, err = c.get(ctx, ref, "manifests/"+chosen, acceptManifests)
		if err != nil {
			return Resolved{}, err
		}
		if d := sha256Digest(body); d != chosen {
			return Resolved{}, fmt.Errorf("image %s: platform manifest has digest %s, index says %s", image, d, chosen)
		}
		res.Metadata[chosen] = body
		doc.Config, doc.Layers = blobship.Descriptor{}, nil
		if err := json.Unmarshal(body, &doc); err != nil {
			return Resolved{}, fmt.Errorf("parsing platform manifest: %w", err)
		}
	}
	if !imageref.ValidDigest(doc.Config.Digest) || len(doc.Layers) == 0 {
		return Resolved{}, fmt.Errorf("image %s: manifest has no config or no layers", image)
	}
	cfgBytes, _, err := c.get(ctx, ref, "blobs/"+doc.Config.Digest, "*/*")
	if err != nil {
		return Resolved{}, fmt.Errorf("config: %w", err)
	}
	if d := sha256Digest(cfgBytes); d != doc.Config.Digest {
		return Resolved{}, fmt.Errorf("image %s: config has digest %s, manifest says %s", image, d, doc.Config.Digest)
	}
	res.Metadata[doc.Config.Digest] = cfgBytes
	var cfg struct {
		RootFS struct {
			DiffIDs []string `json:"diff_ids"`
		} `json:"rootfs"`
	}
	if err := json.Unmarshal(cfgBytes, &cfg); err != nil {
		return Resolved{}, fmt.Errorf("parsing config: %w", err)
	}
	if len(cfg.RootFS.DiffIDs) != len(doc.Layers) {
		return Resolved{}, fmt.Errorf("image %s: %d layers but %d diff_ids", image, len(doc.Layers), len(cfg.RootFS.DiffIDs))
	}
	chains := blobship.ChainIDs(cfg.RootFS.DiffIDs)
	res.Layers = make([]layerindex.Layer, len(doc.Layers))
	for i, l := range doc.Layers {
		if !imageref.ValidDigest(l.Digest) || l.Size <= 0 {
			return Resolved{}, fmt.Errorf("image %s: layer %d has an unusable descriptor", image, i)
		}
		res.Layers[i] = layerindex.Layer{Digest: l.Digest, ChainID: chains[i], Size: l.Size, MediaType: l.MediaType}
	}
	return res, nil
}

// Servable checks that the registry can serve image (normally pinned by
// digest) for platform right now: its manifests and config are fetched
// (metadata only, uncached) and every layer is asked for with a HEAD, all
// layers at once. A registry that answers a tag but fails on what it
// points at (a proxy whose upstream is down) is not servable.
func (c *Client) Servable(ctx context.Context, image, platform string) error {
	res, err := c.resolve(ctx, image, platform)
	if err != nil {
		return err
	}
	ref, err := ParseRef(image)
	if err != nil {
		return err
	}
	errs := make(chan error, len(res.Layers))
	for _, l := range res.Layers {
		go func() {
			resp, err := c.do(ctx, c.http, http.MethodHead, ref, "blobs/"+l.Digest, "*/*")
			if err == nil {
				resp.Body.Close()
			}
			errs <- err
		}()
	}
	var first error
	for range res.Layers {
		if err := <-errs; err != nil && first == nil {
			first = err
		}
	}
	return first
}

func pick(entries []blobship.Descriptor, want blobship.Platform) (string, error) {
	for _, e := range entries {
		if e.Platform == nil || e.Annotations["vnd.docker.reference.type"] == "attestation-manifest" {
			continue
		}
		if e.Platform.OS == want.OS && e.Platform.Architecture == want.Architecture &&
			(want.Variant == "" || e.Platform.Variant == "" || e.Platform.Variant == want.Variant) {
			return e.Digest, nil
		}
	}
	return "", fmt.Errorf("no manifest for %s/%s", want.OS, want.Architecture)
}

// get fetches /v2/<repo>/<path> whole (metadata only, capped at
// maxMetadata).
func (c *Client) get(ctx context.Context, ref Ref, path, accept string) ([]byte, string, error) {
	resp, err := c.do(ctx, c.http, http.MethodGet, ref, path, accept)
	if err != nil {
		return nil, "", err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxMetadata+1))
	if err != nil {
		return nil, "", err
	}
	if len(b) > maxMetadata {
		return nil, "", fmt.Errorf("GET %s: larger than %d bytes", path, maxMetadata)
	}
	mt, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	return b, strings.TrimSpace(mt), nil
}

// OpenBlob starts streaming one blob of image's repository by digest. The
// caller reads at most the size it expects and closes the body; ctx bounds
// the whole stream. Redirects (to object storage, typically) are followed;
// Go's client drops the Authorization header when one leaves the registry
// host. size is the Content-Length, or -1 if the registry sent none.
func (c *Client) OpenBlob(ctx context.Context, image, digest string) (body io.ReadCloser, size int64, err error) {
	ref, err := ParseRef(image)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.do(ctx, c.blob, http.MethodGet, ref, "blobs/"+digest, "*/*")
	if err != nil {
		return nil, 0, err
	}
	return resp.Body, resp.ContentLength, nil
}

// OpenBlobFrom is OpenBlob from byte from on, to continue an interrupted
// download: a Range request. start is where the body really starts: from
// when the registry (or the storage it redirects to) honoured the range,
// 0 when it sent the whole blob. size is the body's Content-Length, or -1.
func (c *Client) OpenBlobFrom(ctx context.Context, image, digest string, from int64) (body io.ReadCloser, start, size int64, err error) {
	ref, err := ParseRef(image)
	if err != nil {
		return nil, 0, 0, err
	}
	resp, err := c.doFrom(ctx, c.blob, http.MethodGet, ref, "blobs/"+digest, "*/*", from)
	if err != nil {
		return nil, 0, 0, err
	}
	if resp.StatusCode == http.StatusPartialContent {
		got, ok := RangeStart(resp.Header.Get("Content-Range"))
		if !ok || got != from {
			resp.Body.Close()
			return nil, 0, 0, fmt.Errorf("GET blob %s: asked for bytes from %d, got range %q", digest, from, resp.Header.Get("Content-Range"))
		}
		return resp.Body, from, resp.ContentLength, nil
	}
	return resp.Body, 0, resp.ContentLength, nil
}

// RangeStart reads the first byte position of a Content-Range header
// ("bytes 100-199/200").
func RangeStart(h string) (int64, bool) {
	rest, ok := strings.CutPrefix(strings.TrimSpace(h), "bytes ")
	if !ok {
		return 0, false
	}
	first, _, ok := strings.Cut(rest, "-")
	if !ok {
		return 0, false
	}
	n, err := strconv.ParseInt(strings.TrimSpace(first), 10, 64)
	return n, err == nil && n >= 0
}

// OpenManifest starts streaming one manifest or index of image's
// repository by digest. Registries serve these under /manifests/, not
// /blobs/.
func (c *Client) OpenManifest(ctx context.Context, image, digest string) (body io.ReadCloser, size int64, err error) {
	ref, err := ParseRef(image)
	if err != nil {
		return nil, 0, err
	}
	resp, err := c.do(ctx, c.http, http.MethodGet, ref, "manifests/"+digest, acceptManifests)
	if err != nil {
		return nil, 0, err
	}
	return resp.Body, resp.ContentLength, nil
}

// CheckManifest asks image's registry, with a HEAD request and the same
// credentials pulls use, whether it still serves the image's manifest.
// Nothing is downloaded and nothing is cached. Availability classifies
// the error.
func (c *Client) CheckManifest(ctx context.Context, image string) error {
	_, _, err := c.headManifest(ctx, image)
	return err
}

// ManifestDigest asks image's registry what its tag points at now: the
// digest of the index or manifest, from the HEAD answer's
// Docker-Content-Digest, else from the manifest itself (a few KB) for a
// registry that leaves the header out. Nothing is cached. Availability
// classifies the error.
func (c *Client) ManifestDigest(ctx context.Context, image string) (string, error) {
	ref, h, err := c.headManifest(ctx, image)
	if err != nil {
		return "", err
	}
	if d := h.Get("Docker-Content-Digest"); imageref.ValidDigest(d) {
		return d, nil
	}
	body, _, err := c.get(ctx, ref, "manifests/"+ref.Reference, acceptManifests)
	if err != nil {
		return "", err
	}
	return sha256Digest(body), nil
}

func (c *Client) headManifest(ctx context.Context, image string) (Ref, http.Header, error) {
	ref, err := ParseRef(image)
	if err != nil {
		return ref, nil, err
	}
	resp, err := c.do(ctx, c.http, http.MethodHead, ref, "manifests/"+ref.Reference, acceptManifests)
	if err != nil {
		return ref, nil, err
	}
	resp.Body.Close()
	return ref, resp.Header, nil
}

// errDenied marks an auth failure: no credentials for a registry that
// wants them, or credentials it refused.
var errDenied = errors.New("access denied")

// StatusError is a registry answer other than 200.
type StatusError struct {
	Method string
	URL    string
	Code   int
	Body   string
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s: status %d: %s", e.Method, e.URL, e.Code, e.Body)
}

// Availability classifies the outcome of a registry request: "ok" (no
// error), "missing" (the registry says the manifest or blob doesn't
// exist), "denied" (the registry refused Angry Duck's credentials, or
// wants credentials and none are configured) or "unreachable" (no usable
// answer: network errors, timeouts, rate limits, server errors).
func Availability(err error) string {
	if err == nil {
		return "ok"
	}
	if errors.Is(err, errDenied) {
		return "denied"
	}
	var se *StatusError
	if errors.As(err, &se) {
		switch se.Code {
		case http.StatusNotFound:
			return "missing"
		case http.StatusUnauthorized, http.StatusForbidden:
			return "denied"
		}
	}
	return "unreachable"
}

// do sends method /v2/<repo>/<path> with hc, answering an auth challenge
// once, and returns a 200 response for the caller to read and close.
func (c *Client) do(ctx context.Context, hc *http.Client, method string, ref Ref, path, accept string) (*http.Response, error) {
	return c.doFrom(ctx, hc, method, ref, path, accept, 0)
}

// doFrom is do asking for the body from byte from on (a Range request
// when from > 0). The registry may answer 206 with that range or 200
// with all of it; the caller tells which.
func (c *Client) doFrom(ctx context.Context, hc *http.Client, method string, ref Ref, path, accept string, from int64) (*http.Response, error) {
	u := "https://" + ref.APIHost + "/v2/" + ref.Repo + "/" + path
	scope := "repository:" + ref.Repo + ":pull"
	auth := c.cachedToken(ref.APIHost, scope)
	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequestWithContext(ctx, method, u, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", accept)
		if auth != "" {
			req.Header.Set("Authorization", auth)
		}
		if from > 0 {
			req.Header.Set("Range", "bytes="+strconv.FormatInt(from, 10)+"-")
		}
		resp, err := hc.Do(req)
		if err != nil {
			return nil, err
		}
		if resp.StatusCode == http.StatusUnauthorized && attempt == 0 {
			challenge := resp.Header.Get("WWW-Authenticate")
			resp.Body.Close()
			auth, err = c.answer(ctx, ref, challenge, scope)
			if err != nil {
				return nil, fmt.Errorf("%s %s: auth: %w", method, u, err)
			}
			continue
		}
		if resp.StatusCode != http.StatusOK && !(from > 0 && resp.StatusCode == http.StatusPartialContent) {
			b, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
			resp.Body.Close()
			return nil, &StatusError{Method: method, URL: u, Code: resp.StatusCode, Body: strings.TrimSpace(string(b))}
		}
		return resp, nil
	}
	return nil, fmt.Errorf("%s %s: still unauthorized after answering the challenge: %w", method, u, errDenied)
}

func (c *Client) cachedToken(host, scope string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t, ok := c.tokens[host+"|"+scope]; ok && time.Now().Before(t.expires) {
		return t.value
	}
	return ""
}

// answer turns a WWW-Authenticate challenge into an Authorization value.
func (c *Client) answer(ctx context.Context, ref Ref, challenge, scope string) (string, error) {
	scheme, params := ParseChallenge(challenge)
	userpass, haveCreds := c.creds.CredentialsFor(ref.Host)
	if !haveCreds && ref.APIHost != ref.Host {
		userpass, haveCreds = c.creds.CredentialsFor(ref.APIHost)
	}
	switch strings.ToLower(scheme) {
	case "basic":
		if !haveCreds {
			return "", fmt.Errorf("registry wants Basic auth and no credentials are configured for %s: %w", ref.Host, errDenied)
		}
		user, pass, _ := strings.Cut(userpass, ":")
		req, _ := http.NewRequest(http.MethodGet, "http://x", nil)
		req.SetBasicAuth(user, pass)
		return req.Header.Get("Authorization"), nil
	case "bearer":
		realm := params["realm"]
		if realm == "" {
			return "", fmt.Errorf("bearer challenge without a realm: %q", challenge)
		}
		q := url.Values{}
		if s := params["service"]; s != "" {
			q.Set("service", s)
		}
		q.Set("scope", scope)
		sep := "?"
		if strings.Contains(realm, "?") {
			sep = "&"
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, realm+sep+q.Encode(), nil)
		if err != nil {
			return "", err
		}
		if haveCreds {
			user, pass, _ := strings.Cut(userpass, ":")
			req.SetBasicAuth(user, pass)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		switch resp.StatusCode {
		case http.StatusOK:
		case http.StatusUnauthorized, http.StatusForbidden:
			return "", fmt.Errorf("token endpoint %s: status %d: %w", realm, resp.StatusCode, errDenied)
		default:
			return "", fmt.Errorf("token endpoint %s: status %d", realm, resp.StatusCode)
		}
		var tr struct {
			Token       string `json:"token"`
			AccessToken string `json:"access_token"`
			ExpiresIn   int    `json:"expires_in"`
		}
		if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&tr); err != nil {
			return "", fmt.Errorf("token endpoint %s: %w", realm, err)
		}
		tok := tr.Token
		if tok == "" {
			tok = tr.AccessToken
		}
		if tok == "" {
			return "", fmt.Errorf("token endpoint %s returned no token", realm)
		}
		ttl := time.Duration(tr.ExpiresIn) * time.Second
		if ttl <= 0 {
			ttl = 60 * time.Second // the spec's default
		}
		value := "Bearer " + tok
		c.mu.Lock()
		c.tokens[ref.APIHost+"|"+scope] = token{value: value, expires: time.Now().Add(ttl - 10*time.Second)}
		for k, t := range c.tokens {
			if time.Now().After(t.expires) {
				delete(c.tokens, k)
			}
		}
		c.mu.Unlock()
		return value, nil
	default:
		return "", fmt.Errorf("unsupported auth challenge %q", challenge)
	}
}

// ParseChallenge splits `Bearer realm="...",service="..."` into its scheme
// and parameters.
func ParseChallenge(h string) (scheme string, params map[string]string) {
	params = map[string]string{}
	h = strings.TrimSpace(h)
	scheme, rest, _ := strings.Cut(h, " ")
	for rest != "" {
		rest = strings.TrimLeft(rest, " ,")
		k, v, ok := strings.Cut(rest, "=")
		if !ok {
			break
		}
		k = strings.ToLower(strings.TrimSpace(k))
		if strings.HasPrefix(v, `"`) {
			end := strings.Index(v[1:], `"`)
			if end < 0 {
				params[k] = v[1:]
				break
			}
			params[k] = v[1 : end+1]
			rest = v[end+2:]
		} else {
			val, after, _ := strings.Cut(v, ",")
			params[k] = strings.TrimSpace(val)
			rest = after
		}
	}
	return scheme, params
}
