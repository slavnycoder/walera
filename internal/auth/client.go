package auth

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
)

const maxResponseBytes = 10 << 20

// ForwardedAuth carries the client-supplied cookies and headers selected by
// the configured allowlists. Values are never logged (PII/secret).
type ForwardedAuth struct {
	Cookies []string // name=value, as the client sent them
	Headers http.Header
}

// Empty reports whether no cookies and no headers were forwarded.
func (f ForwardedAuth) Empty() bool {
	return len(f.Cookies) == 0 && len(f.Headers) == 0
}

type Client struct {
	base, secret  string
	open, refresh *http.Client
	log           zerolog.Logger
	mc            *metrics.Registry

	fwdCookies, fwdHeaders []string // allowlists; Config.Validate has checked them
}

type Deps struct {
	Logger zerolog.Logger

	Metrics *metrics.Registry
}

func validateDeps(d Deps) {
	if d.Metrics == nil {
		panic("auth.New: Deps.Metrics is required")
	}
}

func New(cfg Config, deps Deps) *Client {
	validateDeps(deps)
	t := &http.Transport{
		// A custom dialer also keeps HTTP/2 to the backend off.
		DialContext:         (&net.Dialer{Timeout: 30 * time.Second}).DialContext,
		MaxIdleConns:        100,
		MaxIdleConnsPerHost: 100,
		IdleConnTimeout:     90 * time.Second,
		TLSHandshakeTimeout: 5 * time.Second,
	}
	c := &Client{
		base:       cfg.BackendURL,
		secret:     cfg.Secret,
		open:       newHTTPClient(t, cfg.OpenTimeout),
		refresh:    newHTTPClient(t, cfg.RequestTimeout),
		log:        deps.Logger,
		mc:         deps.Metrics,
		fwdCookies: cfg.ForwardedCookies,
		fwdHeaders: cfg.ForwardedHeaders,
	}
	for _, r := range []string{"ok", "unauthorized", "forbidden", "not_found", "unavailable"} {
		c.mc.AuthRequests(r).Add(0)
	}
	return c
}

func newHTTPClient(t *http.Transport, timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout:   timeout,
		Transport: t,
		// Never follow redirects: Go keeps custom forwarded headers on cross-host
		// hops, and a 3xx must fail closed as UnavailableError.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
}

// ForwardedFromRequest copies the allowlisted cookies and headers of the SSE
// handshake. Cookie names are case-sensitive (RFC 6265), header names are not.
func (c *Client) ForwardedFromRequest(r *http.Request) ForwardedAuth {
	fwd := ForwardedAuth{Headers: http.Header{}}
	// Not r.Cookies: it unquotes values and drops those with a quote or a
	// backslash inside, which some frameworks write.
	for _, line := range r.Header.Values("Cookie") {
		for pair := range strings.SplitSeq(line, ";") {
			pair = strings.Trim(pair, " \t")
			if name, _, ok := strings.Cut(pair, "="); ok && slices.Contains(c.fwdCookies, name) {
				fwd.Cookies = append(fwd.Cookies, pair)
			}
		}
	}
	for _, name := range c.fwdHeaders {
		if vals := r.Header.Values(name); len(vals) > 0 {
			// Cloned: net/http keeps the values of all headers in one array.
			fwd.Headers[http.CanonicalHeaderKey(name)] = slices.Clone(vals)
		}
	}
	return fwd
}

// OpenSession authorizes a new stream with the client's credentials and asks
// for its snapshot.
func (c *Client) OpenSession(ctx context.Context, bearer string, fwd ForwardedAuth, channel, requestID string) (*Whitelist, error) {
	// Never ask the backend about nobody.
	if bearer == "" && fwd.Empty() {
		c.mc.AuthRequests("unauthorized").Inc()
		return nil, &RefusedError{Status: http.StatusUnauthorized, Body: []byte(`{"reason":"missing_credentials"}`)}
	}
	return c.ask(ctx, c.open, map[string]string{"channel": channel}, bearer, fwd, requestID)
}

// RefreshSession re-checks the grant of a live stream. It names the user:
// the client's credentials are gone by then.
func (c *Client) RefreshSession(ctx context.Context, userID, channel, requestID string) (*Whitelist, error) {
	return c.ask(ctx, c.refresh, map[string]string{"channel": channel, "user_id": userID}, "", ForwardedAuth{}, requestID)
}

func (c *Client) ask(ctx context.Context, hc *http.Client, question map[string]string, bearer string, fwd ForwardedAuth, requestID string) (*Whitelist, error) {
	body, _ := json.Marshal(question) // strings cannot fail
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/auth/permissions", bytes.NewReader(body))
	if err != nil {
		c.mc.AuthRequests("unavailable").Inc()
		return nil, &UnavailableError{Cause: err}
	}

	// Without a value it is not sent. It tells net/http that the question may be
	// repeated, when a kept-alive connection turns out to be closed; a POST would fail.
	req.Header["Idempotency-Key"] = nil
	maps.Copy(req.Header, fwd.Headers)
	if len(fwd.Cookies) > 0 {
		req.Header.Set("Cookie", strings.Join(fwd.Cookies, "; "))
	}

	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Request-ID", requestID)
	req.Header.Set(secretHeader, c.secret)

	fail := func(ev *zerolog.Event, msg string, cause error) (*Whitelist, error) {
		c.mc.AuthRequests("unavailable").Inc()
		ev.Str("auth_request_id", requestID).Msg(msg)
		return nil, &UnavailableError{Cause: cause}
	}

	resp, err := hc.Do(req)
	if err != nil {
		// url.Error quotes the backend URL and hides only a password in it.
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		err = unquoted(err)
		// The backend timeout is http.Client.Timeout, which leaves ctx alone:
		// a done context means the caller left, not an outage.
		if ctx.Err() != nil {
			return nil, &UnavailableError{Cause: err}
		}
		return fail(c.log.Warn().Err(err), "auth: HTTP dispatch failed", err)
	}
	defer resp.Body.Close() //nolint:errcheck

	body, err = io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if err != nil {
		err = unquoted(err)
		if ctx.Err() != nil { // the caller left, as above
			return nil, &UnavailableError{Cause: err}
		}
		return fail(c.log.Warn().Int("status", resp.StatusCode).Err(err), "auth: response body read failed", err)
	}
	if len(body) > maxResponseBytes {
		return fail(c.log.Warn().Int("status", resp.StatusCode).Int("limit_bytes", maxResponseBytes),
			"auth: response too large", errors.New("response too large"))
	}

	switch resp.StatusCode {
	case http.StatusOK:
		grant, err := ParseWhitelist(body)
		if err != nil {
			return fail(c.log.Warn().Int("status", resp.StatusCode).Err(err),
				"auth: response parse failed", fmt.Errorf("decode: %w", err))
		}
		c.mc.AuthRequests("ok").Inc()
		return grant, nil

	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		err := &RefusedError{Status: resp.StatusCode, Body: body}
		c.mc.AuthRequests(resultLabel(err)).Inc()
		return nil, err

	default:
		return fail(c.log.Warn().Int("status", resp.StatusCode),
			"auth: unexpected backend status", fmt.Errorf("auth backend returned %d", resp.StatusCode))
	}
}

// unquoted cuts err at the first quote. net/http quotes what it could not
// parse, which can be row data: the rest of the previous answer.
func unquoted(err error) error {
	if before, _, found := strings.Cut(err.Error(), `"`); found {
		return errors.New(strings.TrimSpace(before))
	}
	return err
}
