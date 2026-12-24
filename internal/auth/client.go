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
	"slices"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/metrics"
)

const maxResponseBytes = 10 << 20

var errResponseTooLarge = errors.New("response too large")

// ForwardedAuth carries the client-supplied cookies and headers selected by
// the configured allowlists. Values are never logged (PII/secret).
type ForwardedAuth struct {
	Cookies []*http.Cookie
	Headers http.Header
}

// Empty reports whether no cookies and no headers were forwarded.
func (f ForwardedAuth) Empty() bool {
	return len(f.Cookies) == 0 && len(f.Headers) == 0
}

type Client struct {
	base          string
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
		DialContext: (&net.Dialer{
			Timeout:   30 * time.Second,
			KeepAlive: 30 * time.Second,
		}).DialContext,
		MaxIdleConns:          100,
		MaxIdleConnsPerHost:   100,
		IdleConnTimeout:       90 * time.Second,
		TLSHandshakeTimeout:   5 * time.Second,
		ExpectContinueTimeout: 1 * time.Second,
	}
	c := &Client{
		base:       cfg.BackendURL,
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
	for _, ck := range r.Cookies() {
		if slices.Contains(c.fwdCookies, ck.Name) {
			fwd.Cookies = append(fwd.Cookies, &http.Cookie{Name: ck.Name, Value: ck.Value}) //nolint:gosec // G124: outbound copy of a request cookie, never sent as Set-Cookie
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

// OpenSession authorizes a new stream and asks for its snapshot.
func (c *Client) OpenSession(ctx context.Context, bearer string, fwd ForwardedAuth, channel, requestID string) (*Whitelist, error) {
	return c.session(ctx, c.open, true, bearer, fwd, channel, requestID)
}

// RefreshSession re-checks the grant of a live stream.
func (c *Client) RefreshSession(ctx context.Context, bearer string, fwd ForwardedAuth, channel, requestID string) (*Whitelist, error) {
	return c.session(ctx, c.refresh, false, bearer, fwd, channel, requestID)
}

func (c *Client) session(ctx context.Context, hc *http.Client, snapshot bool, bearer string, fwd ForwardedAuth, channel, requestID string) (*Whitelist, error) {
	// Credential gate: never make an unauthenticated backend call. The open
	// proceeds when a bearer OR any forwarded cookie/header is present.
	if bearer == "" && fwd.Empty() {
		c.mc.AuthRequests("unauthorized").Inc()
		return nil, &RefusedError{Status: http.StatusUnauthorized, Body: []byte(`{"reason":"missing_credentials"}`)}
	}

	body, _ := json.Marshal(map[string]any{"channel": channel, "snapshot": snapshot}) // a string and a bool cannot fail
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+"/auth/sessions", bytes.NewReader(body))
	if err != nil {
		c.mc.AuthRequests("unavailable").Inc()
		return nil, &UnavailableError{Cause: err}
	}

	maps.Copy(req.Header, fwd.Headers)
	for _, ck := range fwd.Cookies {
		req.AddCookie(ck)
	}

	if bearer != "" {
		req.Header.Set("Authorization", "Bearer "+bearer)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("X-Request-ID", requestID)

	return c.doAndDecode(hc, req, requestID)
}

func (c *Client) doAndDecode(hc *http.Client, req *http.Request, requestID string) (*Whitelist, error) {
	resp, err := hc.Do(req)
	if err != nil {
		// The backend timeout is http.Client.Timeout, which leaves the request
		// context alone: a done context means the caller left, not an outage.
		if req.Context().Err() != nil {
			return nil, &UnavailableError{Cause: err}
		}
		c.mc.AuthRequests("unavailable").Inc()
		c.log.Warn().
			Str("auth_request_id", requestID).
			Err(err).
			Msg("auth: HTTP dispatch failed")
		return nil, &UnavailableError{Cause: err}
	}
	defer resp.Body.Close() //nolint:errcheck

	body, readErr := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes+1))
	if readErr != nil {
		if req.Context().Err() != nil { // the caller left, as above
			return nil, &UnavailableError{Cause: readErr}
		}
		c.mc.AuthRequests("unavailable").Inc()
		c.log.Warn().
			Str("auth_request_id", requestID).
			Int("status", resp.StatusCode).
			Err(readErr).
			Msg("auth: response body read failed")
		return nil, &UnavailableError{Cause: readErr}
	}
	if len(body) > maxResponseBytes {
		c.mc.AuthRequests("unavailable").Inc()
		c.log.Warn().
			Str("auth_request_id", requestID).
			Int("status", resp.StatusCode).
			Int("limit_bytes", maxResponseBytes).
			Msg("auth: response too large")
		return nil, &UnavailableError{Cause: errResponseTooLarge}
	}

	switch resp.StatusCode {
	case http.StatusOK:
		m, perr := ParseWhitelist(body)
		if perr != nil {
			c.mc.AuthRequests("unavailable").Inc()
			c.log.Warn().
				Str("auth_request_id", requestID).
				Int("status", resp.StatusCode).
				Err(perr).
				Msg("auth: response parse failed")
			return nil, &UnavailableError{Cause: fmt.Errorf("decode: %w", perr)}
		}
		c.mc.AuthRequests("ok").Inc()
		return m, nil

	case http.StatusUnauthorized, http.StatusForbidden, http.StatusNotFound:
		err := &RefusedError{Status: resp.StatusCode, Body: body}
		c.mc.AuthRequests(resultLabel(err)).Inc()
		return nil, err

	default:
		c.mc.AuthRequests("unavailable").Inc()
		c.log.Warn().
			Str("auth_request_id", requestID).
			Int("status", resp.StatusCode).
			Msg("auth: unexpected backend status")
		return nil, &UnavailableError{
			Cause: fmt.Errorf("auth backend returned %d", resp.StatusCode),
		}
	}
}
