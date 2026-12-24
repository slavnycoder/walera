package auth

import (
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"time"

	"github.com/walera/walera/internal/config"
)

// fieldNameRe matches a token: a cookie name (RFC 6265) or an HTTP header name.
var fieldNameRe = regexp.MustCompile("^[A-Za-z0-9!#$%&'*+.^_|~`-]+$")

// secretHeader proves to the backend that Walera is asking.
const secretHeader = "X-Walera-Secret" //nolint:gosec // G101: a header name, not a credential

// secretRe keeps out what a header cannot carry, such as the newline at the end of a file.
var secretRe = regexp.MustCompile(`^[!-~]{32,}$`)

// reservedHeaders are the canonical names Walera sets on its own requests.
// Origin is here because forwarded headers are removed from the client's
// request, and CORS still needs it.
var reservedHeaders = []string{
	"Authorization", "Host", "Content-Length", "Content-Type", "Accept",
	"Connection", "Transfer-Encoding", "Cookie", "X-Request-Id", "Origin",
	secretHeader,
}

type Config struct {
	BackendURL string
	Secret     string // sent with every request, never logged

	// OpenTimeout covers opening a stream, when the backend also reads the
	// snapshot; RequestTimeout covers permission refreshes.
	OpenTimeout    time.Duration
	RequestTimeout time.Duration

	// ForwardedCookies / ForwardedHeaders are allowlists of client-supplied
	// credentials threaded from the SSE handshake into the OpenSession backend
	// call. Empty (nil) means the feature is off for that kind — no defaults.
	ForwardedCookies []string

	ForwardedHeaders []string

	// AllowPlaintext permits an http:// BackendURL (WALERA_AUTH_ALLOW_PLAINTEXT=1, dev only).
	AllowPlaintext bool
}

// docsURL goes to the log with every failed refresh.
const docsURL = "https://github.com/slavnycoder/walera/blob/master/docs/auth.md"

// Defaults are the timeouts, which are not configurable.
func Defaults() Config {
	return Config{
		OpenTimeout:    10 * time.Second,
		RequestTimeout: 2 * time.Second,
	}
}

// Validate names the offending variable but never echoes its value: the
// backend URL may carry credentials.
func (c Config) Validate() error {
	var errs []error
	if c.BackendURL == "" {
		errs = append(errs, errors.New("WALERA_AUTH_URL is required"))
	} else {
		u, err := url.Parse(c.BackendURL)
		switch {
		case err != nil:
			errs = append(errs, config.FormatError("WALERA_AUTH_URL", "is not a valid URL", "provide an absolute https:// URL"))
		case u.Scheme != "http" && u.Scheme != "https":
			errs = append(errs, config.FormatError("WALERA_AUTH_URL", "scheme must be http or https", "use https://<host>/<base-path>"))
		case u.Host == "":
			errs = append(errs, config.FormatError("WALERA_AUTH_URL", "host is empty", "include host[:port] in the URL"))
		case u.Scheme != "https" && !c.AllowPlaintext:
			errs = append(errs, errors.New("WALERA_AUTH_URL must use https:// (set WALERA_AUTH_ALLOW_PLAINTEXT=1 for dev)"))
		}
	}

	const secretHint = "generate one with: openssl rand -hex 32"
	if c.Secret == "" {
		errs = append(errs, errors.New("WALERA_AUTH_SECRET is required; "+secretHint))
	} else if !secretRe.MatchString(c.Secret) {
		errs = append(errs, config.FormatError("WALERA_AUTH_SECRET", "must be at least 32 visible ASCII characters without spaces", secretHint))
	}

	// Forwarded-credential allowlists. Cookie names follow RFC 6265 tokens;
	// header names use the same token class. Reserved headers are managed by
	// Walera and can never be forwarded.
	for i, name := range c.ForwardedCookies {
		if !fieldNameRe.MatchString(name) {
			errs = append(errs, config.FormatError(fmt.Sprintf("WALERA_AUTH_FORWARD_COOKIES entry %d", i+1), "is not a valid RFC 6265 cookie name token", "use only letters, digits, and ! # $ % & ' * + - . ^ _ | ~ `"))
		}
	}
	for i, name := range c.ForwardedHeaders {
		key := fmt.Sprintf("WALERA_AUTH_FORWARD_HEADERS entry %d", i+1)
		if !fieldNameRe.MatchString(name) {
			errs = append(errs, config.FormatError(key, "is not a valid HTTP header field-name token", "use only letters, digits, and ! # $ % & ' * + - . ^ _ | ~ `"))
			continue
		}
		if slices.Contains(reservedHeaders, http.CanonicalHeaderKey(name)) {
			errs = append(errs, config.FormatError(key, "is a reserved header managed by Walera and cannot be forwarded", "remove it; Walera sets it on every backend call"))
		}
	}

	if len(errs) > 0 {
		return fmt.Errorf("validation failed: %w", errors.Join(errs...))
	}
	return nil
}
