package auth

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
)

// RefusedError is the backend's 401, 403 or 404. Body goes to the client as it
// is and must not reach a log.
type RefusedError struct {
	Status int
	Body   []byte
}

func (e *RefusedError) Error() string {
	return "auth: " + strings.ToLower(http.StatusText(e.Status))
}

// UnavailableError is every other failure to get an answer.
type UnavailableError struct{ Cause error }

func (e *UnavailableError) Error() string { return fmt.Sprintf("auth: unavailable: %v", e.Cause) }

func (e *UnavailableError) Unwrap() error { return e.Cause }

// resultLabel names a failure in the metric and in the refresh log.
func resultLabel(err error) string {
	var refused *RefusedError
	if errors.As(err, &refused) {
		switch refused.Status {
		case http.StatusUnauthorized:
			return "unauthorized"
		case http.StatusForbidden:
			return "forbidden"
		case http.StatusNotFound:
			return "not_found"
		}
	}
	return "unavailable"
}
