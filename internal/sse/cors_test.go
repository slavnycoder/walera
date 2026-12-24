package sse

import (
	"net/http"
	"net/http/httptest"
	"reflect"
	"testing"
)

// Preflight answers in full, for each kind of origin.
func TestPreflight(t *testing.T) {
	t.Parallel()
	h := NewHandler(Config{
		CORSOrigins:      []string{"https://other.example", testOrigin},
		ForwardedHeaders: []string{"x-tenant", "X-Region-Id"},
	}, validDeps())
	for _, tc := range []struct {
		name, path, origin string
		allowed            bool
	}{
		{"listed", "users/42", testOrigin, true},
		{"all_rows", "users/all", testOrigin, true},
		{"other_case_and_path", "users/42", "HTTPS://App.Example/Some/Path", true},
		{"default_port", "users/42", testOrigin + ":443", true},
		{"none", "users/42", "", false},
		{"not_listed", "users/42", "https://evil.example", false},
		{"other_port", "users/42", testOrigin + ":8080", false},
		{"not_a_url", "users/42", "not-a-url", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			r := httptest.NewRequest(http.MethodOptions, "/sse/v1/"+tc.path, nil)
			want := http.Header{"Vary": {"Origin"}, "X-Content-Type-Options": {"nosniff"}}
			if tc.origin != "" {
				r.Header.Set("Origin", tc.origin)
			}
			if tc.allowed {
				want = commonHeaders(tc.origin) // as the browser sent it
			}
			want.Set("Access-Control-Allow-Methods", "GET, OPTIONS")
			want.Set("Access-Control-Allow-Headers", "Authorization, X-Request-ID, Content-Type, Last-Event-ID, X-Tenant, X-Region-Id")
			want.Set("Cache-Control", "no-store")
			want.Set("Access-Control-Max-Age", "86400")
			w := serve(h, r)
			if w.Code != http.StatusNoContent || w.Body.Len() != 0 || !reflect.DeepEqual(w.Header(), want) {
				t.Errorf("got %d, %q, %v\nwant 204 and %v", w.Code, w.Body, w.Header(), want)
			}
		})
	}
}
