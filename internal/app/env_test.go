package app

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/sse"
	"github.com/walera/walera/internal/wal"
)

func baseEnv() []string {
	return []string{
		"WALERA_DATABASE_URL=postgres://walera:s3cret@db:5432/app",
		"WALERA_AUTH_URL=https://auth.example",
		"PATH=/usr/bin", // non-WALERA vars are ignored
		"WALERA_AUTH_SECRET=0123456789abcdef0123456789abcdef",
	}
}

func TestLoadConfig_Defaults(t *testing.T) {
	cfg, err := LoadConfig(baseEnv(), "")
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Addr != ":8080" || cfg.WAL.PublicationName != "walera_pub" ||
		cfg.SSE.DefaultTTL != time.Minute || cfg.Limits.GlobalConcurrent != 50000 || cfg.connectionsSet ||
		cfg.Limits.PerUserConcurrentMax != 100 ||
		cfg.LogLevel != zerolog.InfoLevel || cfg.Auth.AllowPlaintext || len(cfg.WAL.Tables) != 0 {
		t.Fatalf("defaults wrong: %+v", cfg)
	}
}

func TestLoadConfig_AllVars(t *testing.T) {
	env := append(baseEnv(),
		"WALERA_ADDR=127.0.0.1:9000",
		"WALERA_PUBLICATION=pub_x",
		"WALERA_TABLES=public.a, public.b",
		"WALERA_CORS_ORIGINS=https://App.example",
		"WALERA_AUTH_TTL=90.5s", // whole seconds count
		"WALERA_AUTH_FORWARD_COOKIES=session",
		"WALERA_AUTH_FORWARD_HEADERS=X-Api-Key",
		"WALERA_AUTH_ALLOW_PLAINTEXT=1",
		"WALERA_MAX_CONNECTIONS=200",
		"WALERA_MAX_STREAMS_PER_USER=7",
		"WALERA_LOG_LEVEL=Debug",
	)
	env[1] = "WALERA_AUTH_URL=http://auth:8000"
	cfg, err := LoadConfig(env, writeConfig(t, "[aliases]\n'public.a' = 'orders'\n'public.Item' = 'items'\n'public.item' = 'old_items'"))
	if err != nil {
		t.Fatalf("LoadConfig: %v", err)
	}
	if cfg.Addr != "127.0.0.1:9000" || cfg.WAL.PublicationName != "pub_x" ||
		strings.Join(cfg.WAL.Tables, ",") != "public.a,public.b" ||
		cfg.Auth.Secret != "0123456789abcdef0123456789abcdef" ||
		cfg.Auth.ForwardedCookies[0] != "session" ||
		cfg.Auth.ForwardedHeaders[0] != "X-Api-Key" || !cfg.Auth.AllowPlaintext ||
		cfg.Limits.GlobalConcurrent != 200 || !cfg.connectionsSet || cfg.Limits.PerUserConcurrentMax != 7 || cfg.LogLevel != zerolog.DebugLevel {
		t.Errorf("parsed wrong: %+v", cfg)
	}
	// InitializeApp passes this on as it is, so a field left out or wrong shows here.
	aliases := wal.Aliases{"public.a": "orders", "public.Item": "items", "public.item": "old_items"} // matched exactly, so not folded
	if want := (sse.Config{
		CORSOrigins:       []string{"https://app.example"},
		HeartbeatInterval: 15 * time.Second,
		WriteTimeout:      5 * time.Second,
		ExactBuffer:       64,
		WildcardBuffer:    512,
		DefaultTTL:        90 * time.Second,
		ForwardedHeaders:  []string{"X-Api-Key"},
		Aliases:           aliases,
	}); !reflect.DeepEqual(cfg.SSE, want) || !maps.Equal(cfg.WAL.Aliases, aliases) {
		t.Errorf("SSE = %+v, WAL aliases %v; want %+v and the same aliases", cfg.SSE, cfg.WAL.Aliases, want)
	}
	for field, value := range reflect.ValueOf(cfg.SSE).Fields() {
		if value.IsZero() {
			t.Errorf("sse.Config.%s is never set", field.Name)
		}
	}
}

func TestLoadConfig_RequiredVars(t *testing.T) {
	_, err := LoadConfig([]string{"PATH=/usr/bin"}, "")
	for _, want := range []string{"WALERA_DATABASE_URL", "WALERA_AUTH_URL is required", "WALERA_AUTH_SECRET is required"} {
		if err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("err = %v; want %q", err, want)
		}
	}
}

// Unknown variables must fail loudly, naming the variable but never echoing
// its value.
func TestLoadConfig_RejectsUnknownVars(t *testing.T) {
	env := append(baseEnv(),
		"WALERA_AUTH_BACKEND_URL=https://old.example",
		"WALERA_WAL_PUBLICATION_NAME=secretish-value",
	)
	_, err := LoadConfig(env, "")
	if err == nil {
		t.Fatal("err = nil; want unknown-variable rejection")
	}
	for _, name := range []string{"WALERA_AUTH_BACKEND_URL", "WALERA_WAL_PUBLICATION_NAME"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("err = %q; want it to name %s", err, name)
		}
	}
	if strings.Contains(err.Error(), "secretish-value") {
		t.Errorf("err = %q; must not echo values", err)
	}
}

func TestLoadConfig_InvalidDSNRedactsPassword(t *testing.T) {
	for _, dsn := range []string{
		"postgres://walera:s3cret@db:notaport/app",
		"postgres://walera@db:99999999/app?password=s3cret",
		"postgresql://walera@db/app?password=s3cret&sslmode=bogus",
		"postgres://walera@db/app?password=s3cret&default_query_exec_mode=bogus", // only pgx.ParseConfig refuses it
		"host=db user=walera password=s3cret dbname=app",
		"mysql://walera:s3cret@db/app",
	} {
		t.Run(dsn, func(t *testing.T) {
			env := baseEnv()
			env[0] = "WALERA_DATABASE_URL=" + dsn
			_, err := LoadConfig(env, "")
			if err == nil {
				t.Fatal("err = nil; want invalid DSN error")
			}
			if strings.Contains(err.Error(), "s3cret") {
				t.Fatalf("err = %q; leaked password", err)
			}
			if !strings.Contains(err.Error(), "WALERA_DATABASE_URL") {
				t.Fatalf("err = %q; want the variable named", err)
			}
		})
	}
}

func TestLoadConfig_DSNRequiresPostgresScheme(t *testing.T) {
	for _, dsn := range []string{"host=db user=walera dbname=app", "mysql://db/app", "db:5432/app"} {
		env := baseEnv()
		env[0] = "WALERA_DATABASE_URL=" + dsn
		_, err := LoadConfig(env, "")
		if err == nil || !strings.Contains(err.Error(), "WALERA_DATABASE_URL must be a postgres:// URL") {
			t.Fatalf("%q: err = %v; want scheme error", dsn, err)
		}
	}
	for _, dsn := range []string{"postgres://db/app", "postgresql://db/app"} {
		env := baseEnv()
		env[0] = "WALERA_DATABASE_URL=" + dsn
		if _, err := LoadConfig(env, ""); err != nil {
			t.Fatalf("%q: %v", dsn, err)
		}
	}
}

func TestLoadConfig_NamesInvalidListEntry(t *testing.T) {
	_, err := LoadConfig(append(baseEnv(),
		"WALERA_AUTH_FORWARD_COOKIES=session_id,bad name", "WALERA_AUTH_FORWARD_HEADERS=X-Trace,bad name"), "")
	for _, want := range []string{"WALERA_AUTH_FORWARD_COOKIES entry 2", "WALERA_AUTH_FORWARD_HEADERS entry 2"} {
		if err == nil || !strings.Contains(err.Error(), want) || strings.Contains(err.Error(), "entry 1") {
			t.Errorf("err = %v; want %q, the valid entry accepted", err, want)
		}
	}
}

func TestLoadConfig_PlaintextAuthURLNeedsOptIn(t *testing.T) {
	env := baseEnv()
	env[1] = "WALERA_AUTH_URL=http://auth:8000"
	_, err := LoadConfig(env, "")
	if err == nil || !strings.Contains(err.Error(), "WALERA_AUTH_ALLOW_PLAINTEXT=1") {
		t.Fatalf("err = %v; want https requirement naming WALERA_AUTH_ALLOW_PLAINTEXT=1", err)
	}
}

// Invalid values are reported by variable name only; the value itself could
// be a secret pasted into the wrong variable.
func TestLoadConfig_InvalidValuesNotEchoed(t *testing.T) {
	const secret = "hunter2secret"
	for _, kv := range []string{
		"WALERA_AUTH_URL=ftp://u:" + secret + "@auth",
		"WALERA_ADDR=" + secret,
		"WALERA_PUBLICATION=" + secret + "-x",
		"WALERA_TABLES=" + secret,
		"WALERA_CORS_ORIGINS=" + secret,
		"WALERA_AUTH_TTL=" + secret,
		"WALERA_AUTH_FORWARD_COOKIES=" + secret + ";",
		"WALERA_AUTH_FORWARD_HEADERS=" + secret + " x",
		"WALERA_AUTH_ALLOW_PLAINTEXT=" + secret,
		"WALERA_MAX_CONNECTIONS=" + secret,
		"WALERA_MAX_STREAMS_PER_USER=" + secret,
		"WALERA_LOG_LEVEL=" + secret,
		"WALERA_AUTH_TTL=500ms",
		"WALERA_MAX_CONNECTIONS=0",
		"WALERA_MAX_STREAMS_PER_USER=-5",
		"WALERA_ADDR=:0",
		"WALERA_ADDR=:99999",
	} {
		name, _, _ := strings.Cut(kv, "=")
		t.Run(kv, func(t *testing.T) {
			_, err := LoadConfig(append(baseEnv(), kv), "")
			if err == nil || !strings.Contains(err.Error(), name) {
				t.Fatalf("err = %v; want an error naming %s", err, name)
			}
			if strings.Contains(err.Error(), secret) {
				t.Fatalf("err = %q; echoed the value", err)
			}
		})
	}
}

func TestLoadConfig_CORSOriginsThatNeverMatch(t *testing.T) {
	for origin, problem := range map[string]string{
		"https://*.example.com": "no wildcards",
		"https://пример.рф":     "punycode",
		"*":                     "not a valid URL",
	} {
		_, err := LoadConfig(append(baseEnv(), "WALERA_CORS_ORIGINS=https://ok.example,"+origin), "")
		if err == nil || !strings.Contains(err.Error(), "WALERA_CORS_ORIGINS entry 2") || !strings.Contains(err.Error(), problem) || strings.Contains(err.Error(), origin) {
			t.Errorf("err = %v; want entry 2 refused with %q and without its value", err, problem)
		}
	}
}

func TestLoadConfig_CORSOriginsAsBrowsersSendThem(t *testing.T) {
	for origin, want := range map[string]string{
		"https://a.example:443":         "https://a.example",
		"http://b.example:80":           "http://b.example",
		"https://c.example:80":          "https://c.example:80",
		"https://[::1]:443":             "https://[::1]",
		"http://[::80]":                 "http://[::80]",
		"http://localhost:8081":         "http://localhost:8081",
		"capacitor://localhost":         "capacitor://localhost",
		"tauri://localhost":             "tauri://localhost",
		"app://-":                       "app://-",
		"https://xn--e1afmkfd.xn--p1ai": "https://xn--e1afmkfd.xn--p1ai",
	} {
		cfg, err := LoadConfig(append(baseEnv(), "WALERA_CORS_ORIGINS="+origin), "")
		if err != nil {
			t.Errorf("%s: %v", origin, err)
		} else if !slices.Equal(cfg.SSE.CORSOrigins, []string{want}) {
			t.Errorf("%s became %v; want %s", origin, cfg.SSE.CORSOrigins, want)
		}
	}
}

// Kubernetes injects service-link variables for a Service named "walera" into
// every pod; they must not trip the unknown-variable check.
func TestLoadConfig_IgnoresKubernetesServiceLinks(t *testing.T) {
	env := append(baseEnv(),
		"WALERA_SERVICE_HOST=10.0.0.1",
		"WALERA_SERVICE_PORT=8080",
		"WALERA_SERVICE_PORT_HTTP=8080",
		"WALERA_PORT=tcp://10.0.0.1:8080",
		"WALERA_PORT_8080_TCP=tcp://10.0.0.1:8080",
		"WALERA_PORT_8080_TCP_PROTO=tcp",
		"WALERA_PORT_8080_TCP_PORT=8080",
		"WALERA_PORT_8080_TCP_ADDR=10.0.0.1",
		"WALERA_PORT_53_UDP_ADDR=10.0.0.1",
		"WALERA_PORT_9_SCTP=sctp://10.0.0.1:9",
		// Services named walera-<something>, e.g. `helm install walera bitnami/postgresql`.
		"WALERA_POSTGRESQL_SERVICE_HOST=10.0.0.2",
		"WALERA_POSTGRESQL_SERVICE_PORT=5432",
		"WALERA_POSTGRESQL_SERVICE_PORT_TCP_POSTGRESQL=5432",
		"WALERA_POSTGRESQL_PORT=tcp://10.0.0.2:5432",
		"WALERA_POSTGRESQL_PORT_5432_TCP=tcp://10.0.0.2:5432",
		"WALERA_POSTGRESQL_PORT_5432_TCP_PROTO=tcp",
		"WALERA_POSTGRESQL_PORT_5432_TCP_PORT=5432",
		"WALERA_POSTGRESQL_PORT_5432_TCP_ADDR=10.0.0.2",
		"WALERA_AUTH_SERVICE_PORT=8000",
		"WALERA_HEADLESS_PORT_8080_TCP=tcp://10.0.0.3:8080",
		"WALERA_POSTGRESQL_HL_PORT_5432_UDP_ADDR=10.0.0.4",
	)
	if _, err := LoadConfig(env, ""); err != nil {
		t.Fatalf("LoadConfig with service links: %v", err)
	}
}

func TestLoadConfig_RejectsServiceLinkNearMisses(t *testing.T) {
	for _, name := range []string{
		"WALERA_PORTS", "WALERA_SERVICE", "WALERA_SERVICE_HOSTNAME",
		"WALERA_PORT_HTTP", "WALERA_PORT_8080_HTTP", "WALERA_PORT_8080_TCP_HOST",
		"WALERA_SERVICE_PORT_", "WALERA_PORT_8080_TCP_PORT_X",
		"WALERA_POSTGRESQL_PORTS", "WALERA_POSTGRESQL_SERVICE", "WALERA_X_PORT_5432_HTTP",
		"WALERA__SERVICE_HOST", "WALERA_PUBLICATIONS", "WALERA_DATABASE_URL_PORT_X",
	} {
		t.Run(name, func(t *testing.T) {
			_, err := LoadConfig(append(baseEnv(), name+"=x"), "")
			if err == nil || !strings.Contains(err.Error(), "unknown environment variables: "+name) {
				t.Fatalf("err = %v; want %s rejected as unknown", err, name)
			}
		})
	}
}

func TestLoadConfig_ErrorPrefixOnce(t *testing.T) {
	_, err := LoadConfig(append(baseEnv(), "WALERA_AUTH_TTL=soon", "WALERA_PUBLICATION=bad-name"), "")
	if err == nil {
		t.Fatal("err = nil; want validation error")
	}
	if !strings.HasPrefix(err.Error(), "config: ") || strings.Count(err.Error(), "config: ") != 1 {
		t.Fatalf("err = %q; want exactly one leading \"config: \" prefix", err)
	}
}
