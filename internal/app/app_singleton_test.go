package app

import (
	"reflect"
	"testing"
	"time"

	"github.com/rs/zerolog"

	"github.com/walera/walera/internal/auth"
	"github.com/walera/walera/internal/limits"
	"github.com/walera/walera/internal/router"
	"github.com/walera/walera/internal/wal"
)

func TestApp_MetricsRegistrySingleton(t *testing.T) {
	t.Parallel()

	cfg := newSingletonTestConfig(t)
	logger := zerolog.Nop()

	a := InitializeApp(*cfg, logger)

	want := a.Metrics
	if want == nil {
		t.Fatal("a.Metrics is nil — InitializeApp did not construct the metrics registry")
	}

	if got := a.AuthClient.Metrics(); got != want {
		t.Errorf("AuthClient.Metrics() = %p; want %p", got, want)
	}
	if got := a.RouterIndex.Metrics(); got != want {
		t.Errorf("RouterIndex.Metrics() = %p; want %p", got, want)
	}
}

// Read by reflection: without PostgreSQL every stream gets a 503 before the check.
func TestInitializeApp_HandlerKnowsAliases(t *testing.T) {
	t.Parallel()
	cfg := newSingletonTestConfig(t)
	cfg.WAL.Aliases = wal.Aliases{"public.shop_order": "orders"}

	a := InitializeApp(*cfg, zerolog.Nop())

	if n := reflect.ValueOf(a.SSEHandler).Elem().FieldByName("cfg").FieldByName("Aliases").Len(); n != 1 {
		t.Errorf("the SSE handler has %d aliases; want 1", n)
	}
}

func newSingletonTestConfig(t *testing.T) *AppConfig {
	t.Helper()
	return &AppConfig{
		Log: LogConfig{Level: "info"},
		HTTP: HTTPConfig{
			Addr:            ":0",
			MaxPayloadBytes: 10 * 1024 * 1024,
			WriteTimeout:    5 * time.Second,
			MaxHeaderBytes:  16 * 1024,
			H2CEnabled:      false,
		},
		WAL: wal.Config{
			PostgresDSN:     "postgres://a:b@127.0.0.1:1/db",
			ReplicationDSN:  "postgres://r:b@127.0.0.1:1/db?replication=database",
			PublicationName: "walera_pub",
			SlotNamePrefix:  "walera",
			SlotHeadroomMin: 1,
		},
		Router: router.Config{
			HeartbeatInterval: 30 * time.Second,
			ExactBuffer:       64,
			WildcardBuffer:    512,
		},
		Auth: auth.Config{
			BackendURL:        "https://auth.example/test",
			DefaultTTLSeconds: 60,
			RequestTimeout:    5 * time.Second,
		},
		Limits: limits.Config{
			GlobalConcurrent: 50000,
		},
		Shutdown: ShutdownConfig{
			Deadline: ShutdownDeadline(10 * time.Second),
		},
	}
}
