package app

import (
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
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
	a.RouterIndex.Register(router.NewSubscriber(router.SubscriberConfig{Kind: router.KindExact}))
	var m dto.Metric
	if err := want.SubscribersActive("exact").Write(&m); err != nil || m.GetGauge().GetValue() != 1 {
		t.Errorf("the router's subscriber is not counted in a.Metrics: %v, %v", m.GetGauge(), err)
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
