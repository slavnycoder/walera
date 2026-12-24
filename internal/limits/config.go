package limits

import "time"

type Config struct {
	GlobalConcurrent int

	PerUserConcurrentMax int

	// OpeningMax is how many streams may open at once with the same
	// credentials; the rest wait up to OpenWait. Together they are at most
	// PerUserConcurrentMax.
	OpeningMax int
	OpenWait   time.Duration

	// OpeningGlobalMax is how many streams may open at once in all: clients can
	// vary the credentials, and every answer of the backend is held in memory.
	OpeningGlobalMax int
}

// Defaults are Walera's admission limits, each per instance. Only
// WALERA_MAX_CONNECTIONS, WALERA_MAX_STREAMS_PER_USER and app.FitMemory change them.
func Defaults() Config {
	return Config{
		GlobalConcurrent:     50000,
		PerUserConcurrentMax: 100,
		OpeningMax:           10,
		OpenWait:             10 * time.Second,
		OpeningGlobalMax:     200,
	}
}
