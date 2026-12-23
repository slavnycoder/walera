package limits

import (
	"errors"
	"fmt"
	"time"
)

type Config struct {
	GlobalConcurrent int

	PerUserConcurrentMax int

	// OpeningMax is how many streams may open at once with the same
	// credentials; the rest wait up to OpenWait. Together they are at most
	// PerUserConcurrentMax.
	OpeningMax int
	OpenWait   time.Duration
}

// Defaults are Walera's admission limits, each per instance. Only
// WALERA_MAX_CONNECTIONS and WALERA_MAX_STREAMS_PER_USER change them.
func Defaults() Config {
	return Config{
		GlobalConcurrent:     50000,
		PerUserConcurrentMax: 100,
		OpeningMax:           10,
		OpenWait:             10 * time.Second,
	}
}

func (c Config) Validate() error {
	var errs []error
	if c.GlobalConcurrent <= 0 {
		errs = append(errs, errors.New("WALERA_MAX_CONNECTIONS must be > 0"))
	}
	if c.PerUserConcurrentMax <= 0 {
		errs = append(errs, errors.New("WALERA_MAX_STREAMS_PER_USER must be > 0"))
	}
	if c.OpeningMax <= 0 {
		errs = append(errs, errors.New("limits: opening limit must be > 0"))
	}
	if c.OpenWait <= 0 {
		errs = append(errs, errors.New("limits: open wait must be > 0"))
	}

	if len(errs) > 0 {
		return fmt.Errorf("validation failed: %w", errors.Join(errs...))
	}
	return nil
}
