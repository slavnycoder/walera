package limits

import (
	"errors"
	"fmt"
)

type Config struct {
	GlobalConcurrent int

	PerUserConcurrentMax int
}

// Defaults are Walera's admission limits, each per instance. Only
// WALERA_MAX_CONNECTIONS and WALERA_MAX_STREAMS_PER_USER change them.
func Defaults() Config {
	return Config{
		GlobalConcurrent:     50000,
		PerUserConcurrentMax: 100,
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

	if len(errs) > 0 {
		return fmt.Errorf("validation failed: %w", errors.Join(errs...))
	}
	return nil
}
