package router

import "time"

type Config struct {
	ExactBuffer int

	WildcardBuffer int

	MaxChangesPerTx int

	HeartbeatInterval time.Duration
}

// Defaults are Walera's fixed routing parameters; they are not configurable.
func Defaults() Config {
	return Config{
		ExactBuffer:       64,
		WildcardBuffer:    512,
		MaxChangesPerTx:   10000,
		HeartbeatInterval: 15 * time.Second,
	}
}
