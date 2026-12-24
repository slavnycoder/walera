package router

type Config struct {
	MaxChangesPerTx int
}

// Defaults are Walera's fixed routing parameters; they are not configurable.
func Defaults() Config {
	return Config{MaxChangesPerTx: 10000}
}
