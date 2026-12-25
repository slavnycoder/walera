package app

import (
	"math"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"

	"github.com/rs/zerolog"
)

// streamMemory is what an open stream takes, garbage included, without its
// snapshot and with a small grant.
const streamMemory = 64 << 10

// FitMemory makes Walera live within the memory limit of its container: beyond it
// the kernel kills the process and every stream with it. The garbage collector
// works harder near the limit, and new streams get 503 before it is reached.
func FitMemory(cfg *AppConfig, logger zerolog.Logger) {
	self, _ := os.ReadFile("/proc/self/cgroup")
	limit := cgroupMemoryLimit("/sys/fs/cgroup", string(self))
	if limit == 0 {
		return
	}
	if os.Getenv("GOMEMLIMIT") == "" { // the Go runtime has read it itself
		debug.SetMemoryLimit(usable(limit))
	}
	fitConnections(cfg, limit, logger)
}

// usable leaves a tenth for what the Go runtime does not count, such as socket buffers.
func usable(limit int64) int64 { return limit / 10 * 9 }

func fitConnections(cfg *AppConfig, limit int64, logger zerolog.Logger) {
	fit := int(usable(limit) / streamMemory)
	if cfg.Limits.GlobalConcurrent <= fit {
		return
	}
	if cfg.connectionsSet {
		logger.Warn().Int("connections", cfg.Limits.GlobalConcurrent).Int("fit", fit).Int64("memory_bytes", limit).
			Msg("WALERA_MAX_CONNECTIONS does not fit the memory limit: Walera may run out of memory")
		return
	}
	cfg.Limits.GlobalConcurrent = fit
	logger.Info().Int("connections", fit).Int64("memory_bytes", limit).
		Msg("the memory limit allows fewer connections; set WALERA_MAX_CONNECTIONS to choose the number")
}

// cgroupMemoryLimit is the lowest limit on the way from the process's group to
// the root, or 0. self is /proc/self/cgroup.
func cgroupMemoryLimit(root, self string) int64 {
	lowest := int64(math.MaxInt64)
	read := func(file string) {
		raw, _ := os.ReadFile(file) //nolint:gosec // G304: a path of the kernel
		if n, err := strconv.ParseInt(strings.TrimSpace(string(raw)), 10, 64); err == nil && n > 0 {
			lowest = min(lowest, n)
		}
	}
	_, group, _ := strings.Cut(self, "0::") // the line of cgroup v2; v1 may have others around it
	group, _, _ = strings.Cut(group, "\n")
	group = filepath.Join("/", group) // cleaned first: it can start with /..
	for dir := filepath.Join(root, group); len(dir) >= len(root); dir = filepath.Dir(dir) {
		read(filepath.Join(dir, "memory.max"))
	}
	read(filepath.Join(root, "memory/memory.limit_in_bytes")) // cgroup v1, as a container sees it
	if lowest >= 1<<60 {                                      // v1 writes "no limit" as a huge number
		return 0
	}
	return lowest
}
