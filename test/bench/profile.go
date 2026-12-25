//go:build linux

package main

import (
	"context"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"strconv"
	"time"
)

// roles are the parts of Walera a CPU second is charged to. The first three are
// one goroutine, one goroutine and one goroutine a stream.
var roles = map[string]string{
	"reader":   `wal\.\(\*Reader\)\.runLoop`,
	"router":   `router\.\(\*Broadcaster\)\.Ingest`,
	"streams":  `sse\.\(\*Handler\)\.stream$`,
	"opening":  `sse\.\(\*Handler\)\.fetchSession`,
	"refresh":  `auth\.\(\*Session\)\.RefreshLoop`,
	"gc":       `runtime\.gcBgMarkWorker|runtime\.gcAssistAlloc|runtime\.bgsweep`,
	"syscalls": `syscall\.RawSyscall6|runtime/internal/syscall\.Syscall6|internal/runtime/syscall.*\.Syscall6`,
}

func save(ctx context.Context, url, file string) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	out, err := os.Create(file)
	if err != nil {
		return err
	}
	defer out.Close()
	_, err = io.Copy(out, resp.Body)
	return err
}

func saveProfiles(ctx context.Context, dir string) {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	for _, name := range []string{"heap", "mutex", "block", "goroutine"} {
		// A dead server has no profiles; the result tells how it died.
		_ = save(ctx, "http://"+pprofAddr+"/debug/pprof/"+name, filepath.Join(dir, name+".pprof"))
	}
}

// cpuRoles takes a CPU profile and returns the cores each role used.
func cpuRoles(ctx context.Context, file string, d time.Duration) map[string]float64 {
	ctx, cancel := context.WithTimeout(ctx, d+30*time.Second)
	defer cancel()
	url := "http://" + pprofAddr + "/debug/pprof/profile?seconds=" + strconv.Itoa(int(d.Seconds()))
	if err := save(ctx, url, file); err != nil {
		return nil
	}
	cores := make(map[string]float64)
	for role, focus := range roles {
		out, err := exec.CommandContext(ctx, "go", "tool", "pprof", "-top", "-nodecount=100000", "-nodefraction=0", "-focus="+focus, file).Output()
		if err != nil {
			continue
		}
		cores[role] = round(roleCores(string(out)))
	}
	return cores
}

var (
	totalRe = regexp.MustCompile(`Total samples = \S+ \(\s*([0-9.]+)%\)`)
	focusRe = regexp.MustCompile(`accounting for \S+, +([0-9.]+)%`)
)

// roleCores reads the header of pprof's report: the share of the focused
// functions times the cores the whole process used.
func roleCores(top string) float64 {
	total, share := totalRe.FindStringSubmatch(top), focusRe.FindStringSubmatch(top)
	if total == nil || share == nil {
		return 0
	}
	t, _ := strconv.ParseFloat(total[1], 64)
	s, _ := strconv.ParseFloat(share[1], 64)
	return t / 100 * s / 100
}
