package main

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const label = "walera-bench"

type container struct{ id, cgroup string }

func docker(ctx context.Context, args ...string) (string, error) {
	out, err := exec.CommandContext(ctx, "docker", args...).CombinedOutput()
	if err != nil {
		return "", fmt.Errorf("docker %s: %w: %s", args[0], err, bytes.TrimSpace(out))
	}
	return strings.TrimSpace(string(out)), nil
}

// runContainer uses the host's network: a bridge would add its own cost.
func runContainer(ctx context.Context, cpus, memory string, args ...string) (*container, error) {
	id, err := docker(ctx, append([]string{
		"run", "-d", "--label", label, "--network", "host", "--ulimit", "nofile=200000:200000",
		"--cpuset-cpus", cpus, "--memory", memory, "--memory-swap", memory,
	}, args...)...)
	if err != nil {
		return nil, err
	}
	id = id[strings.LastIndexByte(id, '\n')+1:] // a pull prints its progress first
	return &container{id: id, cgroup: "/sys/fs/cgroup/system.slice/docker-" + id + ".scope"}, nil
}

func (c *container) remove() { _, _ = docker(context.Background(), "rm", "-fv", c.id) }

// removeLeftovers cleans up after a run that was killed.
func removeLeftovers(ctx context.Context) error {
	ids, err := docker(ctx, "ps", "-aq", "--filter", "label="+label)
	if err != nil || ids == "" {
		return err
	}
	_, err = docker(ctx, append([]string{"rm", "-fv"}, strings.Fields(ids)...)...)
	return err
}

// state is how the container ended, or "" while it runs.
func (c *container) state(ctx context.Context) string {
	out, err := docker(ctx, "inspect", "-f", "{{.State.Running}} {{.State.OOMKilled}} {{.State.ExitCode}}", c.id)
	switch f := strings.Fields(out); {
	case err != nil:
		return err.Error()
	case f[0] == "true":
		return ""
	case f[1] == "true":
		return "out of memory"
	default:
		return "exited with " + f[2]
	}
}

// field reads a "name value" line of a cgroup file, or a file with one value.
func (c *container) field(file, name string) int64 {
	raw, _ := os.ReadFile(filepath.Join(c.cgroup, file))
	for line := range strings.Lines(string(raw)) {
		f := strings.Fields(line)
		if name == "" || f[0] == name {
			n, _ := strconv.ParseInt(f[len(f)-1], 10, 64)
			return n
		}
	}
	return 0
}

func (c *container) cpu() time.Duration {
	return time.Duration(c.field("cpu.stat", "usage_usec")) * time.Microsecond
}

func (c *container) peakMB() int64 { return c.field("memory.peak", "") >> 20 }

// walsenderCPU finds the replication process of this container.
func (c *container) walsenderCPU() time.Duration {
	pids, _ := os.ReadFile(filepath.Join(c.cgroup, "cgroup.procs"))
	for pid := range strings.FieldsSeq(string(pids)) {
		cmd, _ := os.ReadFile("/proc/" + pid + "/cmdline")
		if !bytes.HasPrefix(cmd, []byte("postgres: walsender")) {
			continue
		}
		stat, _ := os.ReadFile("/proc/" + pid + "/stat")
		f := strings.Fields(string(stat[bytes.LastIndexByte(stat, ')')+1:]))
		if len(f) < 13 {
			return 0
		}
		return ticks(f[11]) + ticks(f[12]) // utime and stime
	}
	return 0
}

// ticks are 1/100 s on every Linux the stand meets (USER_HZ).
func ticks(s string) time.Duration {
	n, _ := strconv.ParseInt(s, 10, 64)
	return time.Duration(n) * 10 * time.Millisecond
}

// cpuNames turns "0,2-3" into the names of /proc/stat.
func cpuNames(cpus string) (map[string]bool, error) {
	want := make(map[string]bool)
	for part := range strings.SplitSeq(cpus, ",") {
		lo, hi, ok := strings.Cut(part, "-")
		if !ok {
			hi = lo
		}
		a, err1 := strconv.Atoi(lo)
		b, err2 := strconv.Atoi(hi)
		if err1 != nil || err2 != nil {
			return nil, fmt.Errorf("CPU list %q", cpus)
		}
		for ; a <= b; a++ {
			want["cpu"+strconv.Itoa(a)] = true
		}
	}
	return want, nil
}

func countCPUs(cpus string) int {
	names, _ := cpuNames(cpus)
	return len(names)
}

// busy is the time the given CPUs were not idle, whoever used them.
func busy(cpus string) (time.Duration, error) {
	want, err := cpuNames(cpus)
	if err != nil {
		return 0, err
	}
	f, err := os.Open("/proc/stat")
	if err != nil {
		return 0, err
	}
	defer f.Close()
	var total time.Duration
	for lines := bufio.NewScanner(f); lines.Scan(); {
		v := strings.Fields(lines.Text())
		if len(v) < 9 || !want[v[0]] {
			continue
		}
		for _, i := range []int{1, 2, 3, 6, 7, 8} { // all but idle and iowait
			total += ticks(v[i])
		}
	}
	return total, nil
}
