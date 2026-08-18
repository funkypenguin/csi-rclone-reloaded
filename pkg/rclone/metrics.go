package rclone

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"k8s.io/klog"
)

// Hand-rolled Prometheus text exposition. Deliberate: client_golang v0.9.2 is
// in the module graph (indirect via csi-lib-utils) but wiring GaugeFunc/
// promhttp through the 2019-era dependency pins buys little for four gauges
// and a handful of counters; the cost of hand-rolling is carried here in one
// place, with proper label escaping below. Counters are atomics bumped at the
// interesting driver events; gauges are computed at scrape time from /proc so
// they can never drift from reality.
var (
	metricMountsTotal          int64 // successful rclone mount launches
	metricMountFailuresTotal   int64 // rclone mount launch failures (incl. no-mount-appeared)
	metricRemountsTotal        int64 // dead mounts detached + remounted (self-heals)
	metricHungProbesTotal      int64 // probes that hit the deadline (hung FUSE)
	metricSweeperUnmountsTotal int64 // idle staged mounts reaped by the sweeper
	metricCacheOrphansRemoved  int64 // orphaned per-remote cache dirs deleted
	metricCacheTrimmedBytes    int64 // bytes deleted by the size-pressure trim
	metricLastSweepUnix        int64 // unix ts of the last completed sweep

	cacheBytesMu sync.RWMutex
	cacheBytes   = map[string]int64{} // remote -> cached bytes, updated each cache scan
)

// metricsAddr: explicit CSI_RCLONE_METRICS_ADDR wins; otherwise bind the pod
// IP (downward API). The nodeplugin is hostNetwork on nodes with PUBLIC
// interfaces — binding the pod IP (the node's k8s-internal IP) keeps tenant
// remote names off the internet while Prometheus, which scrapes the pod IP,
// still reaches it. Wildcard is the last resort (controller pods, tests).
func metricsAddr() string {
	if v := os.Getenv("CSI_RCLONE_METRICS_ADDR"); v != "" {
		return v
	}
	if ip := os.Getenv("POD_IP"); ip != "" {
		return ip + ":9809"
	}
	return ":9809"
}

// escapeLabel escapes a Prometheus label value per the exposition format:
// backslash, double-quote and newline. (Go's %q is NOT equivalent — it emits
// \xNN/\uNNNN forms the Prometheus parser rejects.)
func escapeLabel(v string) string {
	r := strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)
	return r.Replace(v)
}

// ServeMetrics exposes /metrics. A bind failure (port in use) is logged and
// tolerated — metrics are never worth blocking the driver for.
func ServeMetrics() {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		staged, binds := countStagedAndBinds()
		daemons, duplicates := countRcloneDaemons()
		usedRatio := 0.0
		if total, used, ok := cachePartitionUsage(); ok {
			usedRatio = float64(used) / float64(total)
		}

		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")

		type metric struct {
			name, kind, help string
			value            string
		}
		metrics := []metric{
			{"csi_rclone_staged_mounts", "gauge", "fuse.rclone mounts at kubelet staging paths", fmt.Sprintf("%d", staged)},
			{"csi_rclone_pod_bind_mounts", "gauge", "fuse.rclone mounts under pod volume paths", fmt.Sprintf("%d", binds)},
			{"csi_rclone_mount_daemons", "gauge", "running rclone mount daemon processes", fmt.Sprintf("%d", daemons)},
			{"csi_rclone_duplicate_mount_daemons", "gauge", "daemons sharing a mount target with another daemon (should be 0; >0 means stacked mounts)", fmt.Sprintf("%d", duplicates)},
			{"csi_rclone_mounts_total", "counter", "successful rclone mount launches", fmt.Sprintf("%d", atomic.LoadInt64(&metricMountsTotal))},
			{"csi_rclone_mount_failures_total", "counter", "failed rclone mount launches", fmt.Sprintf("%d", atomic.LoadInt64(&metricMountFailuresTotal))},
			{"csi_rclone_remounts_total", "counter", "dead mounts detached and remounted (self-heals)", fmt.Sprintf("%d", atomic.LoadInt64(&metricRemountsTotal))},
			{"csi_rclone_hung_probes_total", "counter", "mount probes that hit the hang deadline", fmt.Sprintf("%d", atomic.LoadInt64(&metricHungProbesTotal))},
			{"csi_rclone_sweeper_unmounts_total", "counter", "idle staged mounts reaped by the sweeper", fmt.Sprintf("%d", atomic.LoadInt64(&metricSweeperUnmountsTotal))},
			{"csi_rclone_cache_orphan_dirs_removed_total", "counter", "orphaned per-remote cache dirs deleted", fmt.Sprintf("%d", atomic.LoadInt64(&metricCacheOrphansRemoved))},
			{"csi_rclone_cache_trimmed_bytes_total", "counter", "bytes deleted by the disk-pressure cache trim", fmt.Sprintf("%d", atomic.LoadInt64(&metricCacheTrimmedBytes))},
			{"csi_rclone_cache_partition_used_ratio", "gauge", "used fraction (df semantics) of the filesystem holding the VFS cache", fmt.Sprintf("%.4f", usedRatio)},
			{"csi_rclone_last_sweep_timestamp_seconds", "gauge", "unix time of the last completed maintenance sweep", fmt.Sprintf("%d", atomic.LoadInt64(&metricLastSweepUnix))},
		}
		for _, m := range metrics {
			fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n%s %s\n", m.name, m.help, m.name, m.kind, m.name, m.value)
		}

		cacheBytesMu.RLock()
		remotes := make([]string, 0, len(cacheBytes))
		for r := range cacheBytes {
			remotes = append(remotes, r)
		}
		sort.Strings(remotes)
		fmt.Fprintf(w, "# HELP csi_rclone_cache_bytes VFS cache bytes per remote (updated each cache scan)\n# TYPE csi_rclone_cache_bytes gauge\n")
		for _, r := range remotes {
			fmt.Fprintf(w, "csi_rclone_cache_bytes{remote=\"%s\"} %d\n", escapeLabel(r), cacheBytes[r])
		}
		cacheBytesMu.RUnlock()
	})

	addr := metricsAddr()
	if err := http.ListenAndServe(addr, mux); err != nil {
		klog.Warningf("metrics server on %s failed (continuing without metrics): %v", addr, err)
	}
}

// countStagedAndBinds returns (staged, podBind) fuse.rclone mount counts,
// sharing the sweeper's classification rule.
func countStagedAndBinds() (int, int) {
	entries, err := listFuseRcloneMounts()
	if err != nil {
		return 0, 0
	}
	staged, bindsBySource := classifyMounts(entries)
	binds := 0
	for _, n := range bindsBySource {
		binds += n
	}
	return len(staged), binds
}

// Daemon counting scans /proc; cache the result briefly so scrape frequency
// doesn't multiply the syscall cost.
var (
	daemonCountMu   sync.Mutex
	daemonCountAt   time.Time
	daemonCountN    int
	daemonCountDups int
)

// countRcloneDaemons counts `rclone mount` processes visible in this
// container's pid namespace (the daemons are our forked children), and how
// many of them share a mount target with another daemon. Duplicates should
// always be 0 — stacked daemons on one mountpoint was the failure mode of
// both the --daemon fork race and the EIO misclassification bug, and it is
// invisible in the mount table (stacked mounts show once).
func countRcloneDaemons() (int, int) {
	daemonCountMu.Lock()
	defer daemonCountMu.Unlock()
	if time.Since(daemonCountAt) < 15*time.Second {
		return daemonCountN, daemonCountDups
	}

	procs, err := filepath.Glob("/proc/[0-9]*/cmdline")
	if err != nil {
		return 0, 0
	}
	n := 0
	targets := map[string]int{}
	for _, p := range procs {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		args := strings.Split(string(raw), "\x00")
		if len(args) >= 2 && strings.HasSuffix(args[0], "rclone") && args[1] == "mount" {
			n++
			if len(args) >= 4 {
				targets[args[3]]++
			}
		}
	}
	duplicates := 0
	for _, c := range targets {
		if c > 1 {
			duplicates += c - 1
		}
	}
	daemonCountAt, daemonCountN, daemonCountDups = time.Now(), n, duplicates
	return n, duplicates
}
