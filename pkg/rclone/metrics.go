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
	"syscall"

	"k8s.io/klog"
)

// Hand-rolled Prometheus text exposition — the vendored module tree is ancient
// (k8s 1.13 era) and pulling in client_golang would fight it. Counters are
// atomics bumped at the interesting driver events; gauges are computed at
// scrape time from /proc so they can never drift from reality.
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
	cacheBytes   = map[string]int64{} // remote -> cached bytes, updated each sweep
)

func metricsAddr() string {
	if v := os.Getenv("CSI_RCLONE_METRICS_ADDR"); v != "" {
		return v
	}
	return ":9809"
}

// ServeMetrics exposes /metrics. A bind failure (port in use, e.g. two
// hostNetwork pods) is logged and tolerated — metrics are never worth
// blocking the driver for.
func ServeMetrics() {
	mux := http.NewServeMux()
	mux.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		staged, binds := countRcloneMounts()
		daemons := countRcloneDaemons()
		usedRatio := cachePartitionUsedRatio()

		fmt.Fprintf(w, "# HELP csi_rclone_staged_mounts fuse.rclone mounts at kubelet staging paths\n# TYPE csi_rclone_staged_mounts gauge\ncsi_rclone_staged_mounts %d\n", staged)
		fmt.Fprintf(w, "# HELP csi_rclone_pod_bind_mounts fuse.rclone mounts under pod volume paths\n# TYPE csi_rclone_pod_bind_mounts gauge\ncsi_rclone_pod_bind_mounts %d\n", binds)
		fmt.Fprintf(w, "# HELP csi_rclone_mount_daemons running rclone mount daemon processes\n# TYPE csi_rclone_mount_daemons gauge\ncsi_rclone_mount_daemons %d\n", daemons)
		fmt.Fprintf(w, "# TYPE csi_rclone_mounts_total counter\ncsi_rclone_mounts_total %d\n", atomic.LoadInt64(&metricMountsTotal))
		fmt.Fprintf(w, "# TYPE csi_rclone_mount_failures_total counter\ncsi_rclone_mount_failures_total %d\n", atomic.LoadInt64(&metricMountFailuresTotal))
		fmt.Fprintf(w, "# TYPE csi_rclone_remounts_total counter\ncsi_rclone_remounts_total %d\n", atomic.LoadInt64(&metricRemountsTotal))
		fmt.Fprintf(w, "# TYPE csi_rclone_hung_probes_total counter\ncsi_rclone_hung_probes_total %d\n", atomic.LoadInt64(&metricHungProbesTotal))
		fmt.Fprintf(w, "# TYPE csi_rclone_sweeper_unmounts_total counter\ncsi_rclone_sweeper_unmounts_total %d\n", atomic.LoadInt64(&metricSweeperUnmountsTotal))
		fmt.Fprintf(w, "# TYPE csi_rclone_cache_orphan_dirs_removed_total counter\ncsi_rclone_cache_orphan_dirs_removed_total %d\n", atomic.LoadInt64(&metricCacheOrphansRemoved))
		fmt.Fprintf(w, "# TYPE csi_rclone_cache_trimmed_bytes_total counter\ncsi_rclone_cache_trimmed_bytes_total %d\n", atomic.LoadInt64(&metricCacheTrimmedBytes))
		fmt.Fprintf(w, "# HELP csi_rclone_cache_partition_used_ratio used fraction of the filesystem holding the VFS cache\n# TYPE csi_rclone_cache_partition_used_ratio gauge\ncsi_rclone_cache_partition_used_ratio %.4f\n", usedRatio)
		fmt.Fprintf(w, "# TYPE csi_rclone_last_sweep_timestamp_seconds gauge\ncsi_rclone_last_sweep_timestamp_seconds %d\n", atomic.LoadInt64(&metricLastSweepUnix))

		cacheBytesMu.RLock()
		remotes := make([]string, 0, len(cacheBytes))
		for r := range cacheBytes {
			remotes = append(remotes, r)
		}
		sort.Strings(remotes)
		fmt.Fprintf(w, "# HELP csi_rclone_cache_bytes VFS cache bytes per remote (updated each sweep)\n# TYPE csi_rclone_cache_bytes gauge\n")
		for _, r := range remotes {
			fmt.Fprintf(w, "csi_rclone_cache_bytes{remote=%q} %d\n", r, cacheBytes[r])
		}
		cacheBytesMu.RUnlock()
	})

	addr := metricsAddr()
	if err := http.ListenAndServe(addr, mux); err != nil {
		klog.Warningf("metrics server on %s failed (continuing without metrics): %v", addr, err)
	}
}

// countRcloneMounts returns (staged, podBind) fuse.rclone mount counts from
// the mount table.
func countRcloneMounts() (int, int) {
	entries, err := listFuseRcloneMounts()
	if err != nil {
		return 0, 0
	}
	staged, binds := 0, 0
	for _, e := range entries {
		switch {
		case strings.HasPrefix(e.mountpoint, stagingPrefix):
			staged++
		case strings.HasPrefix(e.mountpoint, podMountPrefix):
			binds++
		}
	}
	return staged, binds
}

// countRcloneDaemons counts `rclone mount` processes visible in this
// container's pid namespace (the daemons are our forked children).
func countRcloneDaemons() int {
	procs, err := filepath.Glob("/proc/[0-9]*/cmdline")
	if err != nil {
		return 0
	}
	n := 0
	for _, p := range procs {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		args := strings.Split(string(raw), "\x00")
		if len(args) >= 2 && strings.HasSuffix(args[0], "rclone") && args[1] == "mount" {
			n++
		}
	}
	return n
}

func cachePartitionUsedRatio() float64 {
	var st syscall.Statfs_t
	if err := syscall.Statfs(cacheRoot(), &st); err != nil || st.Blocks == 0 {
		return 0
	}
	return 1 - float64(st.Bavail)/float64(st.Blocks)
}
