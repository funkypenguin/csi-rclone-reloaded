package rclone

import (
	"bufio"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"k8s.io/klog"
)

const (
	stagingPrefix  = "/var/lib/kubelet/plugins/kubernetes.io/csi/csi-rclone/"
	podMountPrefix = "/var/lib/kubelet/pods/"
)

// stagingOpsMu coordinates the sweeper with the mount handlers: stage/publish
// hold the read lock across probe+mount+bind, the sweeper holds the write
// lock across its zero-binds re-check + unmount. Without it the sweeper could
// detach a freshly staged mount in the window between a publish's health
// probe and its bind mount.
var stagingOpsMu sync.RWMutex

// Env-tunable knobs (set on the DaemonSet; defaults apply when unset) so ops
// changes don't need an image rebuild.
func envDuration(name string, def time.Duration) time.Duration {
	if v := os.Getenv(name); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
		klog.Warningf("invalid %s=%q, using default %s", name, os.Getenv(name), def)
	}
	return def
}

func envInt(name string, def int) int {
	if v := os.Getenv(name); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
		klog.Warningf("invalid %s=%q, using default %d", name, os.Getenv(name), def)
	}
	return def
}

func cacheRoot() string {
	if v := os.Getenv("CSI_RCLONE_CACHE_DIR"); v != "" {
		return v
	}
	return "/var/lib/csi-rclone/cache"
}

type fuseMount struct {
	source     string // "remote:" as rclone reports it
	mountpoint string
}

// listFuseRcloneMounts parses /proc/mounts for fuse.rclone entries. Octal
// escapes are not decoded: staging and pod paths never contain spaces, and a
// user-controlled remote name cannot influence the mountpoint paths we act on.
func listFuseRcloneMounts() ([]fuseMount, error) {
	f, err := os.Open("/proc/mounts")
	if err != nil {
		return nil, err
	}
	defer f.Close()

	var out []fuseMount
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) >= 3 && fields[2] == "fuse.rclone" {
			out = append(out, fuseMount{source: fields[0], mountpoint: fields[1]})
		}
	}
	return out, sc.Err()
}

// StartMaintenance runs the periodic sweep: reap idle staged mounts, clean
// orphaned cache dirs, trim the cache under disk pressure, refresh cache
// gauges. Runs forever; call in a goroutine.
func StartMaintenance() {
	interval := envDuration("CSI_RCLONE_SWEEP_INTERVAL", 5*time.Minute)
	graceSweeps := envInt("CSI_RCLONE_STAGING_IDLE_SWEEPS", 2)
	orphanAge := envDuration("CSI_RCLONE_CACHE_ORPHAN_AGE", 168*time.Hour)
	trimHighPct := envInt("CSI_RCLONE_CACHE_TRIM_HIGH_PCT", 85)
	trimLowPct := envInt("CSI_RCLONE_CACHE_TRIM_LOW_PCT", 80)

	klog.Infof("maintenance sweeper: interval=%s idleSweeps=%d orphanAge=%s trim=%d%%->%d%% cache=%s",
		interval, graceSweeps, orphanAge, trimHighPct, trimLowPct, cacheRoot())

	idleMisses := map[string]int{}
	for {
		time.Sleep(interval)
		sweepIdleStagedMounts(idleMisses, graceSweeps)
		cleanOrphanCacheDirs(orphanAge)
		trimCacheUnderPressure(trimHighPct, trimLowPct)
		refreshCacheGauges()
		atomic.StoreInt64(&metricLastSweepUnix, time.Now().Unix())
	}
}

// sweepIdleStagedMounts lazily unmounts staged mounts that have had zero pod
// bind mounts for graceSweeps consecutive sweeps. This reaps daemons orphaned
// by the pre-staging transition (kubelet never unstages volumes it never
// staged) without racing legitimate stage→publish sequences.
func sweepIdleStagedMounts(idleMisses map[string]int, graceSweeps int) {
	mounts, err := listFuseRcloneMounts()
	if err != nil {
		klog.Warningf("sweeper: can't read mount table: %v", err)
		return
	}

	bindsBySource := map[string]int{}
	stagedBySource := map[string]string{} // source -> staging path
	seen := map[string]bool{}
	for _, m := range mounts {
		switch {
		case strings.HasPrefix(m.mountpoint, podMountPrefix):
			bindsBySource[m.source]++
		case strings.HasPrefix(m.mountpoint, stagingPrefix):
			stagedBySource[m.source] = m.mountpoint
			seen[m.mountpoint] = true
		}
	}

	// Forget paths that are no longer staged (unstaged normally, or reaped).
	for path := range idleMisses {
		if !seen[path] {
			delete(idleMisses, path)
		}
	}

	for source, path := range stagedBySource {
		if bindsBySource[source] > 0 {
			delete(idleMisses, path)
			continue
		}
		idleMisses[path]++
		if idleMisses[path] < graceSweeps {
			klog.Infof("sweeper: staged mount %s (%s) idle %d/%d sweeps", path, source, idleMisses[path], graceSweeps)
			continue
		}

		// Re-verify under the write lock so we can't detach a mount that a
		// concurrent publish is about to bind.
		stagingOpsMu.Lock()
		still, err := listFuseRcloneMounts()
		binds := 0
		mounted := false
		if err == nil {
			for _, m := range still {
				if m.source == source && strings.HasPrefix(m.mountpoint, podMountPrefix) {
					binds++
				}
				if m.mountpoint == path {
					mounted = true
				}
			}
		}
		if err == nil && mounted && binds == 0 {
			klog.Infof("sweeper: reaping idle staged mount %s (%s)", path, source)
			if uerr := unmountLazy(path); uerr != nil {
				klog.Warningf("sweeper: unmount of %s failed: %v", path, uerr)
			} else {
				atomic.AddInt64(&metricSweeperUnmountsTotal, 1)
			}
		}
		stagingOpsMu.Unlock()
		delete(idleMisses, path)
	}
}

// cleanOrphanCacheDirs removes per-remote cache dirs whose remote has no live
// mount and whose newest content is older than orphanAge (departed tenants).
func cleanOrphanCacheDirs(orphanAge time.Duration) {
	mounts, err := listFuseRcloneMounts()
	if err != nil {
		return
	}
	live := map[string]bool{}
	for _, m := range mounts {
		live[strings.TrimSuffix(m.source, ":")] = true
	}

	cutoff := time.Now().Add(-orphanAge)
	for _, sub := range []string{"vfs", "vfsMeta"} {
		dirs, _ := filepath.Glob(filepath.Join(cacheRoot(), sub, "*"))
		for _, dir := range dirs {
			remote := filepath.Base(dir)
			if live[remote] {
				continue
			}
			if newestMtime(dir).After(cutoff) {
				continue
			}
			klog.Infof("sweeper: removing orphaned cache dir %s (remote %s gone > %s)", dir, remote, orphanAge)
			if err := os.RemoveAll(dir); err != nil {
				klog.Warningf("sweeper: removing %s failed: %v", dir, err)
			} else if sub == "vfs" {
				atomic.AddInt64(&metricCacheOrphansRemoved, 1)
			}
		}
	}
}

func newestMtime(root string) time.Time {
	newest := time.Time{}
	filepath.Walk(root, func(_ string, info os.FileInfo, err error) error {
		if err == nil && info.ModTime().After(newest) {
			newest = info.ModTime()
		}
		return nil
	})
	return newest
}

// trimCacheUnderPressure deletes the least-recently-used cache data files
// until partition usage drops below trimLowPct, once it exceeds trimHighPct.
// rclone tolerates data-file removal (it revalidates and refetches); vfsMeta
// is left alone.
func trimCacheUnderPressure(trimHighPct, trimLowPct int) {
	usedPct := func() int { return int(cachePartitionUsedRatio() * 100) }
	if usedPct() < trimHighPct {
		return
	}

	type cacheFile struct {
		path  string
		size  int64
		atime time.Time
	}
	var files []cacheFile
	filepath.Walk(filepath.Join(cacheRoot(), "vfs"), func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() {
			return nil
		}
		at := info.ModTime()
		if st, ok := info.Sys().(*syscall.Stat_t); ok {
			at = time.Unix(st.Atim.Sec, st.Atim.Nsec)
		}
		files = append(files, cacheFile{path, info.Size(), at})
		return nil
	})
	sort.Slice(files, func(i, j int) bool { return files[i].atime.Before(files[j].atime) })

	klog.Warningf("sweeper: cache partition at %d%% (>= %d%%), trimming toward %d%%", usedPct(), trimHighPct, trimLowPct)
	trimmed := int64(0)
	for _, f := range files {
		if usedPct() < trimLowPct {
			break
		}
		if err := os.Remove(f.path); err == nil {
			trimmed += f.size
			atomic.AddInt64(&metricCacheTrimmedBytes, f.size)
		}
	}
	klog.Warningf("sweeper: trimmed %d bytes from VFS cache", trimmed)
}

// refreshCacheGauges recomputes per-remote cache sizes for /metrics.
func refreshCacheGauges() {
	sizes := map[string]int64{}
	dirs, _ := filepath.Glob(filepath.Join(cacheRoot(), "vfs", "*"))
	for _, dir := range dirs {
		var total int64
		filepath.Walk(dir, func(_ string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() {
				total += info.Size()
			}
			return nil
		})
		sizes[filepath.Base(dir)] = total
	}
	cacheBytesMu.Lock()
	cacheBytes = sizes
	cacheBytesMu.Unlock()
}
