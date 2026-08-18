package rclone

import (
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
	"k8s.io/kubernetes/pkg/util/mount"
)

// Kubelet derives the staging path from the CSI driver name.
var stagingPrefix = stagingHostRoot + "/" + DriverName + "/"

const (
	stagingHostRoot = "/var/lib/kubelet/plugins/kubernetes.io/csi"
	podMountPrefix  = "/var/lib/kubelet/pods/"
)

// stagingOpsMu coordinates the sweeper with the mount handlers: stage/publish
// hold the read lock across probe+mount+bind, the sweeper TRYLOCKS the write
// side and skips the round if any handler is in flight. TryLock (never a
// queued Lock) matters: Go's RWMutex blocks new readers once a writer waits,
// so a queued sweeper behind one slow handler (getSecret against a slow
// apiserver, a 30s mount wait) would stall every CSI op on the node. With
// TryLock the sweeper only ever reaps in fully quiet moments — idle staged
// mounts are an idle-time phenomenon, so deferring to the next round is free.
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
	source     string // "remote:path" as rclone reports it
	mountpoint string
}

// remoteName extracts the remote NAME from a mount source: rclone reports
// "remote:path" but names cache dirs by remote alone (vfs/<remote>/<path>).
// On-the-fly remotes (":backend:path") have no stable name — callers must
// treat those conservatively (returned as "").
func remoteName(source string) string {
	if strings.HasPrefix(source, ":") {
		return ""
	}
	return strings.SplitN(source, ":", 2)[0]
}

// listFuseRcloneMounts returns the fuse.rclone entries of the mount table,
// via the k8s mount util's List() — it re-reads /proc/mounts until two reads
// agree, defending against reads torn by concurrent mount churn (exactly
// what a sweeper running alongside stage/unstage would otherwise hit).
func listFuseRcloneMounts() ([]fuseMount, error) {
	mps, err := mount.New("").List()
	if err != nil {
		return nil, err
	}
	var out []fuseMount
	for _, mp := range mps {
		if mp.Type == "fuse.rclone" {
			out = append(out, fuseMount{source: mp.Device, mountpoint: mp.Path})
		}
	}
	return out, nil
}

// classifyMounts splits fuse.rclone mounts into staged mounts and per-source
// pod bind counts. The single source of truth for this rule — the sweeper and
// the metrics endpoint both use it. NB: sources are not unique — two volumes
// on the same "remote:path" share a source, so a bind of either shields both
// from reaping (conservative by design).
func classifyMounts(mounts []fuseMount) (staged []fuseMount, bindsBySource map[string]int) {
	bindsBySource = map[string]int{}
	for _, m := range mounts {
		switch {
		case strings.HasPrefix(m.mountpoint, stagingPrefix):
			staged = append(staged, m)
		case strings.HasPrefix(m.mountpoint, podMountPrefix):
			bindsBySource[m.source]++
		}
	}
	return staged, bindsBySource
}

// hasDirtyCache reports whether any vfsMeta entry for the remote is flagged
// dirty (acknowledged writes not yet uploaded). rclone's vfsMeta items are
// small JSON files; a `"dirty":true` marker means the corresponding data
// file is the ONLY copy of a tenant write. Best-effort: unreadable metadata
// counts as dirty (conservative).
func hasDirtyCache(remote string) bool {
	dirty := false
	filepath.Walk(filepath.Join(cacheRoot(), "vfsMeta", remote), func(path string, info os.FileInfo, err error) error {
		if err != nil || info.IsDir() || dirty {
			return nil
		}
		raw, rerr := os.ReadFile(path)
		if rerr != nil || strings.Contains(string(raw), `"dirty":true`) {
			dirty = true
		}
		return nil
	})
	return dirty
}

// StartMaintenance runs the periodic sweeps. The frequent sweep (idle staged
// mounts + disk-pressure check) touches only the mount table and statfs; the
// full cache scan (gauges + orphan cleanup) walks the cache tree on its own,
// slower cadence. Runs forever; call in a goroutine (node plugin only —
// gated in Run() on the kubelet staging dir existing).
func StartMaintenance() {
	interval := envDuration("CSI_RCLONE_SWEEP_INTERVAL", 5*time.Minute)
	scanInterval := envDuration("CSI_RCLONE_CACHE_SCAN_INTERVAL", 30*time.Minute)
	graceSweeps := envInt("CSI_RCLONE_STAGING_IDLE_SWEEPS", 2)
	orphanAge := envDuration("CSI_RCLONE_CACHE_ORPHAN_AGE", 168*time.Hour)
	trimHighPct := envInt("CSI_RCLONE_CACHE_TRIM_HIGH_PCT", 85)
	trimLowPct := envInt("CSI_RCLONE_CACHE_TRIM_LOW_PCT", 80)

	klog.Infof("maintenance sweeper: interval=%s cacheScan=%s idleSweeps=%d orphanAge=%s trim=%d%%->%d%% cache=%s",
		interval, scanInterval, graceSweeps, orphanAge, trimHighPct, trimLowPct, cacheRoot())

	idleMisses := map[string]int{}
	lastScan := time.Time{}
	for {
		time.Sleep(interval)
		sweepIdleStagedMounts(idleMisses, graceSweeps)
		trimCacheUnderPressure(trimHighPct, trimLowPct)
		if time.Since(lastScan) >= scanInterval {
			scanCache(orphanAge)
			lastScan = time.Now()
		}
		atomic.StoreInt64(&metricLastSweepUnix, time.Now().Unix())
	}
}

// sweepIdleStagedMounts lazily unmounts staged mounts that have had zero pod
// bind mounts for graceSweeps consecutive sweeps AND no dirty write-back
// pending. This reaps daemons orphaned by the pre-staging transition (kubelet
// never unstages volumes it never staged) without racing legitimate
// stage→publish sequences and without killing a daemon mid-upload.
func sweepIdleStagedMounts(idleMisses map[string]int, graceSweeps int) {
	mounts, err := listFuseRcloneMounts()
	if err != nil {
		klog.Warningf("sweeper: can't read mount table: %v", err)
		return
	}
	staged, bindsBySource := classifyMounts(mounts)

	// Forget paths that are no longer staged (unstaged normally, or reaped).
	current := map[string]bool{}
	for _, m := range staged {
		current[m.mountpoint] = true
	}
	for path := range idleMisses {
		if !current[path] {
			delete(idleMisses, path)
		}
	}

	var candidates []string
	for _, m := range staged {
		if bindsBySource[m.source] > 0 {
			delete(idleMisses, m.mountpoint)
			continue
		}
		if name := remoteName(m.source); name == "" || hasDirtyCache(name) {
			// Unknown identity or dirty write-back pending: the daemon may be
			// the only holder of un-uploaded tenant writes. Let it drain.
			klog.Infof("sweeper: staged mount %s (%s) idle but dirty/unidentifiable — not reaping", m.mountpoint, m.source)
			delete(idleMisses, m.mountpoint)
			continue
		}
		idleMisses[m.mountpoint]++
		if idleMisses[m.mountpoint] < graceSweeps {
			klog.Infof("sweeper: staged mount %s (%s) idle %d/%d sweeps", m.mountpoint, m.source, idleMisses[m.mountpoint], graceSweeps)
			continue
		}
		candidates = append(candidates, m.mountpoint)
		delete(idleMisses, m.mountpoint)
	}
	if len(candidates) == 0 {
		return
	}

	// TryLock only — never queue behind in-flight handlers (see stagingOpsMu
	// doc). Re-verify from ONE fresh snapshot under the lock, then detach with
	// direct MNT_DETACH syscalls: bounded, exec-free hold time.
	if !stagingOpsMu.TryLock() {
		klog.Infof("sweeper: mount operations in flight, deferring reap of %d candidate(s)", len(candidates))
		return
	}
	defer stagingOpsMu.Unlock()
	verify, err := listFuseRcloneMounts()
	if err != nil {
		klog.Warningf("sweeper: can't re-read mount table under lock: %v", err)
		return
	}
	verifyStaged, verifyBinds := classifyMounts(verify)
	stillIdle := map[string]string{} // path -> source
	for _, m := range verifyStaged {
		if verifyBinds[m.source] == 0 {
			stillIdle[m.mountpoint] = m.source
		}
	}
	for _, path := range candidates {
		source, ok := stillIdle[path]
		if !ok {
			continue
		}
		klog.Infof("sweeper: reaping idle staged mount %s (%s)", path, source)
		if err := unmountLazy(path); err != nil {
			klog.Warningf("sweeper: unmount of %s failed: %v", path, err)
		} else {
			atomic.AddInt64(&metricSweeperUnmountsTotal, 1)
		}
	}
}

// scanCache walks each per-remote cache dir ONCE, feeding both the
// per-remote size gauges and orphan cleanup. rclone keeps data in vfs/<r> and
// metadata in vfsMeta/<r>; they are one cache and are removed together.
// Liveness is keyed by remote NAME (what cache dirs are named after); when in
// doubt (on-the-fly remotes) every cache dir is treated as live.
func scanCache(orphanAge time.Duration) {
	mounts, err := listFuseRcloneMounts()
	if err != nil {
		return
	}
	live := map[string]bool{}
	allLive := false
	for _, m := range mounts {
		name := remoteName(m.source)
		if name == "" {
			allLive = true // can't attribute cache dirs — delete nothing this scan
			continue
		}
		live[name] = true
	}

	remotes := map[string]bool{}
	for _, sub := range []string{"vfs", "vfsMeta"} {
		dirs, _ := filepath.Glob(filepath.Join(cacheRoot(), sub, "*"))
		for _, dir := range dirs {
			remotes[filepath.Base(dir)] = true
		}
	}

	cutoff := time.Now().Add(-orphanAge)
	sizes := map[string]int64{}
	for remote := range remotes {
		var bytes int64
		newest := time.Time{}
		for _, sub := range []string{"vfs", "vfsMeta"} {
			filepath.Walk(filepath.Join(cacheRoot(), sub, remote), func(_ string, info os.FileInfo, err error) error {
				if err != nil {
					return nil
				}
				if !info.IsDir() {
					bytes += info.Size()
				}
				if info.ModTime().After(newest) {
					newest = info.ModTime()
				}
				return nil
			})
		}

		if !allLive && !live[remote] && newest.Before(cutoff) {
			klog.Infof("sweeper: removing orphaned cache for remote %s (gone > %s)", remote, orphanAge)
			failed := false
			for _, sub := range []string{"vfs", "vfsMeta"} {
				if err := os.RemoveAll(filepath.Join(cacheRoot(), sub, remote)); err != nil {
					klog.Warningf("sweeper: removing %s cache of %s failed: %v", sub, remote, err)
					failed = true
				}
			}
			if !failed {
				atomic.AddInt64(&metricCacheOrphansRemoved, 1)
				continue // removed: no gauge entry
			}
		}
		sizes[remote] = bytes
	}

	cacheBytesMu.Lock()
	cacheBytes = sizes
	cacheBytesMu.Unlock()
}

// trimCacheUnderPressure reclaims disk when the cache partition crosses the
// high-water mark — but ONLY from remotes with no live mount. Live daemons'
// caches are never touched from outside: rclone's own --vfs-cache-max-size
// does dirty-aware LRU at the layer that owns the state, and deleting behind
// a live daemon risks un-uploaded writes (and frees nothing for files it
// holds open). Dirty files of dead remotes are skipped too — they may be the
// only copy of a write and are the orphan scan's (age-gated) problem.
// Sustained pressure from live remotes alone is an operator problem, surfaced
// via csi_rclone_cache_partition_used_ratio and its alert.
func trimCacheUnderPressure(trimHighPct, trimLowPct int) {
	total, used, ok := cachePartitionUsage()
	if !ok || used*100 < uint64(trimHighPct)*total {
		return
	}
	target := used - uint64(trimLowPct)*total/100 // bytes to free

	mounts, err := listFuseRcloneMounts()
	if err != nil {
		return
	}
	live := map[string]bool{}
	allLive := false
	for _, m := range mounts {
		name := remoteName(m.source)
		if name == "" {
			allLive = true
		}
		live[name] = true
	}
	if allLive {
		klog.Warningf("sweeper: cache partition over %d%% but remote identities are ambiguous — not trimming", trimHighPct)
		return
	}

	type cacheFile struct {
		path  string
		size  int64
		atime time.Time
	}
	var files []cacheFile
	dirs, _ := filepath.Glob(filepath.Join(cacheRoot(), "vfs", "*"))
	for _, dir := range dirs {
		remote := filepath.Base(dir)
		if live[remote] {
			continue
		}
		filepath.Walk(dir, func(path string, info os.FileInfo, err error) error {
			if err != nil || info.IsDir() {
				return nil
			}
			rel, rerr := filepath.Rel(dir, path)
			if rerr != nil {
				return nil
			}
			// Skip dirty items: metadata lives at vfsMeta/<remote>/<rel>.
			meta, merr := os.ReadFile(filepath.Join(cacheRoot(), "vfsMeta", remote, rel))
			if merr == nil && strings.Contains(string(meta), `"dirty":true`) {
				return nil
			}
			at := info.ModTime()
			if stat, sok := info.Sys().(*syscall.Stat_t); sok {
				at = time.Unix(stat.Atim.Sec, stat.Atim.Nsec)
			}
			files = append(files, cacheFile{path, info.Size(), at})
			return nil
		})
	}
	if len(files) == 0 {
		klog.Warningf("sweeper: cache partition over %d%% but no trimmable (dead-remote, clean) cache files — live caches must be capped via vfs-cache-max-size; see csi_rclone_cache_bytes", trimHighPct)
		return
	}
	sort.Slice(files, func(i, j int) bool { return files[i].atime.Before(files[j].atime) })

	klog.Warningf("sweeper: cache partition over %d%%, trimming up to %d bytes of dead-remote cache toward %d%%", trimHighPct, target, trimLowPct)
	var trimmed uint64
	for i, f := range files {
		if trimmed >= target {
			break
		}
		// Periodic statfs correction: concurrent writes can move the
		// goalposts; re-anchor rather than trusting arithmetic across a long
		// trim.
		if i > 0 && i%1000 == 0 {
			if _, u, sok := cachePartitionUsage(); sok && u*100 <= uint64(trimLowPct)*total {
				break
			}
		}
		if err := os.Remove(f.path); err == nil {
			trimmed += uint64(f.size)
			atomic.AddInt64(&metricCacheTrimmedBytes, f.size)
		}
	}
	klog.Warningf("sweeper: trimmed %d bytes from dead-remote VFS cache", trimmed)
}

// cachePartitionUsage returns (total, used, ok) bytes with df semantics:
// used excludes the root reserve, so the ratio used/total matches what
// node_filesystem metrics and operators expect.
func cachePartitionUsage() (uint64, uint64, bool) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(cacheRoot(), &st); err != nil || st.Blocks == 0 {
		return 0, 0, false
	}
	bsize := uint64(st.Bsize)
	used := (st.Blocks - st.Bfree) * bsize
	total := used + st.Bavail*bsize
	if total == 0 {
		return 0, 0, false
	}
	return total, used, true
}
