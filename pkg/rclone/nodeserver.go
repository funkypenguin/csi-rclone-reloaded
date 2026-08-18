package rclone

import (
	"errors"
	"fmt"
	"io/ioutil"
	"os"
	"os/exec"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/klog"

	"github.com/container-storage-interface/spec/lib/go/csi"
	"golang.org/x/net/context"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"k8s.io/client-go/tools/clientcmd"
	"k8s.io/kubernetes/pkg/util/mount"
	"k8s.io/kubernetes/pkg/volume/util"

	csicommon "github.com/kubernetes-csi/drivers/pkg/csi-common"
)

type nodeServer struct {
	*csicommon.DefaultNodeServer
	mounter *mount.SafeFormatAndMount
}

type mountPoint struct {
	VolumeId  string
	MountPath string
}

// probeTimeout bounds mount health probes (matches the dead-fuse-reaper's
// stat timeout). A hung FUSE daemon blocks readers in uninterruptible sleep
// forever; probes must never do that to a gRPC handler.
const probeTimeout = 3 * time.Second

var errProbeTimeout = errors.New("mount probe timed out")

// volumeLocks serializes stage/publish/unpublish/unstage per volume. Kubelet
// already serializes same-volume operations, but its CSI RPC timeout can
// abandon a still-running handler and retry — without this lock the retry
// could overlap the abandoned handler's umount/mount sequence and fork a
// second daemon for the same volume.
var volumeLocks sync.Map // volumeId -> *sync.Mutex

func lockVolume(volumeId string) func() {
	m, _ := volumeLocks.LoadOrStore(volumeId, &sync.Mutex{})
	mu := m.(*sync.Mutex)
	mu.Lock()
	return mu.Unlock
}

// isDeadMountErr reports whether err means the FUSE daemon behind a mountpoint
// is GONE (ENOTCONN — "transport endpoint is not connected" — or ESTALE).
// Deliberately narrower than mount.IsCorruptedMnt, whose errno set includes
// EIO: a live daemon whose *backend* is erroring returns EIO from readdir, and
// treating that as dead detaches and re-forks a daemon on every publish —
// observed live on ci (4 stacked daemons on one staging path, each publish
// "remounting" an alive-but-EIO mount).
func isDeadMountErr(err error) bool {
	if err == nil {
		return false
	}
	var underlying error
	switch typed := err.(type) {
	case *os.PathError:
		underlying = typed.Err
	case *os.LinkError:
		underlying = typed.Err
	case *os.SyscallError:
		underlying = typed.Err
	default:
		underlying = err
	}
	return underlying == syscall.ENOTCONN || underlying == syscall.ESTALE
}

// probeMount checks whether the mount at path is serving requests, with a
// deadline. On timeout the probe goroutine is abandoned (it may stay blocked
// on a hung FUSE request), but the RPC returns — reaping a truly hung mount
// is the dead-fuse-reaper's job, not the driver's.
func probeMount(path string, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() {
		_, err := ioutil.ReadDir(path)
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		return errProbeTimeout
	}
}

func (ns *nodeServer) NodePublishVolume(ctx context.Context, req *csi.NodePublishVolumeRequest) (*csi.NodePublishVolumeResponse, error) {
	klog.Infof("NodePublishVolume: called with args %+v", *req)

	defer lockVolume(req.GetVolumeId())()
	stagingOpsMu.RLock()
	defer stagingOpsMu.RUnlock()

	targetPath := req.GetTargetPath()

	notMnt, err := mount.New("").IsLikelyNotMountPoint(targetPath)
	if err != nil {
		if os.IsNotExist(err) {
			if err := os.MkdirAll(targetPath, 0750); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
			notMnt = true
		} else if isDeadMountErr(err) {
			// Existing mount at targetPath whose backing daemon is gone
			// (ENOTCONN) — detach it and fall through to a fresh publish.
			klog.Warningf("target %s is a dead mount, detaching for republish", targetPath)
			if err := unmountLazy(targetPath); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
			notMnt = true
		} else {
			return nil, status.Error(codes.Internal, err.Error())
		}
	}

	if !notMnt {
		// Something is mounted at targetPath — probe it before deciding.
		probeErr := probeMount(targetPath, probeTimeout)
		switch {
		case probeErr == nil:
			klog.Infof("already mounted to target %s", targetPath)
			return &csi.NodePublishVolumeResponse{}, nil
		case probeErr == errProbeTimeout:
			// Hung (alive-but-stuck) mount: don't stack another mount on top
			// and don't block kubelet — the dead-fuse-reaper owns hung mounts.
			atomic.AddInt64(&metricHungProbesTotal, 1)
			return nil, status.Errorf(codes.Internal, "mount at %s is hung", targetPath)
		case isDeadMountErr(probeErr):
			klog.Warningf("target %s failed probe with %v, detaching for republish", targetPath, probeErr)
			atomic.AddInt64(&metricRemountsTotal, 1)
			if err := unmountLazy(targetPath); err != nil {
				return nil, status.Error(codes.Internal, err.Error())
			}
		default:
			// Mounted, and the daemon answered — with an error (e.g. a backend
			// outage surfacing as EIO through the 30s/15s timeout flags). The
			// mount itself is alive; republishing wouldn't help and tearing it
			// down would strand a daemon that existing binds still pin.
			klog.Warningf("target %s probe returned %v; treating live mount as published", targetPath, probeErr)
			return &csi.NodePublishVolumeResponse{}, nil
		}
	}

	stagingPath := req.GetStagingTargetPath()

	// Legacy path: no staging directory means this volume is being handled by a
	// kubelet that set it up before STAGE_UNSTAGE_VOLUME was advertised. Mount
	// rclone directly at the pod path, exactly as the pre-staging plugin did.
	if len(stagingPath) == 0 {
		e := mountRclone(targetPath, req.GetVolumeContext())
		if e != nil {
			return nil, e
		}
		return &csi.NodePublishVolumeResponse{}, nil
	}

	// Staged path: the rclone daemon runs once per (volume, node) at stagingPath
	// (see NodeStageVolume); each pod just gets a bind mount of it. Re-verify the
	// staged mount first — if its daemon died since staging, remount it now so a
	// pod restart self-heals instead of binding a dead mountpoint.
	if e := ensureStagedMount(stagingPath, req.GetVolumeContext()); e != nil {
		return nil, e
	}

	mountOptions := []string{"bind"}
	if req.GetReadonly() {
		mountOptions = append(mountOptions, "ro")
	}

	if err := os.MkdirAll(targetPath, 0750); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if err := mount.New("").Mount(stagingPath, targetPath, "", mountOptions); err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}

	return &csi.NodePublishVolumeResponse{}, nil
}

// extractFlags extracts the flags from the given volumeContext
// Retturns: remote, remotePath, configData, flags, error
func extractFlags(volumeContext map[string]string) (string, string, string, map[string]string, error) {
	// Load default connection settings from secret
	var secret *v1.Secret

	if secretName, ok := volumeContext["secretName"]; ok {
		// Load the secret that the PV spec defines
		var e error
		secret, e = getSecret(secretName)
		if e != nil {
			// if the user explicitly requested a secret and there is an error fetching it, bail with an error
			return "", "", "", nil, e
		}
	} else {
		// use rclone-secret as the default secret if none was defined
		secret, _ = getSecret("rclone-secret")
	}

	// Empty argument list
	flags := make(map[string]string)

	// Secret values are default, gets merged and overriden by corresponding PV values
	if secret != nil && secret.Data != nil && len(secret.Data) > 0 {
		// Needs byte to string casting for map values
		for k, v := range secret.Data {
			flags[k] = string(v)
		}
	} else {
		klog.Infof("No csi-rclone connection defaults secret found.")
	}

	if len(volumeContext) > 0 {
		for k, v := range volumeContext {
			flags[k] = v
		}
	}

	if e := validateFlags(flags); e != nil {
		return "", "", "", flags, e
	}

	remote := flags["remote"]
	remotePath := flags["remotePath"]

	if remotePathSuffix, ok := flags["remotePathSuffix"]; ok {
		remotePath = remotePath + remotePathSuffix
		delete(flags, "remotePathSuffix")
	}

	configData := ""
	ok := false

	if configData, ok = flags["configData"]; ok {
		delete(flags, "configData")
	}

	delete(flags, "remote")
	delete(flags, "remotePath")
	delete(flags, "secretName")

	return remote, remotePath, configData, flags, nil
}

func (ns *nodeServer) NodeUnpublishVolume(ctx context.Context, req *csi.NodeUnpublishVolumeRequest) (*csi.NodeUnpublishVolumeResponse, error) {

	klog.Infof("NodeUnPublishVolume: called with args %+v", *req)

	defer lockVolume(req.GetVolumeId())()

	targetPath := req.GetTargetPath()
	if len(targetPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "NodeUnpublishVolume Target Path must be provided")
	}

	m := mount.New("")

	notMnt, err := m.IsLikelyNotMountPoint(targetPath)
	if err != nil && !mount.IsCorruptedMnt(err) {
		return nil, status.Error(codes.Internal, err.Error())
	}

	if notMnt && !mount.IsCorruptedMnt(err) {
		klog.Infof("Volume not mounted")

	} else {
		err = util.UnmountPath(req.GetTargetPath(), m)
		if err != nil {
			klog.Infof("Error while unmounting path: %s", err)
			// This will exit and fail the NodeUnpublishVolume making it to retry unmount on the next api schedule trigger.
			// Since we mount the volume with allow-non-empty now, we could skip this one too.
			return nil, status.Error(codes.Internal, err.Error())
		}

		klog.Infof("Volume %s unmounted successfully", req.VolumeId)
	}

	return &csi.NodeUnpublishVolumeResponse{}, nil
}

func (ns *nodeServer) NodeUnstageVolume(ctx context.Context, req *csi.NodeUnstageVolumeRequest) (*csi.NodeUnstageVolumeResponse, error) {
	klog.Infof("NodeUnstageVolume: called with args %+v", *req)

	defer lockVolume(req.GetVolumeId())()
	stagingOpsMu.RLock()
	defer stagingOpsMu.RUnlock()

	stagingPath := req.GetStagingTargetPath()
	if len(stagingPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "NodeUnstageVolume Staging Target Path must be provided")
	}

	notMnt, err := mount.New("").IsLikelyNotMountPoint(stagingPath)
	if err != nil {
		if os.IsNotExist(err) {
			// Never staged on this node (volume predates the staging plugin, or
			// a retry after a successful unstage) — nothing to do.
			return &csi.NodeUnstageVolumeResponse{}, nil
		}
		if !mount.IsCorruptedMnt(err) {
			return nil, status.Error(codes.Internal, err.Error())
		}
		// Corrupted mountpoint (daemon gone) — still needs detaching.
		notMnt = false
	}

	if !notMnt {
		// Lazy unmount: kubelet guarantees every pod's bind mount was unpublished
		// before unstage, so this just detaches the FUSE mount and lets the rclone
		// daemon exit. MNT_DETACH never blocks, even if the daemon is already dead
		// (a plain umount(2) would hang there and wedge kubelet's volume workers).
		if err := unmountLazy(stagingPath); err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		klog.Infof("Volume %s unstaged from %s", req.GetVolumeId(), stagingPath)
	}

	return &csi.NodeUnstageVolumeResponse{}, nil
}

func (ns *nodeServer) NodeStageVolume(ctx context.Context, req *csi.NodeStageVolumeRequest) (*csi.NodeStageVolumeResponse, error) {
	klog.Infof("NodeStageVolume: called with args %+v", *req)

	defer lockVolume(req.GetVolumeId())()
	stagingOpsMu.RLock()
	defer stagingOpsMu.RUnlock()

	stagingPath := req.GetStagingTargetPath()
	if len(stagingPath) == 0 {
		return nil, status.Error(codes.InvalidArgument, "NodeStageVolume Staging Target Path must be provided")
	}

	if err := ensureStagedMount(stagingPath, req.GetVolumeContext()); err != nil {
		return nil, err
	}

	return &csi.NodeStageVolumeResponse{}, nil
}

// NodeGetCapabilities advertises STAGE_UNSTAGE_VOLUME so kubelet stages each
// volume once per node (one rclone daemon) and bind-mounts it into every pod,
// instead of forking a daemon per pod. Overrides csicommon's empty default.
func (ns *nodeServer) NodeGetCapabilities(ctx context.Context, req *csi.NodeGetCapabilitiesRequest) (*csi.NodeGetCapabilitiesResponse, error) {
	return &csi.NodeGetCapabilitiesResponse{
		Capabilities: []*csi.NodeServiceCapability{
			{
				Type: &csi.NodeServiceCapability_Rpc{
					Rpc: &csi.NodeServiceCapability_RPC{
						Type: csi.NodeServiceCapability_RPC_STAGE_UNSTAGE_VOLUME,
					},
				},
			},
		},
	}, nil
}

// ensureStagedMount guarantees a live rclone mount at stagingPath, (re)mounting
// if it is absent or its daemon has died. Idempotent by design: kubelet retries
// NodeStageVolume on any hiccup, and NodePublishVolume calls this again as a
// health check before bind-mounting into a pod.
func ensureStagedMount(stagingPath string, volumeContext map[string]string) error {
	notMnt, err := mount.New("").IsLikelyNotMountPoint(stagingPath)
	if err != nil {
		if os.IsNotExist(err) {
			if err := os.MkdirAll(stagingPath, 0750); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			notMnt = true
		} else if isDeadMountErr(err) {
			// Mountpoint exists but its daemon is gone (ENOTCONN/ESTALE) —
			// detach so we can remount below.
			klog.Warningf("staged mount %s is dead, detaching for remount", stagingPath)
			if err := unmountLazy(stagingPath); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
			notMnt = true
		} else {
			return status.Error(codes.Internal, err.Error())
		}
	}

	if !notMnt {
		// Something is mounted — probe it before deciding what to do.
		probeErr := probeMount(stagingPath, probeTimeout)
		switch {
		case probeErr == nil:
			return nil
		case probeErr == errProbeTimeout:
			// Hung mount: leave it to the dead-fuse-reaper; error out so
			// kubelet retries instead of binding a wedged mountpoint.
			atomic.AddInt64(&metricHungProbesTotal, 1)
			return status.Errorf(codes.Internal, "staged mount at %s is hung", stagingPath)
		case isDeadMountErr(probeErr):
			// Daemon is definitively gone (ENOTCONN) — detach and remount.
			klog.Warningf("staged mount %s is dead (%v), detaching for remount", stagingPath, probeErr)
			atomic.AddInt64(&metricRemountsTotal, 1)
			if err := unmountLazy(stagingPath); err != nil {
				return status.Error(codes.Internal, err.Error())
			}
		default:
			// The daemon answered with an error (backend outage, auth...). It
			// is ALIVE: remounting would fork a second daemon against the same
			// VFS cache while existing binds pin the old one — rclone documents
			// concurrent cache-dir sharing as unsupported. Leave it in place;
			// it recovers when the backend does.
			klog.Warningf("staged mount %s probe returned %v; leaving live mount in place", stagingPath, probeErr)
			return nil
		}
	}

	return mountRclone(stagingPath, volumeContext)
}

// mountRclone resolves flags/secrets from the volume context and starts an
// rclone mount daemon at mountPath, mapping errors to gRPC codes. Shared by
// the staged path and the legacy (pre-staging) direct-publish path.
func mountRclone(mountPath string, volumeContext map[string]string) error {
	remote, remotePath, configData, flags, e := extractFlags(volumeContext)
	if e != nil {
		klog.Warningf("storage parameter error: %s", e)
		return e
	}

	e = Mount(remote, remotePath, mountPath, configData, flags)
	if e != nil {
		atomic.AddInt64(&metricMountFailuresTotal, 1)
		if os.IsPermission(e) {
			return status.Error(codes.PermissionDenied, e.Error())
		}
		if strings.Contains(e.Error(), "invalid argument") {
			return status.Error(codes.InvalidArgument, e.Error())
		}
		return status.Error(codes.Internal, e.Error())
	}
	atomic.AddInt64(&metricMountsTotal, 1)
	return nil
}

// unmountLazy detaches a mountpoint with MNT_DETACH (umount -l), which never
// blocks — unlike umount(2), which hangs forever on a dead FUSE mount.
func unmountLazy(path string) error {
	out, err := exec.Command("umount", "-l", path).CombinedOutput()
	if err != nil {
		return fmt.Errorf("umount -l %s failed: %v output: %q", path, err, string(out))
	}
	return nil
}

func validateFlags(flags map[string]string) error {
	if _, ok := flags["remote"]; !ok {
		return status.Errorf(codes.InvalidArgument, "missing volume context value: remote")
	}
	if _, ok := flags["remotePath"]; !ok {
		return status.Errorf(codes.InvalidArgument, "missing volume context value: remotePath")
	}
	return nil
}

func getSecret(secretName string) (*v1.Secret, error) {
	clientset, e := GetK8sClient()
	if e != nil {
		return nil, status.Errorf(codes.Internal, "can not create kubernetes client: %s", e)
	}

	kubeconfig := clientcmd.NewNonInteractiveDeferredLoadingClientConfig(
		clientcmd.NewDefaultClientConfigLoadingRules(),
		&clientcmd.ConfigOverrides{},
	)

	namespace, _, err := kubeconfig.Namespace()
	if err != nil {
		return nil, status.Errorf(codes.Internal, "can't get current namespace for secret %s, error: %v", secretName, err)
	}

	klog.Infof("Loading csi-rclone connection defaults from secret %s/%s", namespace, secretName)

	secret, e := clientset.CoreV1().
		Secrets(namespace).
		Get(secretName, metav1.GetOptions{})

	if e != nil {
		return nil, status.Errorf(codes.Internal, "can't load csi-rclone settings from secret %s: %s", secretName, e)
	}

	return secret, nil
}

// Mount routine.
func Mount(remote string, remotePath string, targetPath string, configData string, flags map[string]string) error {
	mountCmd := "rclone"
	mountArgs := []string{}

	defaultFlags := map[string]string{}
	// dir-cache-time was 5s (rclone default is 5m); 5s means near-constant
	// directory re-listing, which hammers the backend and is exactly the load
	// that provokes VFS/daemon stalls. Back to a sane 5m.
	defaultFlags["dir-cache-time"] = "5m"
	// Bound backend IO/connect so a stalled request ERRORS OUT instead of pinning
	// a FUSE request in uninterruptible D-state forever (which is what turns one
	// slow backend into a dead mount that wedges the whole node). Previously there
	// was no timeout bound at all.
	defaultFlags["timeout"] = "30s"
	defaultFlags["contimeout"] = "15s"
	defaultFlags["vfs-cache-mode"] = "writes"
	// allow-non-empty deliberately NOT defaulted: it is what let duplicate
	// daemons stack silently on one mountpoint (both live-caught staged-mount
	// bugs). The driver lazily detaches dead mounts before remounting, so
	// nothing needs it — without it, rclone itself refuses to mount over an
	// existing mount, turning any residual race into a clean error. (Secrets
	// can still override during the transition.)
	defaultFlags["allow-other"] = "true"
	// Persistent, host-visible cache home (hostPath on the DaemonSet). Staged
	// mounts are single-writer per (remote, node), which is what makes a
	// stable shared cache dir safe. rclone namespaces per-remote beneath it;
	// the maintenance sweeper handles orphan cleanup and disk-pressure trim.
	// Per-volume secrets can still override.
	defaultFlags["cache-dir"] = cacheRoot()
	// Per-node cache governor: every daemon stops caching when partition free
	// space drops below this, bounding the SUM of per-remote caches — the
	// coordination no per-volume vfs-cache-max-size can provide. The sweeper's
	// trim and the partition alert are backstops behind this.
	defaultFlags["vfs-cache-min-free-space"] = "25G"
	// NOTE: removed cache-info-age / cache-chunk-clean-interval — legacy `cache`
	// backend flags, deprecated/no-op under the modern VFS layer.

	remoteWithPath := fmt.Sprintf(":%s:%s", remote, remotePath)

	if strings.Contains(configData, "["+remote+"]") {
		remoteWithPath = fmt.Sprintf("%s:%s", remote, remotePath)
		klog.Infof("remote %s found in configData, remoteWithPath set to %s", remote, remoteWithPath)
	}

	// rclone mount remote:path /path/to/mountpoint [flags]
	mountArgs = append(
		mountArgs,
		"mount",
		remoteWithPath,
		targetPath,
		"--daemon",
	)

	// If a custom flag configData is defined,
	// create a temporary file, fill it with  configData content,
	// and run rclone with --config <tmpfile> flag
	if configData != "" {

		configFile, err := ioutil.TempFile("", "rclone.conf")
		if err != nil {
			return err
		}

		// Normally, a defer os.Remove(configFile.Name()) should be placed here.
		// However, due to a rclone mount --daemon flag, rclone forks and creates a race condition
		// with this nodeplugin proceess. As a result, the config file gets deleted
		// before it's reread by a forked process.

		if _, err := configFile.Write([]byte(configData)); err != nil {
			return err
		}
		if err := configFile.Close(); err != nil {
			return err
		}

		mountArgs = append(mountArgs, "--config", configFile.Name())
	}

	// Add default flags
	for k, v := range defaultFlags {
		// Exclude overriden flags
		if _, ok := flags[k]; !ok {
			mountArgs = append(mountArgs, fmt.Sprintf("--%s=%s", k, v))
		}
	}

	// Add user supplied flags
	for k, v := range flags {
		mountArgs = append(mountArgs, fmt.Sprintf("--%s=%s", k, v))
	}

	// create target, os.Mkdirall is noop if it exists
	err := os.MkdirAll(targetPath, 0750)
	if err != nil {
		return err
	}

	klog.Infof("executing mount command cmd=%s, remote=%s, targetpath=%s", mountCmd, remoteWithPath, targetPath)

	out, err := exec.Command(mountCmd, mountArgs...).CombinedOutput()
	if err != nil {
		return fmt.Errorf("mounting failed: %v cmd: '%s' remote: '%s' targetpath: %s output: %q",
			err, mountCmd, remoteWithPath, targetPath, string(out))
	}

	// `rclone mount --daemon` forks and returns before the FUSE mount actually
	// lands. Wait for it: without this, the next caller's not-a-mountpoint check
	// races the daemon and forks a SECOND daemon onto the same path
	// (allow-non-empty makes the stacking "work"), yielding duplicate daemons
	// sharing one VFS cache — observed live on ci (3 daemons on one staging
	// path). A daemon that dies before mounting (bad config/creds) never
	// produces the mount, so this also converts silent early-fork failures
	// into a retryable error.
	waitDeadline := time.Now().Add(30 * time.Second)
	for {
		notMnt, err := mount.New("").IsLikelyNotMountPoint(targetPath)
		if err == nil && !notMnt {
			return nil
		}
		if time.Now().After(waitDeadline) {
			return fmt.Errorf("rclone daemon started but no mount appeared at %s within 30s", targetPath)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
