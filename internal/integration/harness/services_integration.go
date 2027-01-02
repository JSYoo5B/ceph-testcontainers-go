package harness

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/cephfs"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusteraccess"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/rbd"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// DefaultImage is the aggregate image of a local run that selects no image. It
// follows RELEASES in tests.py, which test_release_defaults.py compares.
const DefaultImage = "ghcr.io/jsyoo5b/ceph-testcontainers-all:official-20.2.6"

func roleLayout(getenv func(string) string) bool {
	return getenv("CEPH_TEST_ESSENTIAL_IMAGE") != "" || getenv("SCENARIO_IMAGE_LAYOUT") == "roles"
}

// IntegrationImage selects a role, or the aggregate image for a local run.
func IntegrationImage(getenv func(string) string, name string) (string, error) {
	if image := getenv(name); image != "" {
		return image, nil
	}
	if roleLayout(getenv) {
		return "", fmt.Errorf("%s is required by the selected roles; no fallback", name)
	}
	if image := getenv("CEPH_TEST_IMAGE"); image != "" {
		return image, nil
	}
	return DefaultImage, nil
}

func EssentialImage(t *testing.T) string {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, "CEPH_TEST_ESSENTIAL_IMAGE")
	if err != nil {
		t.Fatal(err)
	}
	return image
}

// MGRModulesImage is the image of the optional mgr-modules role: the official
// MGR module bundle, which ships the modules outside the essential baseline,
// such as prometheus. A batch whose tests need one declares the role and CI
// supplies CEPH_TEST_MGR_MODULES_IMAGE; a role run without it fails here,
// before any cluster starts, instead of falling back to the essential or the
// official image. A local aggregate run uses its aggregate image.
func MGRModulesImage(t *testing.T) string {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, "CEPH_TEST_MGR_MODULES_IMAGE")
	if err != nil {
		t.Fatal(err)
	}
	return image
}

// RGWImage is the image of the rgw role, which a gateway starts from. Call it
// before the first cluster starts: a role run without CEPH_TEST_RGW_IMAGE fails
// here instead of starting a gateway from the essential image, which has no
// radosgw. A local aggregate run uses its aggregate image.
func RGWImage(t *testing.T) string {
	t.Helper()
	image, err := IntegrationImage(os.Getenv, "CEPH_TEST_RGW_IMAGE")
	if err != nil {
		t.Fatal(err)
	}
	return image
}

// IntegrationImages selects fixture images and skips mClock startup calibration
// for functional tests. Explicit storage policy and later config files can
// override this local default before the first OSD starts.
func IntegrationImages(t *testing.T) (string, []testcontainers.ContainerCustomizer) {
	t.Helper()
	image, opts := NativeIntegrationImages(t)
	return image, append(opts, FunctionalOSDConfig(t))
}

// FunctionalOSDConfig is the WithConfigFile option of IntegrationImages that
// skips mClock startup calibration, for a test that selects its images itself.
func FunctionalOSDConfig(t *testing.T) testcontainers.ContainerCustomizer {
	t.Helper()
	config := filepath.Join(t.TempDir(), "functional-osd.conf")
	if err := os.WriteFile(config, []byte("[osd]\nosd_mclock_skip_benchmark = true\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return ceph.WithConfigFile(config)
}

// NativeIntegrationImages selects images without the functional-test benchmark
// default. Use it only when testing native calibration or configuration precedence.
func NativeIntegrationImages(t *testing.T) (string, []testcontainers.ContainerCustomizer) {
	t.Helper()
	images := IntegrationImageSet(t)
	image := images.Essential
	if images.All != "" {
		image = images.All
	}
	return image, []testcontainers.ContainerCustomizer{ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images))}
}

// IntegrationImageSet is the image set of NativeIntegrationImages: the role
// images CI supplies, or an All set of the local aggregate image. A test that
// changes one role, such as MGR, starts from it.
func IntegrationImageSet(t *testing.T) ceph.ImageSet {
	t.Helper()
	if !roleLayout(os.Getenv) {
		return ceph.ImageSet{All: EssentialImage(t)}
	}
	images := ceph.ImageSet{Essential: os.Getenv("CEPH_TEST_ESSENTIAL_IMAGE"), Client: os.Getenv("CEPH_TEST_CLIENT_IMAGE"), CephFS: os.Getenv("CEPH_TEST_CEPHFS_IMAGE"), RBDAux: os.Getenv("CEPH_TEST_RBD_AUX_IMAGE"), RGW: os.Getenv("CEPH_TEST_RGW_IMAGE")}
	if images.Essential == "" {
		t.Fatal("missing essential image")
	}
	return images
}

// SeparateRoleImages is IntegrationImageSet for a test about what an image of
// one role lacks. One image of every role lacks nothing.
func SeparateRoleImages(t *testing.T) ceph.ImageSet {
	t.Helper()
	images := IntegrationImageSet(t)
	if images.All != "" || images.Essential == images.Client {
		t.Skip("not applicable: one image has the tools of every role")
	}
	return images
}

// PairImages selects the role images of one release of a pair, with the
// functional-test default of IntegrationImages. A test that gives one role the
// other release changes images first.
func PairImages(t *testing.T, images ceph.ImageSet) (string, []testcontainers.ContainerCustomizer) {
	t.Helper()
	return images.Essential, []testcontainers.ContainerCustomizer{ceph.WithImageOptions(ceph.ImageOptions{}.WithImageSet(images)), FunctionalOSDConfig(t)}
}

// NewPairCluster starts a cluster from images with run and attaches a client of
// their client image.
func NewPairCluster(t *testing.T, run ClusterRun, images ceph.ImageSet, customizers ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	image, opts := PairImages(t, images)
	return newServiceCluster(t, run, image, images.Client, append(opts, customizers...)...)
}

// Service tests run sequentially to fit the local Docker VM's 4 GiB budget.
func NewServiceCluster(t *testing.T, customizers ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	image, opts := IntegrationImages(t)
	opts = append(opts, customizers...)
	return NewServiceClusterWithOptions(t, image, opts...)
}

// This variant keeps the caller's initial topology, including zero OSDs.
func NewServiceClusterWithOptions(t *testing.T, image string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	return NewServiceClusterRun(t, ceph.Run, image, opts...)
}

// ClusterRun is ceph.Run or a service package's Run.
type ClusterRun func(context.Context, string, ...testcontainers.ContainerCustomizer) (*ceph.Container, error)

// serviceRun adapts a service package's Run, which returns its own Container
// embedding *ceph.Container, to ClusterRun.
func serviceRun[C any](run func(context.Context, string, ...testcontainers.ContainerCustomizer) (*C, error), cluster func(*C) *ceph.Container) ClusterRun {
	return func(ctx context.Context, img string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, error) {
		c, err := run(ctx, img, opts...)
		if c == nil {
			return nil, err
		}
		return cluster(c), err
	}
}

var (
	RBDRun    = serviceRun(rbd.Run, func(c *rbd.Container) *ceph.Container { return c.Container })
	CEPHFSRun = serviceRun(cephfs.Run, func(c *cephfs.Container) *ceph.Container { return c.Container })
	RGWRun    = serviceRun(rgw.Run, func(c *rgw.Container) *ceph.Container { return c.Container })
)

// NewServiceClusterRun starts a cluster with run and attaches a client. In a
// roles batch the client runs the batch's client role image.
func NewServiceClusterRun(t *testing.T, run ClusterRun, image string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	return newServiceCluster(t, run, image, NativeClientImage(t, image), opts...)
}

func newServiceCluster(t *testing.T, run ClusterRun, image, clientImage string, opts ...testcontainers.ContainerCustomizer) (*ceph.Container, testcontainers.Container) {
	t.Helper()
	cluster, err := run(t.Context(), image, opts...)
	cleanupCluster(t, cluster, 2*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	client, err := testcontainers.Run(t.Context(), clientImage, cluster.WithClient(),
		ceph.WithIdleEntrypoint(),
		clusterutil.WaitReady(servicehook.StartupTimeout(cluster), wait.ForExec([]string{"ceph", "--connect-timeout", "5", "status"})),
	)
	if client != nil {
		testcontainers.CleanupContainer(t, client)
	}
	if err != nil {
		t.Fatal(err)
	}
	return cluster, client
}

func AdvanceServiceTopology(t *testing.T, ctx context.Context, cluster *ceph.Container) {
	t.Helper()
	original := clusteraccess.OSDs(t, cluster)[0]
	added, err := cluster.AddOSD(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if err := ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	LogStatus(t, ctx, cluster, "service data after OSD addition")
	if err := original.Remove(ctx); err != nil {
		t.Fatal(err)
	}
	if err := ObserveCluster(cluster).WaitForClean(ctx); err != nil {
		t.Fatal(err)
	}
	LogStatus(t, ctx, cluster, "service data after original OSD removal")
	t.Logf("service topology 2 -> 3 -> 2: added osd.%d, removed original osd.%d", added.ID, original.ID)
}

// ToolkitContainer returns an owned client runtime for a second native oracle.
// Keep daemon-local admin sockets and process observation on their daemon.
func ToolkitContainer(t *testing.T, cluster *ceph.Container) testcontainers.Container {
	t.Helper()
	client, err := cluster.ClientContainer(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	return client
}

// NativeClientImage relocates independent toolkit oracles without changing
// arbitrary application images (for example Vault or a custom go-ceph client).
func NativeClientImage(t *testing.T, aggregate string) string {
	t.Helper()
	if !roleLayout(os.Getenv) {
		return aggregate
	}
	image := os.Getenv("CEPH_TEST_CLIENT_IMAGE")
	if image == "" {
		t.Fatal("missing roles client image for native oracle")
	}
	return image
}

func NativeMirrorImage(t *testing.T, role, aggregate string) string {
	t.Helper()
	if !roleLayout(os.Getenv) {
		return aggregate
	}
	variable := "CEPH_TEST_RBD_AUX_IMAGE"
	if role == "cephfs" {
		variable = "CEPH_TEST_CEPHFS_IMAGE"
	}
	image := os.Getenv(variable)
	if image == "" {
		t.Fatalf("missing roles %s mirror runtime", role)
	}
	return image
}

func cleanupCluster(t *testing.T, cluster *ceph.Container, bound time.Duration) {
	t.Helper()
	if cluster != nil {
		t.Cleanup(func() {
			ReleaseAfterDiagnostics(t, bound, func(ctx context.Context) {
				// The current MONs and MGRs too: after a MON replacement the
				// first MON is gone, and MGR modules serve mirror commands.
				ctrs := diagnosticContainers(t, ctx, cluster)
				seen := make(map[string]bool)
				for _, ctr := range ctrs {
					if ctr == nil || seen[ctr.GetContainerID()] {
						continue
					}
					seen[ctr.GetContainerID()] = true
					logCtx, logCancel := context.WithTimeout(ctx, 5*time.Second)
					MultiClusterLogContainer(t, logCtx, ctr)
					logCancel()
				}
			}, func(ctx context.Context) {
				if err := cluster.Terminate(ctx); err != nil {
					t.Errorf("terminate cluster: %v", err)
				}
			})
		})
	}
}

func MultiClusterLogContainer(t *testing.T, ctx context.Context, ctr testcontainers.Container) {
	t.Helper()
	if ctr == nil {
		return
	}
	if state, err := ctr.State(ctx); err == nil && state != nil {
		t.Logf("container %s state: status=%s exit=%d oom=%t started=%s finished=%s", ctr.GetContainerID(), state.Status, state.ExitCode, state.OOMKilled, state.StartedAt, state.FinishedAt)
	}
	LogContainerTail(t, ctx, ctr, nil)
}

// LogContainerTail keeps only the last 16 KB. For sensitive logs,
// omit clipped lines before redacting the remaining excerpt.
func LogContainerTail(t *testing.T, ctx context.Context, ctr testcontainers.Container, redact func(string) string) {
	t.Helper()
	report := func(kind string, err error) {
		message := err.Error()
		if redact != nil {
			message = redact(message)
		}
		t.Logf("container %s logs %s: %s", ctr.GetContainerID(), kind, message)
	}
	logs, err := ctr.Logs(ctx)
	if err != nil {
		report("unavailable", err)
		return
	}
	tail, err := readLogTail(ctx, logs, redact)
	if err != nil {
		report("incomplete", err)
	}
	if tail != "" {
		t.Logf("container %s log excerpt:\n%s", ctr.GetContainerID(), tail)
	}
}

const logTailLimit = 16000

type logTail []byte

func (tail *logTail) Write(p []byte) (int, error) {
	n := len(p)
	if n >= logTailLimit {
		*tail = append((*tail)[:0], p[n-logTailLimit:]...)
	} else {
		if excess := len(*tail) + n - logTailLimit; excess > 0 {
			*tail = (*tail)[excess:]
		}
		*tail = append(*tail, p...)
	}
	return n, nil
}

func readLogTail(ctx context.Context, logs io.ReadCloser, redact func(string) string) (string, error) {
	var tail logTail
	n, err := io.Copy(&tail, logs)
	err = errors.Join(err, ctx.Err(), logs.Close())
	data := string(tail)
	if redact != nil {
		// Neither end of a partial line is safe to redact by exact match.
		if err != nil {
			return "", err
		}
		if n > logTailLimit {
			_, data, _ = strings.Cut(data, "\n")
		}
		data = redact(data)
	}
	if len(data) > logTailLimit {
		data = data[len(data)-logTailLimit:]
	}
	return data, err
}
