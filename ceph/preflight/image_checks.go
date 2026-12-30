package preflight

import (
	"bytes"
	"context"
	"errors"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	control "github.com/JSYoo5B/ceph-testcontainers-go/internal/blockio"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/captureprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clockimage"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/imageexec"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/netem"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/rbdcache"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/roleprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/zoneimage"
	"github.com/google/uuid"
	"github.com/testcontainers/testcontainers-go"
)

// imageIdentity is optional for substitutes that do not model image metadata.
//
//testdouble:dependency-port
type imageIdentity interface {
	ImageID(context.Context) string
}

func (d dockerContainer) ImageID(ctx context.Context) string {
	inspection, err := d.ctr.Inspect(ctx)
	if err != nil || inspection == nil {
		return ""
	}
	return inspection.Image
}

// imageFiles exposes the unstarted clock container to the shared file reader.
//
//testdouble:dependency-port
type imageFiles interface {
	Files() testcontainers.Container
}

func (d dockerContainer) Files() testcontainers.Container { return d.ctr }

// imageStartFailure recognizes an init process that started but could not
// execute the operation's entrypoint; a failed exec alone is inconclusive.
//
//testdouble:dependency-port
type imageStartFailure interface {
	ImageStartFailure(context.Context) bool
}

func (d dockerContainer) ImageStartFailure(ctx context.Context) bool {
	return imageexec.ContainerFailure(ctx, d.ctr)
}

func imageOptions(contract ImageContract) []testcontainers.ContainerCustomizer {
	switch contract {
	case ImageContractBlockIO:
		return []testcontainers.ContainerCustomizer{testcontainers.CustomizeRequestOption(func(req *testcontainers.GenericContainerRequest) error {
			req.ContainerRequest = control.HelperRequest(req.Image, "tcpre-"+uuid.NewString())
			return nil
		})}
	case ImageContractNetem:
		return netem.HelperOptions("none")
	case ImageContractCapture:
		return captureprobe.HelperOptions("none", []string{"sleep", "infinity"})
	case ImageContractClock:
		return clockimage.Options()
	case ImageContractBootstrap:
		return []testcontainers.ContainerCustomizer{
			testcontainers.WithEntrypoint("/bin/sh"),
			testcontainers.WithCmd("-c", "exec sleep infinity"),
		}
	default:
		return []testcontainers.ContainerCustomizer{ceph.WithIdleEntrypoint()}
	}
}

func imageStartError(ctx context.Context, err error, op string) error {
	kind := ceph.ErrEnvironmentUnavailable
	if errors.As(err, new(*pullError)) {
		kind = ceph.ErrImageCapability
	}
	return cause(ctx, err, kind, op)
}

func (c checker) observeImage(ctx context.Context, request ImageRequest, result *ImageResult, report *ImageReport) []error {
	lifetime := &Report{}
	r := &resources{report: lifetime}
	helper, err := r.container(ctx, c.prober(), "image."+string(request.Contract), request.Image, imageOptions(request.Contract)...)
	var errs []error
	if err != nil {
		if !interrupted(ctx, err) && !providingImage(err) && imageexec.MissingExecutable(err) {
			imageAll(result, StateUnavailable, KindImage, "the image cannot execute the operation's entrypoint")
		} else {
			op := "start the image probe"
			switch {
			case errors.As(err, new(*imageEngineError)):
				op = "access the probe image"
			case errors.As(err, new(*pullError)):
				op = "pull the probe image"
			}
			imageAll(result, StateUnknown, "", "the engine could not "+op)
			errs = append(errs, imageStartError(ctx, err, op))
		}
		for i := range result.Checks {
			result.Checks[i].Source = SourceHelperStart
		}
	} else {
		if identity, ok := helper.(imageIdentity); ok {
			result.ImageID = identity.ImageID(ctx)
		}
		if request.Contract == ImageContractClock {
			lifetime.Helpers[0].Started = false
		}
		if err := c.probeImage(ctx, request, helper, result); err != nil {
			start, ok := helper.(imageStartFailure)
			if !interrupted(ctx, err) && ok && start.ImageStartFailure(ctx) {
				imageAll(result, StateUnavailable, KindImage, "the image cannot execute the operation's entrypoint")
			} else {
				errs = append(errs, err)
			}
		}
	}
	errs = append(errs, r.release(ctx, 0)...)
	report.Helpers = append(report.Helpers, lifetime.Helpers...)
	return errs
}

// imageOutcome never publishes the operation's error text, which can contain
// paths and raw output. Only the shared error category determines the verdict.
func imageOutcome(ctx context.Context, result *ImageResult, key CheckKey, err error) error {
	switch {
	case interrupted(ctx, err):
		imageSet(result, key, StateUnknown, "", "the image probe was interrupted", "")
		return cause(ctx, err, ceph.ErrNativeFailure, "probe the image")
	case err == nil:
		imageSet(result, key, StateObserved, "", "", "")
		return nil
	case errors.Is(err, ceph.ErrImageCapability), errors.Is(err, clockimage.ErrCapability), errors.Is(err, zoneimage.ErrCapability):
		imageSet(result, key, StateUnavailable, KindImage, "the image does not meet this operation requirement", "use an image that meets the requested contract")
		return nil
	default:
		imageSet(result, key, StateUnknown, "", "the image probe did not conclude", "")
		return failure(ceph.ErrNativeFailure, "the image probe did not conclude")
	}
}

func (c checker) probeImage(ctx context.Context, request ImageRequest, helper probeContainer, result *ImageResult) error {
	switch request.Contract {
	case ImageContractClock:
		files, ok := helper.(imageFiles)
		if !ok {
			return imageOutcome(ctx, result, CheckKeyImageClock, errors.New("image file reader unavailable"))
		}
		manifest, interposer, err := clockimage.ReadFiles(ctx, files.Files())
		if err == nil {
			_, err = clockimage.Validate(request.Image, manifest, interposer)
		}
		return imageOutcome(ctx, result, CheckKeyImageClock, err)
	case ImageContractObjectstoreTool, ImageContractBluestoreTool, ImageContractKVStoreTool, ImageContractMonstoreTool, ImageContractMonitorValidation:
		return probeOfflineImage(ctx, helper, result)
	case ImageContractNativeCommand:
		return probeImageSupervisor(ctx, helper, result)
	case ImageContractImmutableObjectCache:
		return probeCacheImage(ctx, helper, result)
	case ImageContractNetem:
		probe, err := netem.RunScript(ctx, helper.Run, "check the netem image", "image")
		if err == nil {
			err = probe.CheckImage()
		}
		return imageOutcome(ctx, result, CheckKeyImageNetemTools, err)
	}
	var argv []string
	key := result.Checks[0].Key
	supervise := false
	switch request.Contract {
	case ImageContractBlockIO:
		argv = []string{"python3", "-I", "-c", control.ImageProbeScript}
	case ImageContractCapture:
		argv = captureprobe.ImageArgv()
	case ImageContractBootstrap:
		var err error
		argv, err = c.runChecks().BootstrapToolsArgv()
		if err != nil {
			return imageOutcome(ctx, result, key, err)
		}
	case ImageContractRGWMetadata:
		argv, supervise = roleprobe.CurlArgv(), true
	}
	var run supervised.Report
	var err error
	if supervise {
		run, err = helper.Run(ctx, "check the image requirement", argv...)
	} else {
		run, err = helper.Exec(ctx, argv...)
	}
	if err != nil || commandFailed(run) {
		if supervised.MissingPython(err) {
			err = ceph.ErrImageCapability
		}
		if err == nil {
			err = errors.New("image command incomplete")
		}
		imageAll(result, StateUnknown, "", "the image probe did not conclude")
		return imageOutcome(ctx, result, key, err)
	}
	switch request.Contract {
	case ImageContractBlockIO:
		if run.ExitCode == 126 || run.ExitCode == 127 {
			return imageOutcome(ctx, result, key, ceph.ErrImageCapability)
		}
		if run.ExitCode != 0 {
			return imageOutcome(ctx, result, key, errors.New("image probe exited without a result"))
		}
		var gate control.Gate
		gate, err = control.ParseImageProbe(run.Stdout)
		if err == nil && gate.State == control.GateUnavailable && gate.Kind == control.GateImage {
			err = ceph.ErrImageCapability
		} else if err == nil && gate.State != control.GateObserved {
			err = errors.New("inconclusive image gate")
		}
	case ImageContractCapture:
		var probe captureprobe.Report
		probe, err = captureprobe.Parse(captureprobe.Result{ExitCode: run.ExitCode, Stdout: run.Stdout, Stderr: run.Stderr})
		if err == nil {
			err = probe.CheckImage()
		}
	case ImageContractBootstrap:
		if run.ExitCode != 0 {
			kind, refused := c.runChecks().BootstrapRefusal(append(bytes.Clone(run.Stdout), run.Stderr...))
			if refused && errors.Is(kind, ceph.ErrImageCapability) {
				err = ceph.ErrImageCapability
			} else {
				err = errors.New("bootstrap lookup did not conclude")
			}
		}
	case ImageContractRGWMetadata:
		if roleprobe.MissingCurl(run.ExitCode) {
			err = ceph.ErrImageCapability
		} else if run.ExitCode != 0 {
			err = errors.New("curl lookup did not conclude")
		}
	}
	return imageOutcome(ctx, result, key, err)
}

// probeImageSupervisor uses the operation's actual supervisor so that an
// interpreter with ctypes but no Linux process API is not accepted as usable.
func probeImageSupervisor(ctx context.Context, helper probeContainer, result *ImageResult) error {
	run, err := helper.Run(ctx, "check the image supervisor", "python3", "-I", "-c", "pass")
	if err != nil {
		if supervised.MissingPython(err) {
			err = ceph.ErrImageCapability
		}
		return imageOutcome(ctx, result, CheckKeyImagePython, err)
	}
	switch {
	case commandFailed(run):
		err = errors.New("image supervisor command incomplete")
	case run.ExitCode == 126 || run.ExitCode == 127:
		err = ceph.ErrImageCapability
	case run.ExitCode != 0:
		err = errors.New("supervisor did not conclude")
	}
	return imageOutcome(ctx, result, CheckKeyImagePython, err)
}

// probeCacheImage records the supervisor independently of the four cache
// lookups. A failed supervisor does not prove that ctypes or a cache tool is
// absent, and the raw lookups can still observe those image requirements.
func probeCacheImage(ctx context.Context, helper probeContainer, result *ImageResult) error {
	supervisorErr := probeImageSupervisor(ctx, helper, result)
	run, err := helper.Exec(ctx, rbdcache.ImageProbeArgv()...)
	var probe rbdcache.ImageProbe
	if err == nil && !commandFailed(run) && run.ExitCode == 0 {
		probe, err = rbdcache.ParseImageProbe(run.Stdout)
	} else if err == nil {
		err = errors.New("cache probe did not conclude")
	}
	if err != nil {
		for _, check := range result.Checks {
			if check.Key != CheckKeyImagePython {
				imageSet(result, check.Key, StateUnknown, "", "the image probe did not conclude", "")
			}
		}
		return errors.Join(supervisorErr, cause(ctx, err, ceph.ErrNativeFailure, "the cache image probe did not conclude"))
	}
	var errs []error
	errs = append(errs, supervisorErr)
	for _, check := range result.Checks {
		if check.Key == CheckKeyImagePython {
			continue
		}
		requirement := strings.TrimPrefix(string(check.Key), "image.cache.")
		errs = append(errs, imageOutcome(ctx, result, check.Key, probe.Check(requirement)))
	}
	return errors.Join(errs...)
}

// Look up executables without running a toolkit or mounting any store.
// Keep lookup evidence independent of the native-command supervisor.
func probeOfflineImage(ctx context.Context, helper probeContainer, result *ImageResult) error {
	errs := []error{probeImageSupervisor(ctx, helper, result)}
	// The lookup itself requires Python. Leave dependent checks unrun.
	for _, check := range result.Checks {
		if check.Key == CheckKeyImagePython && check.State == StateUnavailable {
			for _, dependent := range result.Checks {
				if dependent.Key != CheckKeyImagePython {
					imageSet(result, dependent.Key, StateNotRun, "", "executable lookup requires python3", "use an image with python3")
				}
			}
			return nil
		}
	}
	for _, check := range result.Checks {
		if check.Key == CheckKeyImagePython {
			continue
		}
		tool := strings.TrimPrefix(string(check.Key), "image.")
		run, err := helper.Exec(ctx, "python3", "-I", "-c", offlineLookup, tool)
		if err == nil {
			switch {
			case commandFailed(run) || run.ExitCode != 0:
				err = errors.New("offline lookup incomplete")
			case string(run.Stdout) == "missing\n":
				err = ceph.ErrImageCapability
			case string(run.Stdout) != "found\n":
				err = errors.New("unexpected offline lookup result")
			}
		}
		errs = append(errs, imageOutcome(ctx, result, check.Key, err))
	}
	return errors.Join(errs...)
}

const offlineLookup = `import shutil, sys
print("found" if shutil.which(sys.argv[1]) else "missing")`
