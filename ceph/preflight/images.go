package preflight

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clockimage"
	"github.com/testcontainers/testcontainers-go"
)

// ImageContract selects the operation whose image prerequisites are checked.
// It does not certify every capability of a role image or a Ceph release.
type ImageContract string

const (
	// ImageContractObjectstoreTool checks the supervisor and ceph-objectstore-tool.
	ImageContractObjectstoreTool ImageContract = "ceph-objectstore-tool"
	// ImageContractBluestoreTool checks the supervisor and ceph-bluestore-tool.
	ImageContractBluestoreTool ImageContract = "ceph-bluestore-tool"
	// ImageContractKVStoreTool checks the supervisor and ceph-kvstore-tool.
	ImageContractKVStoreTool ImageContract = "ceph-kvstore-tool"
	// ImageContractMonstoreTool checks the supervisor and ceph-monstore-tool.
	ImageContractMonstoreTool ImageContract = "ceph-monstore-tool"
	// ImageContractMonitorValidation checks the retained MON image used to
	// validate stores before coordinated reopen.
	ImageContractMonitorValidation ImageContract = "monitor-validation"
	// ImageContractBlockIO checks the tools used by the block I/O keeper.
	ImageContractBlockIO ImageContract = "blockio"
	// ImageContractNetem checks the network helper's image tools.
	ImageContractNetem ImageContract = "netem"
	// ImageContractZoneBoundary checks the zone router and route agent tools.
	ImageContractZoneBoundary ImageContract = "zone-boundary"
	// ImageContractCapture checks the packet capture helper's image contract.
	ImageContractCapture ImageContract = "capture"
	// ImageContractClock checks the clock interposer and its build manifest.
	ImageContractClock ImageContract = "clock"
	// ImageContractNativeCommand checks the Python native-command supervisor.
	ImageContractNativeCommand ImageContract = "native-command"
	// ImageContractBootstrap checks the MON bootstrap's executable requirements.
	ImageContractBootstrap ImageContract = "bootstrap"
	// ImageContractRGWMetadata checks curl used for multisite metadata requests.
	ImageContractRGWMetadata ImageContract = "rgw-metadata"
	// ImageContractImmutableObjectCache checks the Python supervisor, cache
	// daemon, plugin, flock and Python renameat2 binding. Filesystem rename support is an engine
	// check of CapabilityImmutableObjectCache, not an image prerequisite.
	ImageContractImmutableObjectCache ImageContract = "immutable-object-cache"
	// ImageContractDashboard checks the image's native Dashboard module
	// metadata using an owned temporary MON and MGR, without OSDs.
	ImageContractDashboard ImageContract = "dashboard"
)

const (
	// CheckKeyImageObjectstoreTool checks executable lookup for ceph-objectstore-tool.
	CheckKeyImageObjectstoreTool CheckKey = "image.ceph-objectstore-tool"
	// CheckKeyImageBluestoreTool checks executable lookup for ceph-bluestore-tool.
	CheckKeyImageBluestoreTool CheckKey = "image.ceph-bluestore-tool"
	// CheckKeyImageKVStoreTool checks executable lookup for ceph-kvstore-tool.
	CheckKeyImageKVStoreTool CheckKey = "image.ceph-kvstore-tool"
	// CheckKeyImageMonstoreTool checks executable lookup for ceph-monstore-tool.
	CheckKeyImageMonstoreTool CheckKey = "image.ceph-monstore-tool"
	// CheckKeyImageShell checks sh for MON store validation.
	CheckKeyImageShell CheckKey = "image.sh"
	// CheckKeyImageCat checks cat for MON store validation.
	CheckKeyImageCat CheckKey = "image.cat"
	// CheckKeyImageNetemTools is the netem helper's image prerequisites.
	CheckKeyImageNetemTools CheckKey = "image.netem-tools"
	// CheckKeyImageZoneTools is the zone router and route agent executable lookup.
	CheckKeyImageZoneTools CheckKey = "image.zone-tools"
	// CheckKeyImageCapture is the packet capture helper's image prerequisites.
	CheckKeyImageCapture CheckKey = "image.capture"
	// CheckKeyImageClock is the clock manifest and interposer admission check.
	CheckKeyImageClock CheckKey = "image.clock-interposer"
	// CheckKeyImagePython is the Python native-command supervisor.
	CheckKeyImagePython CheckKey = "image.python3"
	// CheckKeyImageBootstrapTools is the MON bootstrap's executable lookup.
	CheckKeyImageBootstrapTools CheckKey = "image.bootstrap-tools"
	// CheckKeyImageCurl is the RGW metadata transport's curl lookup.
	CheckKeyImageCurl CheckKey = "image.curl"
	// CheckKeyImageCacheRename is Python's ctypes and libc renameat2 binding.
	CheckKeyImageCacheRename CheckKey = "image.cache.renameat2"
	// CheckKeyImageCacheFlock is the immutable cache's flock executable.
	CheckKeyImageCacheFlock CheckKey = "image.cache.flock"
	// CheckKeyImageCacheBinary is the immutable object cache executable.
	CheckKeyImageCacheBinary CheckKey = "image.cache.binary"
	// CheckKeyImageCachePlugin is the librbd parent_cache plugin.
	CheckKeyImageCachePlugin CheckKey = "image.cache.plugin"
	// CheckKeyImageDashboard is the native MGR's Dashboard module metadata.
	CheckKeyImageDashboard CheckKey = "image.dashboard"
)

// ImageRequest checks Image as the given Contract, using the reference as
// supplied. BootstrapImage is required only for ImageContractDashboard: the
// essential image of its temporary MON. The MGR always runs Image. Other
// contracts refuse BootstrapImage; none implicitly selects a companion image.
type ImageRequest struct {
	Image          string
	Contract       ImageContract
	BootstrapImage string
}

// ImageResult records one requested image contract. Image is the caller's
// reference; ImageID is the image ID observed on the subject container, when
// readable. Checks contain only fixed reasons, never raw probe output.
type ImageResult struct {
	Image    string        `json:"image"`
	ImageID  string        `json:"image_id,omitempty"`
	Contract ImageContract `json:"contract"`
	Checks   []Check       `json:"checks"`
}

// Verdict is unavailable if any requirement was proved missing, otherwise
// unknown if a check did not conclude, otherwise observed. It does not
// predict that an operation, its effect or recovery will succeed.
//
//purpose:observation
func (r ImageResult) Verdict() State {
	if len(r.Checks) == 0 {
		return StateNotRun
	}
	state := StateObserved
	for _, check := range r.Checks {
		if check.State == StateUnavailable {
			return StateUnavailable
		}
		if check.State != StateObserved {
			state = StateUnknown
		}
	}
	return state
}

// ImageReport is one snapshot of explicitly requested image checks. Helpers
// records every temporary container and its confirmed removal. No credentials,
// raw Docker errors, environment, paths or raw probe output enter the report.
type ImageReport struct {
	SchemaVersion int           `json:"schema_version"`
	Images        []ImageResult `json:"images"`
	Helpers       []HelperRun   `json:"helpers,omitempty"`
}

// imageContract is everything that one ImageContract adds to the shared
// image check: the checks it plans, the container it runs and its probe.
type imageContract struct {
	checks []CheckKey
	// options run the contract's container as the operation does.
	options func() []testcontainers.ContainerCustomizer
	// probe checks the image in that container and sets every one of checks.
	probe imageProbe
	// created leaves the container unstarted; its probe reads files only.
	created bool
	// observe replaces options and probe for a contract that one container
	// cannot check. It starts, records and removes its own resources.
	observe imageObservation
}

type (
	imageProbe       func(ctx context.Context, c checker, request ImageRequest, helper probeContainer, result *ImageResult) error
	imageObservation func(ctx context.Context, c checker, request ImageRequest, result *ImageResult, report *ImageReport) []error
)

// imageContracts defines each contract once, by operation and independent of
// role tags. Offline checks share the native supervisor. Keep their executable
// lists in sync with offline tool callers and validateRecoveryStore in
// ceph/mon_recovery.go. .github/scripts/check_image_requirements.py reads the
// checks from this literal: keep them first, and name the functions.
var imageContracts = map[ImageContract]imageContract{
	ImageContractObjectstoreTool:      {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageObjectstoreTool}, options: idleImageOptions, probe: probeOfflineImage},
	ImageContractBluestoreTool:        {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageBluestoreTool}, options: idleImageOptions, probe: probeOfflineImage},
	ImageContractKVStoreTool:          {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageKVStoreTool}, options: idleImageOptions, probe: probeOfflineImage},
	ImageContractMonstoreTool:         {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageMonstoreTool}, options: idleImageOptions, probe: probeOfflineImage},
	ImageContractMonitorValidation:    {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageKVStoreTool, CheckKeyImageMonstoreTool, CheckKeyImageShell, CheckKeyImageCat}, options: idleImageOptions, probe: probeOfflineImage},
	ImageContractBlockIO:              {checks: []CheckKey{CheckKeyBlockIOImageTools}, options: blockIOHelperOptions, probe: probeBlockIOImage},
	ImageContractNetem:                {checks: []CheckKey{CheckKeyImageNetemTools}, options: netemImageOptions, probe: probeNetemImage},
	ImageContractZoneBoundary:         {checks: []CheckKey{CheckKeyImageZoneTools}, observe: observeZoneImage},
	ImageContractCapture:              {checks: []CheckKey{CheckKeyImageCapture}, options: captureImageOptions, probe: probeCaptureImage},
	ImageContractClock:                {checks: []CheckKey{CheckKeyImageClock}, options: clockimage.Options, probe: probeClockImage, created: true},
	ImageContractNativeCommand:        {checks: []CheckKey{CheckKeyImagePython}, options: idleImageOptions, probe: probeNativeCommandImage},
	ImageContractBootstrap:            {checks: []CheckKey{CheckKeyImageBootstrapTools}, options: bootstrapImageOptions, probe: probeBootstrapImage},
	ImageContractRGWMetadata:          {checks: []CheckKey{CheckKeyImageCurl}, options: idleImageOptions, probe: probeCurlImage},
	ImageContractImmutableObjectCache: {checks: []CheckKey{CheckKeyImagePython, CheckKeyImageCacheRename, CheckKeyImageCacheFlock, CheckKeyImageCacheBinary, CheckKeyImageCachePlugin}, options: idleImageOptions, probe: probeCacheImage},
	ImageContractDashboard:            {checks: []CheckKey{CheckKeyImageDashboard}, observe: observeDashboardImage},
}

// ObserveImages checks the given image contracts on the engine selected by
// testcontainers. It uses each operation's user and entrypoint and removes
// temporary resources with an independent cleanup budget. Offline contracts
// run a supervised no-op and look up executables without running store tools.
// Dashboard starts a minimal MON/MGR fixture to read actual native module
// metadata. Other checks start no Ceph daemon; clock never starts its container.
// A missing image prerequisite is unavailable with KindImage; an interrupted
// or inconclusive observation is unknown with an error. Image checks do not
// change the engine verdicts of Observe or load kernel modules.
//
//purpose:observation
func ObserveImages(ctx context.Context, requests ...ImageRequest) (*ImageReport, error) {
	return checker{}.checkImages(ctx, requests)
}

func (c checker) checkImages(ctx context.Context, requests []ImageRequest) (*ImageReport, error) {
	for _, request := range requests {
		if _, ok := imageContracts[request.Contract]; !ok {
			return nil, failure(ceph.ErrInvalidRequest, "unknown image contract %q", request.Contract)
		}
		if request.Image == "" {
			return nil, failure(ceph.ErrInvalidRequest, "image contract %s needs an image", request.Contract)
		}
		if (request.Contract == ImageContractDashboard) != (request.BootstrapImage != "") {
			return nil, failure(ceph.ErrInvalidRequest, "BootstrapImage is required only for the dashboard image contract")
		}
	}
	report := &ImageReport{SchemaVersion: SchemaVersion, Images: make([]ImageResult, 0, len(requests))}
	var errs []error
	for _, request := range requests {
		result := ImageResult{Image: request.Image, Contract: request.Contract}
		contract := imageContracts[request.Contract]
		for _, key := range contract.checks {
			result.Checks = append(result.Checks, Check{Key: key, State: StateUnknown})
		}
		bounded, cancel := context.WithTimeout(ctx, operationTimeout)
		if contract.observe != nil {
			errs = append(errs, contract.observe(bounded, c, request, &result, report)...)
		} else {
			errs = append(errs, c.observeImage(bounded, contract, request, &result, report)...)
		}
		cancel()
		report.Images = append(report.Images, result)
	}
	return report, errors.Join(errs...)
}

func imageSet(result *ImageResult, key CheckKey, state State, kind Kind, reason, guidance string) {
	for i := range result.Checks {
		if result.Checks[i].Key == key {
			result.Checks[i].State, result.Checks[i].Kind = state, kind
			result.Checks[i].Source = SourceHelperProbe
			result.Checks[i].Reason, result.Checks[i].Guidance = reason, guidance
			return
		}
	}
	panic(fmt.Sprintf("unplanned image check %s", key))
}

func imageAll(result *ImageResult, state State, kind Kind, reason string) {
	for _, check := range slices.Clone(result.Checks) {
		imageSet(result, check.Key, state, kind, reason, "")
	}
}
