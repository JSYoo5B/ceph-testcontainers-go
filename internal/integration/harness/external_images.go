package harness

import (
	"os"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/fault"
	"github.com/JSYoo5B/ceph-testcontainers-go/fault/blockio"
)

// Images that tests start beside Ceph. A test takes them from here and never
// names one itself; externalImages says which tests use each.
const (
	KafkaImage    = "apache/kafka:4.4.0"
	RabbitMQImage = "rabbitmq:4.4.2-management-alpine"
	KeycloakImage = "quay.io/keycloak/keycloak:26.8.4"
	vaultImage    = "hashicorp/vault:1.21.4"
	// captureImage is the published helper of packet-capture contract 1. The
	// capture package itself selects no helper.
	captureImage = "ghcr.io/jsyoo5b/ceph-testcontainers-capture:v1"
	// BusyboxImage has a shell, and no Ceph tool, configuration or credential.
	BusyboxImage = "busybox:1.37.0"
	// FilesystemImage is the published helper of fs helper contract 1. It has
	// the ext4, XFS and Btrfs tools and the fault modes of krbd.FormatterMode.
	FilesystemImage = "ghcr.io/jsyoo5b/ceph-testcontainers-fs:v1"
	PythonImage     = "python:3.13.5-alpine3.22"
	// officialCephImage is completed by the release of the job.
	officialCephImage = "quay.io/ceph/ceph:v"
	// RefusedUpgradeImage is the newest supported release, which Ceph refuses
	// to upgrade to from Reef, three releases before. test_release_defaults.py
	// compares it with RELEASES.
	RefusedUpgradeImage = "ghcr.io/jsyoo5b/ceph-testcontainers-essential:official-21.2.2"
)

// externalImages lists, for each image, the tests that start it, as test names
// or patterns of names. .github/scripts/tests.py reads these lines and pulls
// the images of the chosen tests before go test, so keep one entry on a line
// and name images by constants. An image can have several entries. When the
// environment variable is set, its image replaces the declared one.
var externalImages = []struct{ image, variable, tests string }{
	{image: KafkaImage, tests: "TestRGWBrokerNotifications"},
	{image: RabbitMQImage, tests: "TestRGWBrokerNotifications"},
	{image: KeycloakImage, tests: "TestRGWWebIdentity"},
	{image: vaultImage, variable: "CEPH_TEST_VAULT_IMAGE", tests: "TestRGWExternalKMS TestRGWProtocolBackends"},
	{image: captureImage, variable: "CEPH_TEST_CAPTURE_IMAGE", tests: "TestCapture* TestPreflightHelperImageContracts"},
	{image: blockio.HelperImage, variable: "CEPH_TEST_BLOCKIO_HELPER_IMAGE", tests: "TestBlockIOMainDeviceRecovery TestBlockIOReleaseAfterFailedAttach TestPreflightBlockIOMatchesOperation TestPreflightHelperImageContracts"},
	{image: fault.ClockHelperImage, variable: "CEPH_TEST_CLOCK_HELPER_IMAGE", tests: "TestClockOffsetMonitors TestPreflightHelperImageContracts"},
	{image: BusyboxImage, tests: "TestCapture* TestRecoverableBridge* TestNativeCommands TestRollingUpgradeResumesAfterInterruptions"},
	{image: BusyboxImage, tests: "TestPreflightBlockIOMatchesOperation TestPreflightKernelClientsMatchRegistration"},
	{image: BusyboxImage, tests: "TestKernelClientOwnerLoss TestKernelClientDiagnostics TestHostNetworkKernelClientDiagnostics"},
	{image: BusyboxImage, tests: "TestKRBDFilesystem* TestKRBDFixture TestKRBDDeviceReuse TestKRBDFencedWriterHandover TestKRBDHelperNetwork TestKRBDLiveGrowth TestKRBDNamespace TestHostNetworkKRBD*"},
	{image: BusyboxImage, tests: "TestCephFSKernelMount TestCephFSKernelMountByteQuota TestCephFSKernelMountDisplaced TestCephFSKernelMountEviction TestCephFSKernelMountHelperNetwork"},
	{image: BusyboxImage, tests: "TestCephFSKernelMountSeededClone TestCephFSKernelMountTenants TestCephFSKernelMountTwoRanks TestHostNetworkCephFSKernelMount"},
	{image: FilesystemImage, tests: "TestKRBDFilesystem* TestHostNetworkKRBDFilesystem* TestKernelClientDiagnostics TestHostNetworkKernelClientDiagnostics"},
	{image: PythonImage, tests: "TestCephFSKernelMountByteQuota TestCephFSKernelMountEviction TestCephFSKernelMountFileQuota TestCephFSKernelMountMDSTakeover TestCephFSKernelMountQuiesce TestCephFSMixedClientMDSTakeover"},
	{image: RefusedUpgradeImage, tests: "TestRollingUpgradeRefusesThreeReleases"},
	{image: officialCephImage, tests: "TestMGRImage* TestDashboardOwnedHTTPS TestDashboardRGWGateway TestDashboardStoredCertificate TestPreflightRGWMetadataImage"},
	{image: officialCephImage, tests: "TestCephFSFuseMount TestCephFSFcntl* TestCephFSMixedClientMDSTakeover TestDesktopRBDOverNBD"},
}

// replaceable returns image, or the one that its environment variable names.
func replaceable(t *testing.T, image string) string {
	t.Helper()
	for _, entry := range externalImages {
		if entry.image != image || entry.variable == "" {
			continue
		}
		if replacement := os.Getenv(entry.variable); replacement != "" {
			image = replacement
		}
		t.Logf("external image: %s", image)
		return image
	}
	t.Fatalf("no environment variable replaces %s", image)
	return ""
}

// VaultImage returns the Vault server image, or CEPH_TEST_VAULT_IMAGE.
func VaultImage(t *testing.T) string { t.Helper(); return replaceable(t, vaultImage) }

// CaptureImage returns the packet-capture helper, or CEPH_TEST_CAPTURE_IMAGE.
func CaptureImage(t *testing.T) string { t.Helper(); return replaceable(t, captureImage) }

// BlockIOImage returns the block I/O helper, or CEPH_TEST_BLOCKIO_HELPER_IMAGE.
func BlockIOImage(t *testing.T) string { t.Helper(); return replaceable(t, blockio.HelperImage) }

// ClockImage returns the clock helper, or CEPH_TEST_CLOCK_HELPER_IMAGE.
func ClockImage(t *testing.T) string { t.Helper(); return replaceable(t, fault.ClockHelperImage) }

// OfficialCephImage returns the unmodified official image of a Ceph release.
func OfficialCephImage(release string) string { return officialCephImage + release }
