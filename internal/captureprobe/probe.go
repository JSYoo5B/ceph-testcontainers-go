// Package captureprobe is the probe of the packet capture helper that
// capture.Start and ceph/preflight share: the helper's confinement, the probe
// script, the decoding of its report and the classification of what it
// observed.
package captureprobe

import (
	"encoding/json"
	"fmt"
	"math"
	"strings"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/supervised"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
)

var (
	// ErrImageUnsupported is capture.ErrImageUnsupported.
	ErrImageUnsupported error = nshelper.Category("the capture helper image does not meet the capture contract", ceph.ErrImageCapability)
	// ErrPermissionDenied is capture.ErrPermissionDenied.
	ErrPermissionDenied error = nshelper.Category("the capture helper was not permitted to capture packets", ceph.ErrEnvironmentUnavailable)
)

// HelperOptions run argv as the helper's process in networkMode, as the
// image's own user, with NET_RAW as its only capability and without
// no-new-privileges, which would discard tcpdump's file capability.
func HelperOptions(networkMode string, argv []string) []testcontainers.ContainerCustomizer {
	return append([]testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint(argv[0]),
		testcontainers.WithCmd(argv[1:]...),
	}, nshelper.Confine(container.NetworkMode(networkMode), "NET_RAW", "capture-helper")...)
}

// PermissionDenied matches the runtime's refusal to exec a tcpdump whose
// file capability the bounding set lacks, and tcpdump's own refusals.
func PermissionDenied(text string) bool {
	lower := strings.ToLower(text)
	return strings.Contains(lower, "operation not permitted") || strings.Contains(lower, "permission denied") ||
		strings.Contains(lower, "don't have permission")
}

// Script runs in a short-lived helper, as the image's user with NET_RAW
// only. It reports the contract's executables, the user, tcpdump's version,
// the filter compiled without a device, the namespace and the interface's
// MAC address, read with SIOCGIFHWADDR, which needs no capability, as one
// JSON object. With a third argument "open" it also opens a capture on the
// interface for up to two seconds, writing the packets nowhere, and reports
// whether tcpdump started listening. It changes nothing.
const Script = `import fcntl,json,os,shutil,socket,struct,subprocess,sys
iface,filt=sys.argv[1],sys.argv[2]
out={"uid":os.getuid(),"euid":os.geteuid(),"missing":[n for n in ("sh","sleep","tcpdump","python3") if shutil.which(n) is None]}
def run(*argv):
 try: p=subprocess.run(argv,stdout=subprocess.PIPE,stderr=subprocess.PIPE,timeout=20)
 except PermissionError as e: return [-1,"",str(e)]
 except (OSError,subprocess.SubprocessError) as e: return [-2,"",str(e)]
 return [p.returncode,p.stdout.decode(errors="replace")[-2000:],p.stderr.decode(errors="replace")[-2000:]]
def listen():
 try: p=subprocess.Popen(["tcpdump","-n","-p","-i",iface,"-c","1","-w","/dev/null"],stdout=subprocess.DEVNULL,stderr=subprocess.PIPE)
 except PermissionError as e: return [-1,"",str(e)]
 except OSError as e: return [-2,"",str(e)]
 try: code=p.wait(timeout=2)
 except subprocess.TimeoutExpired:
  p.kill(); p.wait(); code=0
 return [code,"",p.stderr.read().decode(errors="replace")[-2000:]]
if not out["missing"]:
 out["version"]=run("tcpdump","--version")
 out["filter"]=run("tcpdump","-y","EN10MB","-d","--",filt)
 if sys.argv[3:4]==["open"]: out["open"]=listen()
try: out["namespace"]=os.readlink("/proc/self/ns/net")
except OSError: pass
try:
 s=socket.socket(socket.AF_INET,socket.SOCK_DGRAM)
 info=fcntl.ioctl(s.fileno(),0x8927,struct.pack("256s",iface.encode()[:15]))
 out["mac"]=":".join("%02x"%b for b in info[18:24])
except OSError as e: out["mac_error"]=str(e)
print(json.dumps(out))
`

// Argv is the probe's command for iface and filter; open also opens a
// capture on iface.
func Argv(iface, filter string, open bool) []string {
	argv := []string{"python3", "-c", Script, iface, filter}
	if open {
		argv = append(argv, "open")
	}
	return argv
}

// Result is a probe container's end.
type Result struct {
	ImageID        string
	ExitCode       int
	Stdout, Stderr []byte
}

// CommandResult is the [code, stdout, stderr] of one probe command; code -1
// is an exec refused with EPERM, -2 another launch failure.
type CommandResult []any

func (c CommandResult) parts() (int, string, bool) {
	if len(c) != 3 {
		return 0, "", false
	}
	code, ok := c[0].(float64)
	stdout, ok1 := c[1].(string)
	stderr, ok2 := c[2].(string)
	return int(code), strings.TrimSpace(stdout + "\n" + stderr), ok && ok1 && ok2 && math.Trunc(code) == code && code >= -255 && code <= 255
}

// Report is the probe's report.
type Report struct {
	UID       *int          `json:"uid"`
	EUID      *int          `json:"euid"`
	Missing   []string      `json:"missing"`
	Version   CommandResult `json:"version"`
	Filter    CommandResult `json:"filter"`
	Open      CommandResult `json:"open"`
	Namespace string        `json:"namespace"`
	MAC       string        `json:"mac"`
	MACError  string        `json:"mac_error"`
}

// Parse reads a successfully completed probe's last output line. Only an
// explicit missing interpreter proves an image failure; abnormal execution
// and invalid reports are inconclusive.
func Parse(result Result) (Report, error) {
	text := strings.TrimSpace(string(result.Stderr))
	raw, exitErr := (supervised.Result{Stdout: result.Stdout, Stderr: result.Stderr, ExitCode: result.ExitCode}).HelperLine("the capture probe", servicehook.NativeFailure)
	if exitErr != nil {
		switch {
		case result.ExitCode < 0 || result.ExitCode >= 128:
			return Report{}, fmt.Errorf("the capture probe: %w", servicehook.NativeFailure("python3", result.ExitCode, nil, nil))
		case PermissionDenied(text):
			return Report{}, fmt.Errorf("%w: %v", ErrPermissionDenied, exitErr)
		case result.ExitCode == 126 || result.ExitCode == 127:
			return Report{}, fmt.Errorf("%w: the capture probe cannot run python3", ErrImageUnsupported)
		default:
			return Report{}, fmt.Errorf("the capture probe: %w", servicehook.NativeFailure("python3", result.ExitCode, nil, nil))
		}
	}

	var report Report
	if err := json.Unmarshal(raw, &report); err != nil {
		if PermissionDenied(text) {
			return report, fmt.Errorf("%w: the capture probe exited with status %d: %s", ErrPermissionDenied, result.ExitCode, text)
		}
		return report, fmt.Errorf("%w: the capture probe returned no valid report", ceph.ErrNativeFailure)
	}
	return report, nil
}

// Check applies the contract to the report of a probe of iface on network,
// whose endpoint has endpointMAC.
func (r Report) Check(iface, network, endpointMAC string) error {
	if err := r.CheckImage(); err != nil {
		return err
	}
	switch {
	case r.MACError != "" || r.MAC == "":
		return nshelper.InvalidRequest("interface %s is not in the target's network namespace: %s", iface, r.MACError)
	case !strings.EqualFold(r.MAC, endpointMAC):
		return nshelper.InvalidRequest("interface %s has MAC address %s, not that of the target's endpoint on %s (%s)", iface, r.MAC, network, endpointMAC)
	}
	return nil
}

// CheckOpen judges the capture that an "open" probe opened: a tcpdump that
// started listening opened the interface with NET_RAW, a refused one is
// ErrPermissionDenied, and any other end is an error of neither kind.
func (r Report) CheckOpen() error {
	code, text, ok := r.Open.parts()
	switch {
	case !ok:
		return fmt.Errorf("%w: the capture probe did not open a capture", ceph.ErrNativeFailure)
	case code == 0 && strings.Contains(text, "listening on"):
		return nil
	case code == -1 || PermissionDenied(text):
		return fmt.Errorf("%w: open a capture: %s", ErrPermissionDenied, text)
	}
	return fmt.Errorf("open a capture: tcpdump exited with status %d without listening", code)
}

// ToolVersion is tcpdump --version's output on one line.
func (r Report) ToolVersion() string {
	_, text, _ := r.Version.parts()
	return strings.Join(strings.Fields(text), " ")
}

// CheckImage judges the helper image contract without interpreting interface
// ownership or opening a capture. Check uses this same rule before its
// interface ownership checks.
func (r Report) CheckImage() error {
	switch {
	case r.Missing == nil || r.UID == nil || r.EUID == nil:
		return fmt.Errorf("%w: the capture probe report is incomplete", ceph.ErrNativeFailure)
	case len(r.Missing) > 0:
		return fmt.Errorf("%w: missing %s", ErrImageUnsupported, strings.Join(r.Missing, ", "))
	case *r.UID == 0 || *r.EUID == 0:
		return fmt.Errorf("%w: the helper runs as root; the contract needs the image's own non-root user", ErrImageUnsupported)
	}
	code, text, ok := r.Version.parts()
	switch {
	case !ok:
		return fmt.Errorf("%w: the capture probe did not run tcpdump --version", ceph.ErrNativeFailure)
	case code < -1 || code >= 128:
		return fmt.Errorf("%w: tcpdump --version did not complete", ceph.ErrNativeFailure)
	case code == -1 || (code != 0 && PermissionDenied(text)):
		return fmt.Errorf("%w: tcpdump --version: %s", ErrPermissionDenied, text)
	case code != 0 || !strings.Contains(text, "tcpdump version"):
		return fmt.Errorf("%w: tcpdump --version exited with status %d: %s", ErrImageUnsupported, code, text)
	}
	code, text, ok = r.Filter.parts()
	switch {
	case !ok:
		return fmt.Errorf("%w: the capture probe did not compile the filter", ceph.ErrNativeFailure)
	case code < -1 || code >= 128:
		return fmt.Errorf("%w: filter compilation did not complete", ceph.ErrNativeFailure)
	case code == 0:
	case strings.Contains(text, "can't parse filter expression") || strings.Contains(text, "syntax error"):
		return nshelper.InvalidRequest("the capture filter does not compile: %s", text)
	case code == -1 || PermissionDenied(text):
		return fmt.Errorf("%w: compile the filter: %s", ErrPermissionDenied, text)
	default:
		return fmt.Errorf("%w: compile the filter: exit status %d: %s", ErrImageUnsupported, code, text)
	}
	return nil
}

// ImageArgv runs the shared contract probe without opening a capture. The
// loopback and fixed filter require no target fixture or NET_RAW operation.
func ImageArgv() []string { return Argv("lo", "tcp", false) }
