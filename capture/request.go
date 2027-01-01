package capture

import (
	"errors"
	"regexp"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/nshelper"
)

const (
	// MaxSnapLen bounds Request.SnapLen: libpcap's largest default snaplen.
	MaxSnapLen = 262144
	// MaxFileBytes bounds the capture file that a request allows:
	// 24 + MaxPackets × (16 + SnapLen) bytes, as the helper contract derives
	// it.
	MaxFileBytes = 1 << 30
	// MaxFilterBytes bounds Request.Filter.
	MaxFilterBytes = 4096
	// DefaultReadyTimeout is the readiness wait of a zero Request.ReadyTimeout.
	DefaultReadyTimeout = 30 * time.Second
	// DefaultStopGrace is the graceful-stop wait of a zero Request.StopGrace.
	DefaultStopGrace = 10 * time.Second
	// MaxTimeout bounds Request.ReadyTimeout and Request.StopGrace.
	MaxTimeout = 5 * time.Minute
)

// Request selects one capture. Every field except the two timeouts is
// required: the package chooses no image, interface, filter or bound.
type Request struct {
	// HelperImage is an image that meets contract 1 of the packet-capture
	// extension.
	HelperImage string
	// Network is the user-defined bridge network through which the target's
	// endpoint is selected; bridge, host and none are refused.
	Network string
	// Interface is the target's interface on Network, inside the target's
	// network namespace, such as "eth0". Start checks that its MAC address
	// is that of the endpoint; any and lo are refused.
	Interface string
	// Filter is a pcap-filter expression that selects the traffic. It is
	// compiled before the capture starts.
	Filter string
	// SnapLen bounds the bytes kept of each packet: 1 to MaxSnapLen.
	SnapLen int
	// MaxPackets ends the capture after that many packets. With SnapLen it
	// bounds the file to 24 + MaxPackets × (16 + SnapLen) bytes, at most
	// MaxFileBytes.
	MaxPackets int
	// Output is the path of the file that Stop writes the capture to. It must
	// not exist. Start creates it exclusively once the helper is ready, in an
	// existing directory. Parallel or repeated tests need distinct paths.
	Output string
	// ReadyTimeout bounds the wait for readiness; zero is
	// DefaultReadyTimeout.
	ReadyTimeout time.Duration
	// StopGrace bounds the wait for tcpdump to end after SIGTERM; zero is
	// DefaultStopGrace. After it, Stop requests SIGKILL if it has not
	// confirmed the helper exited.
	StopGrace time.Duration
}

// maxBytes is the contract's file bound for the request.
func (r Request) maxBytes() int64 {
	return 24 + int64(r.MaxPackets)*(16+int64(r.SnapLen))
}

var interfaceName = regexp.MustCompile(`\A[A-Za-z0-9][A-Za-z0-9_.@-]{0,14}\z`)

func (r Request) validate() error {
	if strings.TrimSpace(r.HelperImage) == "" {
		return &ceph.OperationError{Kind: ceph.ErrImageCapability,
			Err: errors.New("capture needs Request.HelperImage: the capture helper is never selected implicitly")}
	}
	switch r.Network {
	case "":
		return nshelper.InvalidRequest("capture needs Request.Network")
	case "host", "none", "bridge":
		return nshelper.InvalidRequest("capture needs a user-defined bridge network, not %q", r.Network)
	}
	switch {
	case !interfaceName.MatchString(r.Interface):
		return nshelper.InvalidRequest("capture needs Request.Interface, an interface name of at most 15 characters")
	case r.Interface == "any" || r.Interface == "lo":
		return nshelper.InvalidRequest("capture needs the target's interface on %s, not %q", r.Network, r.Interface)
	case strings.TrimSpace(r.Filter) == "":
		return nshelper.InvalidRequest("capture needs an explicit Request.Filter")
	case len(r.Filter) > MaxFilterBytes:
		return nshelper.InvalidRequest("the capture filter is longer than %d bytes", MaxFilterBytes)
	case strings.ContainsRune(r.Filter, 0):
		return nshelper.InvalidRequest("the capture filter contains a NUL byte")
	case r.SnapLen < 1 || r.SnapLen > MaxSnapLen:
		return nshelper.InvalidRequest("capture SnapLen must be 1 to %d", MaxSnapLen)
	// Compared before multiplying, so that a large MaxPackets cannot wrap
	// the file bound.
	case r.MaxPackets < 1 || int64(r.MaxPackets) > (MaxFileBytes-24)/(16+int64(r.SnapLen)):
		return nshelper.InvalidRequest("capture MaxPackets must be positive, with a file bound of at most %d bytes", MaxFileBytes)
	case r.Output == "":
		return nshelper.InvalidRequest("capture needs Request.Output")
	case r.ReadyTimeout < 0 || r.ReadyTimeout > MaxTimeout:
		return nshelper.InvalidRequest("capture ReadyTimeout must be 0 to %s", MaxTimeout)
	case r.StopGrace < 0 || r.StopGrace > MaxTimeout:
		return nshelper.InvalidRequest("capture StopGrace must be 0 to %s", MaxTimeout)
	}
	return nil
}
