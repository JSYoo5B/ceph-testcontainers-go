package multisite

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/roleprobe"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

var errMetadataTransportUnavailable = fmt.Errorf("RGW metadata transport needs supervised curl: %w", ceph.ErrImageCapability)

// metadataComparison records only counts and fixed labels. An incomplete
// stream has no verdict, even if one of its first markers was behind.
type metadataComparison struct {
	stage               string
	attemptLeft         time.Duration
	received            int
	read, behind, ahead int
}

func (c metadataComparison) summary(m MetadataSyncStatus, err error) string {
	if c.stage == "complete" {
		return fmt.Sprintf("complete attempt_left=%s read=%d/%d behind=%d ahead=%d", c.attemptLeft, c.read, m.Shards, c.behind, c.ahead)
	}
	if err == nil {
		return fmt.Sprintf("%s incremental=%d/%d ready=%t", c.stage, m.IncrementalShards, m.Shards, m.CaughtUp)
	}
	reason := "incomplete"
	var failure *ceph.NativeFailure
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		reason = "deadline"
	case errors.Is(err, context.Canceled):
		reason = "canceled"
	case errors.As(err, &failure):
		reason = fmt.Sprintf("exit=%d", failure.ExitCode)
	}
	switch c.stage {
	case "transport", "timeout", "truncated":
		return fmt.Sprintf("%s %s attempt_left=%s bytes=%d", c.stage, reason, c.attemptLeft, c.received)
	case "inventory", "markers", "trailing":
		return fmt.Sprintf("%s %s attempt_left=%s read=%d/%d", c.stage, reason, c.attemptLeft, c.read, m.Shards)
	default:
		return c.stage + " " + reason
	}
}

// maxMetadataAttempts bounds the attempts that an ended wait describes.
const maxMetadataAttempts = 5

// metadataAttempts counts the attempts of one metadata wait and keeps the
// summaries of the latest ones and of the last complete one.
type metadataAttempts struct {
	number, lastComplete int
	complete             string
	latest               []string
}

func (a *metadataAttempts) add(summary string, complete bool) {
	a.number++
	summary = fmt.Sprintf("%d(%s)", a.number, summary)
	if complete {
		a.lastComplete, a.complete = a.number, summary
	}
	if len(a.latest) == maxMetadataAttempts {
		a.latest = a.latest[1:]
	}
	a.latest = append(a.latest, summary)
}

func (a *metadataAttempts) detail() string {
	if a.number == 0 {
		return ""
	}
	shown := a.latest
	if a.lastComplete != 0 && a.lastComplete <= a.number-len(a.latest) {
		shown = append([]string{a.complete}, shown...)
	}
	return fmt.Sprintf("; last_complete=%d; attempts=%d: %s", a.lastComplete, a.number, strings.Join(shown, " "))
}

func syncTimeLeft(ctx context.Context) time.Duration {
	deadline, ok := ctx.Deadline()
	if !ok {
		return 0
	}
	return max(0, time.Until(deadline).Round(time.Millisecond))
}

// readMetadataLog compares with the master through the observing zone's
// network. The RGW shard-info endpoint preserves read failures, whereas
// radosgw-admin mdlog status can emit an empty marker after a failed read.
func (f *Fixture) readMetadataLog(ctx context.Context, zone, master *rgwZoneState, period string, local map[int]*string, comparison *metadataComparison) (bool, error) {
	comparison.stage = "request"
	endpoint, err := url.Parse(master.PeerEndpoint)
	if err != nil || endpoint.Scheme != "http" || endpoint.Host == "" {
		return false, errors.New("RGW metadata master peer endpoint is unavailable")
	}
	endpoint.Path = "/admin/log"
	query := url.Values{"type": {"metadata"}, "format": {"json"}}
	endpoint.RawQuery = query.Encode()
	addRequest := f.metadataLogRequests(master.Zonegroup, time.Now())
	args := addRequest([]string{"curl", "--disable", "--fail-early"}, endpoint)
	query.Set("period", period)
	query.Set("info", "true")
	for i := range len(local) {
		if local[i] == nil {
			return false, errors.New("RGW metadata sync shard is missing its marker")
		}
		query.Set("id", strconv.Itoa(i))
		endpoint.RawQuery = query.Encode()
		args = addRequest(append(args, "--next"), endpoint)
	}
	// A caller-supplied setup image can still use combined status if it lacks
	// this CLI capability. Never substitute combined status for a failed read.
	comparison.stage = "transport"
	comparison.attemptLeft = syncTimeLeft(ctx)
	result, err := zone.cluster.RunNativeCommand(ctx, zone.client, ceph.NativeCommand{
		Argv:    roleprobe.CurlArgv(args...),
		Timeout: 25 * time.Second, MaxStdout: 1 << 20, MaxStderr: 4096, Label: "RGW metadata master comparison",
	})
	comparison.received = len(result.Stdout)
	switch {
	case result.TimedOut:
		comparison.stage = "timeout"
	case result.StdoutTruncated || result.StderrTruncated:
		comparison.stage = "truncated"
	}
	if errors.Is(err, ceph.ErrImageCapability) {
		return false, errMetadataTransportUnavailable
	}
	if err != nil {
		return false, err
	}
	if !result.Complete() {
		return false, errors.New("RGW metadata master comparison did not complete")
	}
	if roleprobe.MissingCurl(result.ExitCode) {
		return false, errMetadataTransportUnavailable
	}
	if result.ExitCode != 0 {
		return false, fmt.Errorf("RGW metadata master comparison: %w", servicehook.NativeFailure("curl", result.ExitCode, nil, nil))
	}
	return comparison.compare(result.Stdout, local)
}

// metadataLogRequests signs GET-only RGW admin requests. Older curl builds
// omit the port and payload hash header from their SigV4 signed headers.
func (f *Fixture) metadataLogRequests(region string, now time.Time) func([]string, *url.URL) []string {
	const algorithm = "AWS4-HMAC-SHA256"
	const signed = "host;x-amz-content-sha256;x-amz-date"
	stamp := now.UTC().Format("20060102T150405Z")
	day := stamp[:8]
	scope := day + "/" + region + "/s3/aws4_request"
	hash := fmt.Sprintf("%x", sha256.Sum256(nil))
	key := metadataLogHMAC([]byte("AWS4"+f.realm.systemSecret()), day)
	key = metadataLogHMAC(key, region)
	key = metadataLogHMAC(key, "s3")
	key = metadataLogHMAC(key, "aws4_request")
	return func(args []string, endpoint *url.URL) []string {
		canonical := "GET\n" + endpoint.EscapedPath() + "\n" + endpoint.RawQuery +
			"\nhost:" + endpoint.Host + "\nx-amz-content-sha256:" + hash + "\nx-amz-date:" + stamp +
			"\n\n" + signed + "\n" + hash
		toSign := fmt.Sprintf("%s\n%s\n%s\n%x", algorithm, stamp, scope, sha256.Sum256([]byte(canonical)))
		auth := fmt.Sprintf("%s Credential=%s/%s, SignedHeaders=%s, Signature=%x", algorithm,
			f.realm.systemAccess(), scope, signed, metadataLogHMAC(key, toSign))
		return append(args, "--silent", "--fail", "--noproxy", "*", "--max-filesize", "4096",
			"--header", "x-amz-date: "+stamp, "--header", "x-amz-content-sha256: "+hash,
			"--header", "Authorization: "+auth, endpoint.String())
	}
}

func metadataLogHMAC(key []byte, text string) []byte {
	hash := hmac.New(sha256.New, key)
	_, _ = io.WriteString(hash, text)
	return hash.Sum(nil)
}

// Each curl transfer contributes one JSON document. Enforce the same
// unambiguous field names as the local metadata status, per document.
func nextMetadataDocument(decoder *json.Decoder, target any) bool {
	var raw json.RawMessage
	return decoder.Decode(&raw) == nil && strictjson.Decode(raw, target, strictjson.Options{}) == nil
}

func (c *metadataComparison) compare(data []byte, local map[int]*string) (bool, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	var index struct {
		Shards int `json:"num_objects"`
	}
	c.stage = "inventory"
	if !nextMetadataDocument(decoder, &index) || index.Shards <= 0 || index.Shards != len(local) {
		return false, errors.New("RGW metadata master returned an invalid shard inventory")
	}
	c.stage = "markers"
	behind, ahead := 0, 0
	for i := range len(local) {
		marker := local[i]
		var shard struct {
			Marker *string `json:"marker"`
		}
		if !nextMetadataDocument(decoder, &shard) || shard.Marker == nil || marker == nil {
			return false, errors.New("RGW metadata master comparison has a missing or invalid shard marker")
		}
		// RGW compares the opaque metadata log markers lexicographically.
		c.read++
		switch {
		case *marker < *shard.Marker:
			behind++
		case *marker > *shard.Marker:
			ahead++
		}
	}
	c.stage = "trailing"
	if !errors.Is(decoder.Decode(new(any)), io.EOF) {
		return false, errors.New("RGW metadata master returned unexpected shard data")
	}
	c.stage, c.behind, c.ahead = "complete", behind, ahead
	return behind == 0, nil
}
