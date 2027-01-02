package multisite

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clustertest"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/testhelper"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwtest"
	"github.com/moby/moby/api/pkg/stdcopy"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// rgwTestObjectVersion is the native "ver" member of a fake bucket instance
// at write count ver.
func rgwTestObjectVersion(ver int) map[string]any {
	return map[string]any{"tag": "instance-tag", "ver": json.Number(fmt.Sprint(ver + 1))}
}

type rgwSyncCLI struct {
	addedZoneID string
	testcontainers.Container
	group, current, staging map[string]any
	bucketID                string
	bucketTenant            string
	bucketPolicy            map[string]any
	// bucketVersion counts the writes of the bucket instance, served as its
	// native object version under bucketVersionTag.
	bucketVersion int
	// rawBucketVersion, when set, replaces the served "ver" member verbatim.
	rawBucketVersion                                 any
	calls                                            [][]string
	stagingExit                                      int
	badSymmetry                                      bool
	metadataOutput, humanOutput                      string
	additionalBuckets                                map[string]string
	completedFailure, failBeforeMutation             bool
	readFailuresAfterMutation, remainingReadFailures int
	stderrOutput                                     string
	bucketStatusOutput                               string
	periodByZone                                     map[string]map[string]any
	cancelOnBucketStatus                             context.CancelFunc
	// onExec, when set, sees each command and the context it was issued with.
	onExec func(context.Context, []string)
	// loseRemovalReply fails the next zonegroup remove after it is stored.
	loseRemovalReply bool
	// loseCommitReply fails the next period update --commit after it is stored.
	loseCommitReply bool
	// loseCommitConfirmation fails the first period read after a period commit.
	loseCommitConfirmation, confirmationLost bool
	// zone is the document of zone get.
	zone map[string]any
	// refuseCommit fails the next period commit before it is stored.
	refuseCommit bool
	// release is the client's own release, 20.2.6 when empty.
	release      string
	releaseReads int
}

func (*rgwSyncCLI) GetContainerID() string { return "client" }

func (*rgwSyncCLI) Terminate(context.Context, ...testcontainers.TerminateOption) error { return nil }

// commitStaging makes the staging period the next epoch of the current one.
func (c *rgwSyncCLI) commitStaging() {
	previous := c.current
	epoch, _ := previous["epoch"].(json.Number).Int64()
	c.current = syncJSONClone(c.staging)
	c.current["id"], c.current["realm_epoch"] = previous["id"], previous["realm_epoch"]
	c.current["epoch"] = json.Number(fmt.Sprint(epoch + 1))
}

// expireAfterDestinationObservation returns an Exec hook that expires
// deadline once the observation that first read the destination's period has
// ended, which its attempt context ending marks, so that a wait's deadline
// passes between two observations and the wait returns a complete one.
func expireAfterDestinationObservation(deadline *clustertest.SignalDeadline) func(context.Context, []string) {
	var once sync.Once
	return func(ctx context.Context, args []string) {
		if syncTestFlag(args, "--zone-id") != "dest-id" || !syncTestCommand(args, "period", "get") {
			return
		}
		once.Do(func() {
			go func() {
				<-ctx.Done()
				deadline.Expire()
			}()
		})
	}
}

func syncTestFlag(args []string, name string) string {
	for i, arg := range args {
		if arg == name && i+1 < len(args) {
			return args[i+1]
		}
	}
	return ""
}

func syncTestCommand(args []string, words ...string) bool {
	for i := range args {
		if i+len(words) <= len(args) && slices.Equal(args[i:i+len(words)], words) {
			return true
		}
	}
	return false
}

func (c *rgwSyncCLI) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if clustertest.Supervised(args) {
		return clustertest.Supervise(ctx, args, opts, c.Exec)
	}
	if slices.Equal(args, []string{"radosgw-admin", "--version"}) {
		c.releaseReads++
		return 0, gwtest.VersionReply(cmp.Or(c.release, "20.2.6")), nil
	}
	if c.onExec != nil {
		c.onExec(ctx, args)
	}
	c.calls = append(c.calls, slices.Clone(args))
	// Topology commands select their scope by names, policy commands by IDs.
	named := syncTestFlag(args, "--rgw-zonegroup") == "group" && slices.Contains([]string{"source", "destination"}, syncTestFlag(args, "--rgw-zone"))
	if !named && (syncTestFlag(args, "--realm-id") != "realm" || syncTestFlag(args, "--zonegroup-id") != "group-id" || !slices.Contains([]string{"source-id", "dest-id"}, syncTestFlag(args, "--zone-id")) && (c.addedZoneID == "" || syncTestFlag(args, "--zone-id") != c.addedZoneID)) {
		return 0, nil, errors.New("secret native scope error")
	}
	var result any
	var raw string
	code := 0
	switch {
	case syncTestCommand(args, "bucket", "sync", "status"):
		raw = c.bucketStatusOutput
		if c.cancelOnBucketStatus != nil {
			c.cancelOnBucketStatus()
		}
	case syncTestCommand(args, "metadata", "sync", "status"):
		raw = c.metadataOutput
	case syncTestCommand(args, "sync", "status"):
		raw = c.humanOutput
	case syncTestCommand(args, "period", "get"):
		if syncTestFlag(args, "--period") != "" {
			if syncTestFlag(args, "--period") != "realm:staging" || syncTestFlag(args, "--epoch") != "1" {
				return 0, nil, errors.New("staging wrong ID")
			}
			code = c.stagingExit
			if c.staging == nil && code == 0 {
				code = 2
			}
			if code == 0 {
				result = c.staging
			}
		} else {
			if c.confirmationLost {
				c.confirmationLost = false
				return 0, nil, errors.New("confirming read lost")
			}
			result = c.current
			if local := c.periodByZone[syncTestFlag(args, "--zone-id")]; local != nil {
				result = local
			}
		}
	case syncTestCommand(args, "period", "update"):
		c.staging = syncJSONClone(c.current)
		c.staging["id"] = "realm:staging"
		epoch, _ := c.current["realm_epoch"].(json.Number).Int64()
		c.staging["realm_epoch"] = json.Number(fmt.Sprint(epoch + 1))
		c.staging["predecessor_uuid"] = c.current["id"]
		c.staging["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(c.group)}
		result = c.staging
		if slices.Contains(args, "--commit") {
			c.commitStaging()
			result = c.current
			if c.loseCommitReply {
				c.loseCommitReply = false
				return 0, nil, errors.New("commit reply lost")
			}
		}
	case syncTestCommand(args, "period", "commit"):
		if c.refuseCommit {
			c.refuseCommit = false
			return 1, bytes.NewReader(nil), nil
		}
		c.commitStaging()
		c.loseCommitConfirmation, c.confirmationLost = false, c.loseCommitConfirmation
		result = c.current
	case syncTestCommand(args, "realm", "pull"):
		result = map[string]any{"id": "realm"}
	case syncTestCommand(args, "zonegroup", "remove"):
		zones := slices.DeleteFunc(c.group["zones"].([]any), func(zone any) bool { return zone.(map[string]any)["id"] == args[len(args)-1] })
		for _, zone := range zones {
			zone.(map[string]any)["log_data"] = len(zones) > 1 // Native removal recomputes it.
		}
		c.group["zones"] = zones
		if c.loseRemovalReply {
			c.loseRemovalReply = false
			return 0, nil, errors.New("removal reply lost")
		}
		result = c.group
	case syncTestCommand(args, "zonegroup", "get"):
		if c.remainingReadFailures > 0 {
			c.remainingReadFailures--
			return 0, nil, errors.New("readback lost secret response")
		}
		result = c.group
	case syncTestCommand(args, "zone", "get"):
		result = c.zone
	case syncTestCommand(args, "bucket", "stats"):
		key := syncTestFlag(args, "--bucket")
		name, tenant := key, ""
		if components := strings.SplitN(key, "/", 2); len(components) == 2 {
			tenant, name = components[0], components[1]
		}
		id := c.bucketID
		if name != "bucket" || tenant != c.bucketTenant {
			id = c.additionalBuckets[key]
		}
		if syncTestFlag(args, "--tenant") != "" {
			return 1, bytes.NewReader(nil), nil // Native global --tenant requires a UID.
		}
		result = map[string]any{"id": id, "bucket": name, "tenant": tenant, "zonegroup": "group-id"}
	case syncTestCommand(args, "metadata", "get"):
		key := args[len(args)-1]
		components := strings.Split(strings.TrimPrefix(key, "bucket.instance:"), ":")
		name, tenant := components[0], ""
		if names := strings.SplitN(name, "/", 2); len(names) == 2 {
			tenant, name = names[0], names[1]
		}
		var version any = rgwTestObjectVersion(c.bucketVersion)
		if c.rawBucketVersion != nil {
			version = c.rawBucketVersion
		}
		result = map[string]any{"key": key, "ver": version, "data": map[string]any{"bucket_info": map[string]any{"bucket": map[string]any{"name": name, "tenant": tenant, "bucket_id": components[1]}, "zonegroup": "group-id", "sync_policy": c.bucketPolicy, "owner": "legacy-owner", "placement_rule": "tiered"}}}
	case syncTestCommand(args, "sync", "group"):
		if c.failBeforeMutation {
			return 1, bytes.NewReader(nil), nil // Terminal native refusal before changing policy.
		}
		policy, _ := syncPolicyFromDocument(c.group)
		if syncTestFlag(args, "--bucket") != "" {
			scope := SyncPolicyScope{Bucket: "bucket", Tenant: c.bucketTenant}
			if syncTestFlag(args, "--bucket") != syncScopedBucketName(scope) || syncTestFlag(args, "--bucket-id") != c.bucketID || syncTestFlag(args, "--tenant") != "" {
				return 0, nil, errors.New("bucket wrong ID")
			}
			policy = c.bucketPolicy
		}
		id := syncTestFlag(args, "--group-id")
		group := syncNativeGroup(policy, id)
		switch {
		case syncTestCommand(args, "sync", "group", "create"):
			group = map[string]any{"id": id, "status": syncTestFlag(args, "--status"), "data_flow": map[string]any{}, "pipes": []any{}}
		case syncTestCommand(args, "sync", "group", "modify"):
			group["status"] = syncTestFlag(args, "--status")
		case syncTestCommand(args, "sync", "group", "remove"):
			group = nil
		case syncTestCommand(args, "sync", "group", "flow"):
			key := syncTestFlag(args, "--flow-type")
			flow := map[string]any{"source_zone": syncTestFlag(args, "--source-zone-id"), "dest_zone": syncTestFlag(args, "--dest-zone-id")}
			if key == "symmetrical" {
				flow = map[string]any{"id": syncTestFlag(args, "--flow-id"), "zones": syncStrings(strings.Split(syncTestFlag(args, "--zone-ids"), ","))}
			}
			if syncTestCommand(args, "flow", "remove") {
				group = syncGroupWithoutFlow(group, key, flow)
			} else {
				data := group["data_flow"].(map[string]any)
				flows, _ := data[key].([]any)
				if c.badSymmetry && key == "symmetrical" {
					flow["zones"] = []any{"source-id"}
				}
				data[key] = append(flows, flow)
			}
		case syncTestCommand(args, "sync", "group", "pipe"):
			pipeID := syncTestFlag(args, "--pipe-id")
			if syncTestCommand(args, "pipe", "create") {
				filter := map[string]any{"tags": []any{}}
				if prefix := syncTestFlag(args, "--prefix"); prefix != "" {
					filter["prefix"] = prefix
				}
				if tags := syncTestFlag(args, "--tags-add"); tags != "" {
					var nativeTags []any
					for _, pair := range strings.Split(tags, ",") {
						parts := strings.SplitN(pair, "=", 2)
						nativeTags = append(nativeTags, map[string]any{"key": parts[0], "value": parts[1]})
					}
					filter["tags"] = nativeTags
				}
				pipe := map[string]any{"id": pipeID, "source": map[string]any{"bucket": "*", "zones": syncStrings(strings.Split(syncTestFlag(args, "--source-zone-ids"), ","))}, "dest": map[string]any{"bucket": "*", "zones": syncStrings(strings.Split(syncTestFlag(args, "--dest-zone-ids"), ","))}, "params": map[string]any{"source": map[string]any{"filter": filter}, "dest": map[string]any{}, "priority": json.Number("0"), "mode": "system"}}
				for _, side := range []struct{ flag, key string }{{"--source", "source"}, {"--dest", "dest"}} {
					if name := syncTestFlag(args, side.flag+"-bucket"); name != "" && name != "*" {
						if tenant := syncTestFlag(args, side.flag+"-tenant"); tenant != "" {
							name = tenant + "/" + name
						}
						pipe[side.key].(map[string]any)["bucket"] = name + ":" + syncTestFlag(args, side.flag+"-bucket-id")
					}
				}
				if priority := syncTestFlag(args, "--priority"); priority != "" {
					pipe["params"].(map[string]any)["priority"] = json.Number(priority)
				}
				group["pipes"] = append(group["pipes"].([]any), pipe)
			} else if syncTestCommand(args, "pipe", "modify") {
				filter := syncNativePipe(group, pipeID)["params"].(map[string]any)["source"].(map[string]any)["filter"].(map[string]any)
				if slices.Contains(args, "--prefix-rm=true") {
					delete(filter, "prefix")
				} else {
					filter["prefix"] = syncTestFlag(args, "--prefix")
				}
			} else {
				group = syncGroupWithoutPipe(group, pipeID)
			}
		}
		policy = syncPolicyReplace(policy, id, group)
		if syncTestFlag(args, "--bucket") != "" {
			c.bucketPolicy = policy
			c.bucketVersion++
		} else {
			c.group["sync_policy"] = policy
		}
		result = policy
		c.remainingReadFailures = c.readFailuresAfterMutation
		c.readFailuresAfterMutation = 0
		if c.completedFailure {
			c.completedFailure = false
			return 1, bytes.NewReader(nil), nil // Terminal native error after the policy write.
		}
	default:
		return 0, nil, errors.New("unrecognized secret command")
	}
	var stream bytes.Buffer
	if result != nil || raw != "" {
		data := []byte(raw)
		if result != nil {
			data, _ = json.Marshal(result)
		}
		header := [8]byte{byte(stdcopy.Stdout)}
		binary.BigEndian.PutUint32(header[4:], uint32(len(data)))
		stream.Write(header[:])
		stream.Write(data)
	}
	if c.stderrOutput != "" && (syncTestCommand(args, "sync", "status") || syncTestCommand(args, "bucket", "sync", "status")) {
		header := [8]byte{byte(stdcopy.Stderr)}
		binary.BigEndian.PutUint32(header[4:], uint32(len(c.stderrOutput)))
		stream.Write(header[:])
		stream.WriteString(c.stderrOutput)
	}
	return code, bytes.NewReader(stream.Bytes()), nil
}

func newRGWSyncTestFixture() (*Fixture, *rgwSyncCLI, *rgwLifecycleContainer, *rgwLifecycleContainer) {
	group := map[string]any{"id": "group-id", "name": "group", "realm_id": "realm", "master_zone": "source-id", "is_master": true, "endpoints": []any{"http://source:7480"}, "zones": []any{map[string]any{"id": "source-id", "name": "source", "endpoints": []any{"http://source:7480"}}, map[string]any{"id": "dest-id", "name": "destination", "endpoints": []any{"http://destination:7480"}}}, "sync_policy": map[string]any{"groups": []any{}}}
	period := map[string]any{"id": "period-original", "epoch": json.Number("1"), "realm_epoch": json.Number("1"), "realm_id": "realm", "master_zone": "source-id", "master_zonegroup": "group-id", "period_map": map[string]any{"id": "period-original", "zonegroups": []any{syncJSONClone(group)}}, "period_config": map[string]any{}}
	cli := &rgwSyncCLI{group: group, current: period, bucketID: "bucket-original", bucketPolicy: map[string]any{"groups": []any{}}}
	source, dest := &rgwLifecycleContainer{running: true}, &rgwLifecycleContainer{running: true}
	f := &Fixture{RealmID: "realm", SourceZoneID: "source-id", DestinationZoneID: "dest-id", Source: &rgw.Gateway{Container: source}, Destination: &rgw.Gateway{Container: dest}, realm: rgwRealmAccess{config: realmSpec{Zonegroup: "group", SourceZone: "source", DestinationZone: "destination", Source: zoneCluster(), Destination: zoneCluster()}, sourceURL: "http://source:7480", destinationURL: "http://destination:7480", sourceClient: cli, destinationClient: cli}, topology: rgwZoneTopology{groupIDs: map[string]string{"group": "group-id"}}}
	return f, cli, source, dest
}

func TestRGWOwnedSyncPolicyLifecycle(t *testing.T) {
	f, cli, a, b := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "selective", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	dir := SyncFlowConfig{SourceZone: "source", DestinationZone: "destination"}
	if err := g.CreateFlow(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	if err := g.CreateFlow(t.Context(), dir); err == nil {
		t.Fatal("adopted duplicate directional native pair")
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "permit", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}}); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if a.starts != 1 || b.starts != 1 || cli.current["id"] != "period-original" || cli.current["epoch"] != json.Number("2") {
		t.Fatal("publication did not reload owned running gateways")
	}
	if err := g.RemovePipe(t.Context(), "permit"); err != nil {
		t.Fatal(err)
	}
	if err := g.RemoveFlow(t.Context(), dir); err != nil {
		t.Fatal(err)
	}
	if err := g.SetStatus(t.Context(), SyncForbidden); err != nil {
		t.Fatal(err)
	}
	copy := *g
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	before := len(cli.calls)
	if err := (&copy).Remove(t.Context()); err != nil || len(cli.calls) != before {
		t.Fatal("removal across handle copies was not idempotent")
	}
	if err := (&copy).Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if syncNativeGroup(syncPeriodGroups(cli.current)[0]["sync_policy"].(map[string]any), g.ID()) != nil {
		t.Fatal("removed group survived committed period")
	}
}

func TestRGWBucketSyncPolicyUsesInstanceAndDynamicUpdates(t *testing.T) {
	f, cli, a, b := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket"}, SyncGroupConfig{ID: "selected", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "prefix", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "published/"}); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"reports/", ""} {
		if err := g.SetPipePrefix(t.Context(), "prefix", prefix); err != nil {
			t.Fatal(err)
		}
	}
	if err := g.Apply(t.Context()); err != nil || a.starts != 0 || b.starts != 0 {
		t.Fatal("bucket activation committed or restarted gateways")
	}
	cli.bucketID = "bucket-recreated"
	before := syncJSONClone(cli.bucketPolicy)
	if err := g.Remove(t.Context()); err == nil || !reflect.DeepEqual(cli.bucketPolicy, before) {
		t.Fatal("recreated bucket name was changed")
	}
}

func TestRGWSyncPolicyRefusesForeignPendingStagingAndGroupChanges(t *testing.T) {
	for _, kind := range []string{"staging", "stored", "committed", "owned-group", "foreign-owner"} {
		t.Run(kind, func(t *testing.T) {
			f, cli, a, b := newRGWSyncTestFixture()
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
			if err != nil {
				t.Fatal(err)
			}
			switch kind {
			case "staging":
				cli.staging = syncJSONClone(cli.current)
				cli.staging["id"] = "realm:staging"
				cli.staging["period_config"].(map[string]any)["foreign"] = "pending"
			case "stored":
				cli.group["api_name"] = "externally-changed"
			case "committed":
				cli.current["period_config"].(map[string]any)["foreign"] = "committed"
			case "owned-group":
				syncNativeGroup(cli.group["sync_policy"].(map[string]any), g.ID())["status"] = "enabled"
			case "foreign-owner":
				// Match the native IDs so only fixture ownership differs.
				foreign, foreignCLI, source, destination := newRGWSyncTestFixture()
				if err := foreign.validateSyncGroup(g, true); err == nil || !strings.Contains(err.Error(), "created by this fixture") {
					t.Fatalf("foreign group: %v", err)
				}
				// Apply follows the handle owner. Check its native identity guard too.
				g.owner = foreign
				foreign.RealmID = "different"
				cli, a, b = foreignCLI, source, destination
			}
			beforeStage, beforeGroup := syncJSONClone(cli.staging), syncJSONClone(cli.group)
			err = g.Apply(t.Context())
			if err == nil || (kind == "foreign-owner" && !strings.Contains(err.Error(), "realm/zonegroup identity changed")) {
				t.Fatalf("foreign policy publication: %v", err)
			}
			if !reflect.DeepEqual(beforeStage, cli.staging) || !reflect.DeepEqual(beforeGroup, cli.group) || a.stops != 0 || b.stops != 0 {
				t.Fatal("refused publication changed policy or gateways")
			}
			for _, args := range cli.calls {
				if syncTestCommand(args, "period", "update") || syncTestCommand(args, "period", "commit") {
					t.Fatal("period mutation preceded preflight refusal")
				}
			}
		})
	}
}

func TestRGWSymmetricalReadbackMustMatchExactNativeZones(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "symmetric", Status: SyncEnabled})
	if err != nil {
		t.Fatal(err)
	}
	cli.badSymmetry = true
	if err := g.CreateFlow(t.Context(), SyncFlowConfig{ID: "pair", Zones: []string{"source", "destination"}}); err == nil {
		t.Fatal("named flow with incorrect zones was confirmed")
	}
}

func TestRGWSyncPolicyCancelledAndUnownedHandlesDoNotMutate(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := f.CreateSyncGroup(ctx, SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed}); !errors.Is(err, context.Canceled) || len(cli.calls) != 0 {
		t.Fatal("cancelled create used native CLI")
	}
	if err := (&SyncGroup{}).Remove(t.Context()); err == nil || len(cli.calls) != 0 {
		t.Fatal("foreign group used native CLI")
	}
	for _, args := range []SyncGroupConfig{{ID: "--option", Status: SyncAllowed}, {ID: "valid", Status: "unknown"}} {
		if _, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, args); err == nil {
			t.Fatal("invalid policy config accepted")
		}
	}
}

func TestRGWSyncMutationTerminalFailureConfirmsExactNativeIntent(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "lost-reply", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.completedFailure = true
	if err := g.SetStatus(t.Context(), SyncEnabled); err != nil || g.state.pending != nil || g.state.group["status"] != "enabled" {
		t.Fatalf("terminal failure after applied mutation was not reconciled: %v", err)
	}
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRGWSyncStatusAndPrefixAssignmentsAreIdempotentNoOps(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "idempotent", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	before := len(cli.calls)
	if err := g.SetStatus(t.Context(), SyncAllowed); err != nil || g.state.pending != nil {
		t.Fatal("unchanged group status left unresolved intent")
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "group", "modify") {
			t.Fatal("no-op status issued native mutation")
		}
	}
	if err := g.CreatePipe(t.Context(), SyncPipeConfig{ID: "same-prefix", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "selected/"}); err != nil {
		t.Fatal(err)
	}
	if err := g.SetPipePrefix(t.Context(), "same-prefix", "selected/"); err != nil || g.state.pending != nil {
		t.Fatal("unchanged prefix left unresolved intent")
	}
	if err := g.SetPipePrefix(t.Context(), "same-prefix", ""); err != nil {
		t.Fatal(err)
	}
	if err := g.SetPipePrefix(t.Context(), "same-prefix", ""); err != nil || g.state.pending != nil {
		t.Fatal("empty-on-empty prefix left unresolved intent")
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestRGWSyncMutationRetainsPendingIntentAcrossReadbackOutage(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "outage", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.completedFailure, cli.readFailuresAfterMutation = true, 1
	config := SyncPipeConfig{ID: "pending", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, Prefix: "selected/"}
	if err := g.CreatePipe(t.Context(), config); err == nil || g.state.pending == nil {
		t.Fatal("ambiguous mutation lost its pending intent")
	}
	before := len(cli.calls)
	if err := g.CreatePipe(t.Context(), config); err != nil || g.state.pending != nil || syncNativePipe(g.state.group, "pending") == nil {
		t.Fatalf("same request did not recover applied intent: %v", err)
	}
	for _, args := range cli.calls[before:] {
		if syncTestCommand(args, "pipe", "create") {
			t.Fatal("reconciled retry issued a duplicate native mutation")
		}
	}
	if err := g.RemovePipe(t.Context(), "pending"); err != nil {
		t.Fatal(err)
	}
}

func TestRGWSyncMutationReadbackOutageCanBeReconciledByRemoval(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "readback-outage", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.readFailuresAfterMutation = 2
	if err := g.SetStatus(t.Context(), SyncEnabled); err == nil || g.state.pending == nil {
		t.Fatal("readback outage did not retain applied intent")
	}
	if err := g.Remove(t.Context()); err != nil || g.state.pending != nil || !g.state.removed {
		t.Fatalf("removal could not reconcile exact applied intent first: %v", err)
	}
}

func TestRGWSyncPendingMutationRefusesForeignDeltas(t *testing.T) {
	f, cli, a, b := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "guarded", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	cli.completedFailure, cli.readFailuresAfterMutation = true, 1
	if err := g.SetStatus(t.Context(), SyncEnabled); err == nil || g.state.pending == nil {
		t.Fatal("failed readback did not retain pending intent")
	}
	syncNativeGroup(cli.group["sync_policy"].(map[string]any), g.ID())["foreign"] = "edited"
	before := syncJSONClone(cli.group)
	if err := g.Apply(t.Context()); err == nil || a.stops != 0 || b.stops != 0 {
		t.Fatal("foreign pending mutation was published")
	}
	if err := g.Remove(t.Context()); err == nil || !reflect.DeepEqual(before, cli.group) {
		t.Fatal("foreign pending mutation was removed")
	}
	if err := g.SetStatus(t.Context(), SyncEnabled); err == nil {
		t.Fatal("foreign delta adopted by retry")
	}
}

// zoneCluster is a synthetic cluster for a zone whose gateway a test
// restarts: a restart holds the cluster's topology mutex and keeps its record
// with the cluster.
func zoneCluster() *ceph.Container { return testhelper.TestCluster(nil, testhelper.TestConfig{}) }

// TestRGWSyncBucketAndTenantRulesKeepTheirVerdicts runs the shared bucket and
// tenant tables through CreateSyncGroup's bucket scope and a pipe's bucket
// selector: an input that the entry point refuses is ceph.ErrInvalidRequest
// before any change (for the scope, before any command), and one it admits
// gets past the name admission.
func TestRGWSyncBucketAndTenantRulesKeepTheirVerdicts(t *testing.T) {
	check := func(kind string, c gwtest.NameCase, scope SyncPolicyScope, selector SyncBucketSelector) {
		f, cli, _, _ := newRGWSyncTestFixture()
		before := len(cli.calls)
		_, err := f.CreateSyncGroup(t.Context(), scope, SyncGroupConfig{ID: "scoped", Status: SyncAllowed})
		if refused := errors.Is(err, ceph.ErrInvalidRequest) && len(cli.calls) == before; refused == c.SyncScope {
			t.Errorf("sync scope %s %q: refused before commands %v, want admitted %v (%v)", kind, c.Name, refused, c.SyncScope, err)
		}
		f, cli, _, _ = newRGWSyncTestFixture()
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "group", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		before = len(cli.calls)
		err = g.CreatePipe(t.Context(), SyncPipeConfig{ID: "pipe", SourceZones: []string{"source"}, DestinationZones: []string{"destination"}, SourceBucket: &selector})
		// The selector is checked after the group's policy is read and
		// before any change, as it was in v1.0.2.
		refused := errors.Is(err, ceph.ErrInvalidRequest) && strings.Contains(err.Error(), "sync bucket selector requires") && !slices.ContainsFunc(cli.calls[before:], func(args []string) bool {
			return slices.Contains(args, "create") || slices.Contains(args, "modify")
		})
		if refused == c.SyncSelector {
			t.Errorf("sync selector %s %q: refused before commands %v, want admitted %v (%v)", kind, c.Name, refused, c.SyncSelector, err)
		}
	}
	for _, c := range gwtest.BucketNames {
		check("bucket", c, SyncPolicyScope{Bucket: c.Name}, SyncBucketSelector{Name: c.Name})
	}
	for _, c := range gwtest.TenantNames {
		check("tenant", c, SyncPolicyScope{Bucket: "bucket", Tenant: c.Name}, SyncBucketSelector{Name: "bucket", Tenant: c.Name})
	}
}

func TestAlternateSyncGroups(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	create := func(id string) *SyncGroup {
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: id, Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	a, b := create("a"), create("b")
	for _, g := range []*SyncGroup{a, b} {
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	if err := b.SetStatus(t.Context(), SyncForbidden); err != nil {
		t.Fatal(err)
	}
	if err := b.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := a.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	cli.current["period_config"].(map[string]any)["foreign"] = true
	if err := b.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatal(err)
	}
}

func TestSyncGroupAfterAddedZoneCommit(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	// Model the completed join at the point where AddZone has verified all zones.
	state := &rgwZoneState{Zone: Zone{Name: "third", ID: "third-id", Zonegroup: "group", PeerEndpoint: "http://third:7480", Gateway: &rgw.Gateway{Container: &rgwLifecycleContainer{running: true}}}, cluster: zoneCluster(), client: cli}
	cli.addedZoneID = state.ID
	f.topology.additional = map[string]*rgwZoneState{"third": state}
	cli.group["zones"] = append(cli.group["zones"].([]any), map[string]any{"name": state.Name, "id": state.ID, "endpoints": []any{state.PeerEndpoint}})
	cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
	if err := f.recordTopologyCommit(t.Context()); err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	f.topology.removed = map[string]*rgwZoneRemoval{"destination": {detached: true}}
	for _, pull := range []func(context.Context) error{f.PullSourcePeriod, f.PullDestinationPeriod} {
		if err := pull(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatal(err)
		}
	}
}

func TestZoneAdditionsRequireAppliedGroupChanges(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	check := func() {
		t.Helper()
		before := len(cli.calls)
		zone := ZoneConfig{Name: "third", Cluster: zoneCluster()}
		if z, err := f.AddZone(t.Context(), "image", zone); z != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply RGW sync policy") {
			t.Fatalf("AddZone with unapplied policy: %v %v", z, err)
		}
		if zg, err := f.AddZonegroup(t.Context(), "image", ZonegroupConfig{Name: "other", Zones: []ZoneConfig{zone}}); zg != nil || !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply RGW sync policy") {
			t.Fatalf("AddZonegroup with unapplied policy: %v %v", zg, err)
		}
		if len(cli.calls) != before || len(f.Zones()) != 2 || len(f.topology.groupIDs) != 1 {
			t.Fatal("refusal ran commands or registered a zone")
		}
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := f.requireAppliedPolicy(); err != nil {
			t.Fatal(err)
		}
	}
	check()
	if err := g.SetStatus(t.Context(), SyncEnabled); err != nil {
		t.Fatal(err)
	}
	check()
	if err := g.Remove(t.Context()); err != nil {
		t.Fatal(err)
	}
	check()
}

func TestPolicyAndTopologyFollowPromotionAndFailback(t *testing.T) {
	f, cli, source, _ := newRGWSyncTestFixture()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	promote := func(zone *rgwZoneState, epoch string) {
		cli.current["predecessor_uuid"] = cli.current["id"]
		cli.current["id"], cli.current["realm_epoch"] = "period-"+epoch, json.Number(epoch)
		cli.current["master_zone"], cli.current["sync_status"] = zone.ID, []any{"marker-" + epoch}
		cli.group["master_zone"], cli.group["endpoints"] = zone.ID, []any{zone.PeerEndpoint}
		cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
		cli.staging = syncJSONClone(cli.current)
		cli.staging["id"] = "realm:staging"
		cli.current["sync_status"] = []any{"marker-" + epoch}
	}
	states := f.zoneStates()
	source.running = false
	cli.periodByZone = map[string]map[string]any{"source-id": syncJSONClone(cli.current)}
	promote(states[1], "2")
	cli.calls = nil
	if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "metadata master") {
		t.Fatalf("removal did not protect promoted master: %v", err)
	}
	if master, err := f.additionMaster(t.Context(), "third"); err != nil || master.ID != "dest-id" {
		t.Fatalf("addition selected %v: %v", master, err)
	}
	if _, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "second", Status: SyncAllowed}); err != nil {
		t.Fatal(err)
	}
	for _, args := range cli.calls {
		if syncTestFlag(args, "--zone-id") == "source-id" && !syncTestCommand(args, "period", "get") {
			t.Fatalf("operation reached fenced former master: %v", args)
		}
	}
	cli.periodByZone = nil
	source.running = true
	cli.staging["foreign"] = true
	if err := g.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("foreign staging edit survived promotion check: %v", err)
	}
	delete(cli.staging, "foreign")
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
	promote(states[0], "3")
	if err := f.recordTopologyCommit(t.Context()); err != nil {
		t.Fatal(err)
	}
	promote(states[1], "4")
	promote(states[0], "5")
	cli.current["period_config"] = map[string]any{"foreign": true}
	if err := g.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("foreign period edit accepted: %v", err)
	}
	if err := f.recordTopologyCommit(t.Context()); err == nil {
		t.Fatal("topology adopted foreign edit during promotion")
	}
	cli.current["period_config"] = map[string]any{}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestAdditionRefusesUnconfirmedStoredPolicy(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	cli.readFailuresAfterMutation = 1
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "lost", Status: SyncAllowed})
	if err == nil || g == nil || f.syncBase != nil {
		t.Fatalf("expected an unconfirmed creation: %v", err)
	}
	if _, err := f.additionMaster(t.Context(), "third"); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Fatalf("accepted stored group absent from committed period: %v", err)
	}
}

// storePlacement stores a placement target in the zonegroup without
// publishing it, as placement.Create does.
func storePlacement(cli *rgwSyncCLI) {
	cli.group["placement_targets"] = []any{map[string]any{"name": "unapplied"}}
}

// commitStoredZonegroup commits the stored zonegroup and returns the call that
// records the commit. Placement.Apply does both for the placement of
// storePlacement; when its readback fails, only its retry records.
func commitStoredZonegroup(f *Fixture, cli *rgwSyncCLI) (record func()) {
	before := syncJSONClone(cli.current)
	nextPeriod(cli)
	cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
	after := syncJSONClone(cli.current)
	cli.staging = syncJSONClone(cli.current) // The placement's own period update.
	epoch, _ := cli.current["realm_epoch"].(json.Number).Int64()
	cli.staging["id"], cli.staging["realm_epoch"] = "realm:staging", json.Number(fmt.Sprint(epoch+1))
	return func() { gwbase.RecordPlacementCommit(f.realm.config.Source, before, after) }
}

// applySyncGroup applies a new zonegroup sync group, which gives the fixture a
// policy baseline.
func applySyncGroup(t *testing.T, f *Fixture) {
	t.Helper()
	g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
	if err != nil {
		t.Fatal(err)
	}
	if err := g.Apply(t.Context()); err != nil {
		t.Fatal(err)
	}
}

func TestZoneRemovalRequiresAppliedZonegroupChanges(t *testing.T) {
	createGroup := func(t *testing.T, f *Fixture) *SyncGroup {
		t.Helper()
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		return g
	}
	apply := func(t *testing.T, g *SyncGroup) {
		t.Helper()
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
	}
	// Each case leaves a stored change and returns the call that publishes it.
	for name, change := range map[string]func(*testing.T, *Fixture, *rgwSyncCLI) func(){
		"placement": func(_ *testing.T, f *Fixture, cli *rgwSyncCLI) func() {
			storePlacement(cli)
			return func() { commitStoredZonegroup(f, cli)() }
		},
		"placement with a sync group": func(t *testing.T, f *Fixture, cli *rgwSyncCLI) func() {
			applySyncGroup(t, f)
			storePlacement(cli)
			return func() { commitStoredZonegroup(f, cli)() }
		},
		"sync group": func(t *testing.T, f *Fixture, _ *rgwSyncCLI) func() {
			g := createGroup(t, f)
			return func() { apply(t, g) }
		},
		"sync group with a lost creation reply": func(t *testing.T, f *Fixture, cli *rgwSyncCLI) func() {
			cli.readFailuresAfterMutation = 1
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "lost", Status: SyncAllowed})
			if err == nil || g == nil {
				t.Fatalf("expected an unconfirmed creation: %v", err)
			}
			return nil // Only disposal of the fixture resolves it.
		},
	} {
		t.Run(name, func(t *testing.T) {
			f, cli, _, _ := newRGWSyncTestFixture()
			leaving := registerDestination(t, f)
			publish := change(t, f, cli)
			stored, committed := syncJSONClone(cli.group), syncJSONClone(cli.current)
			stops := leaving.stops
			for range 2 {
				if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) {
					t.Fatalf("removal accepted an unapplied change: %v", err)
				}
			}
			if leaving.stops != stops || len(f.topology.removed) != 0 || !reflect.DeepEqual(syncJSONClone(cli.group), stored) || !reflect.DeepEqual(syncJSONClone(cli.current), committed) {
				t.Fatal("a refused removal changed the topology")
			}
			if publish == nil {
				return
			}
			publish()
			if err := f.RemoveZone(t.Context(), "destination"); err != nil {
				t.Fatalf("removal after publication: %v", err)
			}
			if len(f.Zones()) != 1 {
				t.Fatalf("zones after removal: %+v", f.Zones())
			}
			requireRemovedGateway(t, f, leaving)
		})
	}
}

// requireRemovedGateway checks that Gateway.Remove removed the destination's
// container once and its registration.
func requireRemovedGateway(t *testing.T, f *Fixture, leaving *rgwLifecycleContainer) {
	t.Helper()
	if leaving.terminates != 1 {
		t.Fatalf("the leaving gateway was terminated %d times", leaving.terminates)
	}
	requireRegistered(t, f.realm.config.Destination)
}

func TestZoneRemovalRetriesAfterALostReply(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	leaving := registerDestination(t, f)
	for _, zone := range cli.group["zones"].([]any) {
		zone.(map[string]any)["log_data"] = true
	}
	cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
	cli.loseRemovalReply = true
	if err := f.RemoveZone(t.Context(), "destination"); err == nil || len(cli.group["zones"].([]any)) != 1 {
		t.Fatalf("expected a stored removal without a reply: %v", err)
	}
	committed := syncJSONClone(cli.current)
	// Only the zone's own absence is accepted, not another stored change.
	storePlacement(cli)
	if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !reflect.DeepEqual(syncJSONClone(cli.current), committed) {
		t.Fatalf("retry published an unapplied placement: %v", err)
	}
	delete(cli.group, "placement_targets")
	if err := f.RemoveZone(t.Context(), "destination"); err != nil {
		t.Fatal(err)
	}
	if len(f.Zones()) != 1 {
		t.Fatalf("zones after removal: %+v", f.Zones())
	}
	requireRemovedGateway(t, f, leaving)
}

// A removal started from an unrecorded committed change could never finish,
// because recordTopologyCommit refuses the change after the detachment.
func TestZoneRemovalRequiresRecordedCommittedChanges(t *testing.T) {
	f, cli, _, _ := newRGWSyncTestFixture()
	leaving := registerDestination(t, f)
	applySyncGroup(t, f)
	leaving.running = true
	storePlacement(cli)
	record := commitStoredZonegroup(f, cli)
	stored, committed := syncJSONClone(cli.group), syncJSONClone(cli.current)
	stops := leaving.stops
	for range 2 {
		if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) {
			t.Fatalf("removal accepted an unrecorded committed change: %v", err)
		}
	}
	if !leaving.running || leaving.stops != stops || len(f.topology.removed) != 0 || !reflect.DeepEqual(syncJSONClone(cli.group), stored) || !reflect.DeepEqual(syncJSONClone(cli.current), committed) {
		t.Fatal("a refused removal changed the topology")
	}
	record()
	if err := f.RemoveZone(t.Context(), "destination"); err != nil {
		t.Fatalf("removal after the change was recorded: %v", err)
	}
	if len(f.Zones()) != 1 {
		t.Fatalf("zones after removal: %+v", f.Zones())
	}
	requireRemovedGateway(t, f, leaving)
}

func TestZoneRemovalWithSyncGroupRetriesAfterALostReply(t *testing.T) {
	for name, lose := range map[string]func(*rgwSyncCLI){
		"zonegroup remove": func(cli *rgwSyncCLI) { cli.loseRemovalReply = true },
		"period commit":    func(cli *rgwSyncCLI) { cli.loseCommitReply = true },
	} {
		t.Run(name, func(t *testing.T) {
			f, cli, _, _ := newRGWSyncTestFixture()
			leaving := registerDestination(t, f)
			shortIDs := []any{map[string]any{"key": "source-id", "val": json.Number("1")}, map[string]any{"key": "dest-id", "val": json.Number("2")}}
			cli.current["period_map"].(map[string]any)["short_zone_ids"] = shortIDs
			applySyncGroup(t, f)
			base := f.syncBase
			lose(cli)
			if err := f.RemoveZone(t.Context(), "destination"); err == nil || len(cli.group["zones"].([]any)) != 1 {
				t.Fatalf("expected a stored removal without a reply: %v", err)
			}
			committed := syncPeriodGroups(cli.current)[0]
			if len(committed["zones"].([]any)) == 1 {
				// A native period update drops the short ID of the absent zone.
				cli.current["period_map"].(map[string]any)["short_zone_ids"] = shortIDs[:1]
			}
			// Only the leaving zone may be absent; no other committed change is accepted.
			refused := func(change string) {
				t.Helper()
				if err := f.RemoveZone(t.Context(), "destination"); !errors.Is(err, ceph.ErrInvalidRequest) || !reflect.DeepEqual(f.syncBase, base) {
					t.Fatalf("retry accepted an unrecorded committed %s change: %v", change, err)
				}
			}
			cli.current["period_config"] = map[string]any{"foreign": true}
			refused("period config")
			cli.current["period_config"] = map[string]any{}
			// The change of a remaining zone is stored and committed.
			remaining := []map[string]any{committed["zones"].([]any)[0].(map[string]any), cli.group["zones"].([]any)[0].(map[string]any)}
			for _, zone := range remaining {
				zone["sync_from_all"] = false
			}
			refused("remaining zone")
			for _, zone := range remaining {
				delete(zone, "sync_from_all")
			}
			if err := f.RemoveZone(t.Context(), "destination"); err != nil {
				t.Fatal(err)
			}
			if len(f.Zones()) != 1 {
				t.Fatalf("zones after removal: %+v", f.Zones())
			}
			requireRemovedGateway(t, f, leaving)
		})
	}
}

func TestPolicyBaselineAcrossPlacementAndPromotion(t *testing.T) {
	for _, order := range []string{"placement first", "promotion first", "both masters"} {
		t.Run(order, func(t *testing.T) {
			f, cli, _, _ := newRGWSyncTestFixture()
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
			if err != nil {
				t.Fatal(err)
			}
			if err := g.Apply(t.Context()); err != nil {
				t.Fatal(err)
			}
			base := f.syncBase
			place := func(zone *rgwZoneState) {
				before := syncJSONClone(cli.current)
				nextPeriod(cli)
				targets, _ := cli.group["placement_targets"].([]any)
				cli.group["placement_targets"] = append(targets, map[string]any{"name": zone.Name})
				cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
				gwbase.RecordPlacementCommit(zone.cluster, before, syncJSONClone(cli.current))
			}
			states := f.zoneStates()
			if order != "promotion first" {
				place(states[0])
			}
			cli.current["id"], cli.current["realm_epoch"], cli.current["epoch"] = "promoted", json.Number("2"), json.Number("1")
			cli.current["master_zone"], cli.current["sync_status"] = "dest-id", []any{"marker"}
			cli.group["master_zone"], cli.group["endpoints"] = "dest-id", []any{states[1].PeerEndpoint}
			cli.current["period_map"].(map[string]any)["zonegroups"] = []any{syncJSONClone(cli.group)}
			if order != "placement first" {
				place(states[1])
			}
			// The former master can already be detached when RemoveZone
			// records the topology change. Its verified history still counts.
			f.topology.removed = map[string]*rgwZoneRemoval{"source": {state: states[0], detached: true}}
			if !syncPeriodPolicyEqual(f.policyBaseline(cli.current), cli.current) {
				t.Fatal("detachment lost the former master's verified placement")
			}
			f.topology.removed = nil
			if _, err := f.additionMaster(t.Context(), "third"); err != nil {
				t.Fatal(err)
			}
			if err := f.recordTopologyCommit(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.syncBase = base
			if err := g.Apply(t.Context()); err != nil {
				t.Fatal(err)
			}
			f.syncBase = base
			cli.current["period_config"] = map[string]any{"foreign": true}
			place(states[1])
			if err := g.Apply(t.Context()); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("placement adopted a preceding foreign edit: %v", err)
			}
			if _, err := f.additionMaster(t.Context(), "third"); !errors.Is(err, ceph.ErrInvalidRequest) {
				t.Fatalf("addition adopted a preceding foreign edit: %v", err)
			}
			if err := f.recordTopologyCommit(t.Context()); err == nil {
				t.Fatal("topology adopted a preceding foreign edit")
			}
		})
	}
}

func TestSyncPolicyChangesRequireAppliedPlacements(t *testing.T) {
	refused := func(t *testing.T, cli *rgwSyncCLI, change func() error) {
		t.Helper()
		before, calls := syncJSONClone(cli.group), len(cli.calls)
		if err := change(); !errors.Is(err, ceph.ErrInvalidRequest) || !strings.Contains(err.Error(), "apply the earlier placement first") {
			t.Fatalf("change beside an unapplied placement: %v", err)
		}
		if !reflect.DeepEqual(before, cli.group) || slices.ContainsFunc(cli.calls[calls:], func(args []string) bool { return syncTestCommand(args, "sync", "group") }) {
			t.Fatal("a refused change reached the stored policy")
		}
	}
	t.Run("create", func(t *testing.T) {
		f, cli, _, _ := newRGWSyncTestFixture()
		storePlacement(cli)
		refused(t, cli, func() error {
			g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "late", Status: SyncAllowed})
			if g != nil {
				t.Error("a refused creation returned a handle")
			}
			return err
		})
		// Bucket policy is outside the period.
		if _, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{Bucket: "bucket"}, SyncGroupConfig{ID: "bucket-scope", Status: SyncAllowed}); err != nil {
			t.Fatal(err)
		}
		// The placement can still be published, and then the group created.
		commitStoredZonegroup(f, cli)()
		applySyncGroup(t, f)
	})
	t.Run("change of an applied group", func(t *testing.T) {
		f, cli, _, _ := newRGWSyncTestFixture()
		g, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "owned", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
		storePlacement(cli)
		refused(t, cli, func() error { return g.SetStatus(t.Context(), SyncEnabled) })
		refused(t, cli, func() error { return g.Remove(t.Context()) })
		commitStoredZonegroup(f, cli)()
		if err := g.Remove(t.Context()); err != nil {
			t.Fatal(err)
		}
		if err := g.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("unapplied groups", func(t *testing.T) {
		f, cli, _, _ := newRGWSyncTestFixture()
		first, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "first", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		second, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "second", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		if err := first.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
		// A group that was never published can be taken back beside a placement.
		third, err := f.CreateSyncGroup(t.Context(), SyncPolicyScope{}, SyncGroupConfig{ID: "third", Status: SyncAllowed})
		if err != nil {
			t.Fatal(err)
		}
		storePlacement(cli)
		if err := third.Remove(t.Context()); err != nil {
			t.Fatal(err)
		}
		commitStoredZonegroup(f, cli)()
		if err := second.Apply(t.Context()); err != nil {
			t.Fatal(err)
		}
	})
}
