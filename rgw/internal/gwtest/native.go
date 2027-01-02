package gwtest

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/rgw/internal/gwbase"
	"github.com/moby/moby/api/types/container"
	"github.com/testcontainers/testcontainers-go"
	tcexec "github.com/testcontainers/testcontainers-go/exec"
)

// CancelAtCreateReadback wraps a gateway and cancels the caller when the next
// exec starts after a successful native creation. Only a detached readback
// can complete once the caller ends.
//
//testdouble:shared-double
type CancelAtCreateReadback struct {
	testcontainers.Container
	Cancel           context.CancelFunc
	ReadbackDeadline time.Time
	created          bool
}

// Exec delivers the create reply before canceling at its following read.
//
//testdouble:shared-double
func (c *CancelAtCreateReadback) Exec(ctx context.Context, args []string, opts ...tcexec.ProcessOption) (int, io.Reader, error) {
	if c.created {
		c.created = false
		c.ReadbackDeadline, _ = ctx.Deadline()
		c.Cancel()
		if err := ctx.Err(); err != nil {
			return 0, nil, err
		}
	}
	code, out, err := c.Container.Exec(ctx, args, opts...)
	words := Command(Argv(args))
	c.created = code == 0 && err == nil && len(words) >= 2 && words[1] == "create"
	return code, out, err
}

// Scope is the native scope that a running PlacementContainer registers in the
// service map when its zonegroup is in no realm.
//
//testdouble:shared-double
func Scope() gwbase.NativeScope {
	return gwbase.NativeScope{GroupID: "group-id", ZoneID: "zone-id", Group: "active-group", Zone: "active-zone"}
}

// PlacementContainer is a model of one running gateway container and its
// cluster's control commands: the container hostname, the service map entry
// of its daemon, the pool listing, and the native zonegroup, zone and realm
// periods that radosgw-admin reads and changes in the exact scope group-id
// and zone-id. It records every command line in Calls.
//
//testdouble:shared-double
type PlacementContainer struct {
	testcontainers.Container
	identity      *AccountContainer
	Calls         [][]string
	Group, Zone   map[string]any
	CurrentPeriod map[string]any
	StagingPeriod map[string]any
	StagingExit   int
	// OtherGroup is a second zonegroup of the realm, with the ID other-group.
	OtherGroup       map[string]any
	PoolType, PoolID float64
	FailClass        string
	ForeignDefault   bool
	// RealmDefaultZone is the zone that a start with only a configured realm
	// selects; "" is the gateway's own zone-id.
	RealmDefaultZone string
	// WithoutInlineData models Quincy before 17.2.6, whose radosgw-admin has
	// neither the inline_data field nor its flag.
	WithoutInlineData     bool
	PendingRegistrations  int
	StopCount, StartCount int
	stopped               bool
}

// NewPlacementContainer returns the model of a gateway in the zonegroup
// active-group (API name active-api) and zone active-zone, outside a realm,
// whose zonegroup and zone hold only default-placement. The zone document holds
// the system key PRIVATE-KEY. Pool 1 index is replicated.
//
//testdouble:shared-double
func NewPlacementContainer() *PlacementContainer {
	f := &PlacementContainer{PoolType: 1, PoolID: 1}
	f.Group = map[string]any{"id": "group-id", "name": "active-group", "api_name": "active-api", "realm_id": "", "zones": []any{map[string]any{"id": "zone-id"}}, "default_placement": "default-placement", "placement_targets": []any{map[string]any{"name": "default-placement", "storage_classes": []any{"STANDARD"}, "tags": []any{}}}}
	f.Zone = map[string]any{"id": "zone-id", "name": "active-zone", "realm_id": "", "system_key": map[string]any{"key": "PRIVATE-KEY"}, "placement_pools": []any{map[string]any{"key": "default-placement", "val": map[string]any{"index_pool": "default-index", "data_extra_pool": "default-extra", "inline_data": true, "storage_classes": map[string]any{"STANDARD": map[string]any{"data_pool": "default-data"}}}}}}
	return f
}

// State reports a running gateway, so the placement handle selects it.
//
//testdouble:shared-double
func (f *PlacementContainer) State(context.Context) (*container.State, error) {
	return &container.State{Running: !f.stopped, StartedAt: fmt.Sprint(f.StartCount)}, nil
}

// GetContainerID returns the fixed ID gateway.
//
//testdouble:shared-double
func (f *PlacementContainer) GetContainerID() string { return "gateway" }

// Stop counts a gateway stop.
//
//testdouble:shared-double
func (f *PlacementContainer) Stop(context.Context, *time.Duration) error {
	f.StopCount++
	f.stopped = true
	return nil
}

// Start counts a gateway start.
//
//testdouble:shared-double
func (f *PlacementContainer) Start(context.Context) error {
	f.StartCount++
	f.stopped = false
	return nil
}

// Exec answers the hostname, service map, pool listing and placement commands.
//
//testdouble:shared-double
func (f *PlacementContainer) Exec(_ context.Context, args []string, _ ...tcexec.ProcessOption) (int, io.Reader, error) {
	original := args
	args = Argv(args)
	f.Calls = append(f.Calls, slices.Clone(args))
	var result any
	var raw string
	code := 0
	switch {
	case args[0] == "hostname":
		raw = "test-gateway\n"
	case args[0] == "ceph" && slices.Equal(Command(args), []string{"service", "dump"}):
		if f.PendingRegistrations > 0 {
			f.PendingRegistrations--
			raw = `{"services":{}}`
			break
		}
		result = map[string]any{"services": map[string]any{"rgw": map[string]any{"daemons": map[string]any{"summary": "", "10": map[string]any{"metadata": map[string]any{"hostname": "test-gateway", "pid": "1", "frontend_config#0": "beast port=" + strconv.Itoa(gwbase.BridgeHTTPPort), "zonegroup_id": "group-id", "zonegroup_name": "active-group", "zone_id": "zone-id", "zone_name": "active-zone", "realm_id": f.Group["realm_id"], "realm_name": f.realmName()}}}}}}
	case args[0] == "ceph" && slices.Equal(Command(args), []string{"osd", "pool", "ls", "detail"}):
		result = []map[string]any{
			{"pool_id": f.PoolID, "pool_name": "index", "type": f.PoolType, "size": 2, "min_size": 1, "pg_num": 1, "crush_rule": 0, "pg_autoscale_mode": "off", "erasure_code_profile": "", "flags_names": "", "quota_max_bytes": 0, "quota_max_objects": 0},
			{"pool_id": 2, "pool_name": "extra", "type": 1, "size": 2, "min_size": 1, "pg_num": 1, "crush_rule": 0, "pg_autoscale_mode": "off", "erasure_code_profile": "", "flags_names": "", "quota_max_bytes": 0, "quota_max_objects": 0},
			{"pool_id": 3, "pool_name": "data", "type": 1, "size": 2, "min_size": 1, "pg_num": 1, "crush_rule": 0, "pg_autoscale_mode": "off", "erasure_code_profile": "", "flags_names": "", "quota_max_bytes": 0, "quota_max_objects": 0},
			{"pool_id": 4, "pool_name": "ec-data", "type": 3, "size": 3, "min_size": 3, "pg_num": 1, "crush_rule": 0, "pg_autoscale_mode": "off", "erasure_code_profile": "", "flags_names": "", "quota_max_bytes": 0, "quota_max_objects": 0},
		}
	case args[0] == "radosgw-admin":
		return f.adminReply(original, args)
	default:
		return 0, nil, fmt.Errorf("unexpected command %v", args)
	}
	if raw == "" && code == 0 {
		data, _ := json.Marshal(result)
		raw = string(data)
	}
	return Reply(original, code, Stream(false, []byte(raw)))
}

func (f *PlacementContainer) adminReply(original, args []string) (int, io.Reader, error) {
	flag := Flag(args)
	command := strings.Join(Command(args), " ")
	if args[len(args)-1] == "--help" {
		usage := "usage: radosgw-admin <cmd> [options...]\n"
		if !f.WithoutInlineData {
			usage += "   --placement-inline-data=<true>\n"
		}
		return Reply(original, 0, Stream(false, []byte(usage)))
	}
	if strings.HasPrefix(command, "metadata get account:") {
		command = "metadata get account:<id>"
	}
	if command == "sync status" {
		if flag("--rgw-realm") == "" || flag("--zonegroup-id") != "" || flag("--zone-id") != "" {
			return 0, nil, errors.New("sync status needs the configured realm")
		}
		zone := cmp.Or(f.RealmDefaultZone, "zone-id")
		text := fmt.Sprintf("          realm %v (realm)\n      zonegroup group-id (active-group)\n           zone %s (active-zone)\n   current time 2026-01-01T00:00:00Z\nzonegroup features enabled: resharding\n  metadata sync no sync (zone is master)\n", f.Group["realm_id"], zone)
		return Reply(original, 0, Stream(false, []byte(text)))
	}
	if command == "zonegroup get" && f.OtherGroup != nil && flag("--zonegroup-id") == "other-group" {
		return nativeReply(original, 0, f.OtherGroup)
	}
	if flag("--zonegroup-id") == "" && flag("--zone-id") == "" && (command == "zonegroup get" || command == "zone get") {
		if f.ForeignDefault {
			return nativeReply(original, 0, map[string]any{"id": "foreign-default", "realm_id": ""})
		}
	} else if f.identity != nil && f.identity.AllowDefaultUserScope && !strings.Contains(flag("--uid"), "$") && flag("--zonegroup-id") == "" && flag("--zone-id") == "" && flag("--account-id") == "" && (strings.HasPrefix(command, "user ") || strings.HasPrefix(command, "caps ") || strings.HasPrefix(command, "quota ")) {
		// Ordinary users without a tenant use the configured gateway default.
	} else if flag("--zonegroup-id") != "group-id" || flag("--zone-id") != "zone-id" {
		return 0, nil, errors.New("wrong native scope")
	}
	switch {
	case slices.Contains(placementCommands, command):
		if strings.HasPrefix(command, "period ") {
			return f.period(original, command, flag)
		}
		return f.placement(original, args, command, flag)
	case f.identity != nil && slices.Contains(accountCommands, command):
		if strings.HasPrefix(command, "account ") || strings.HasPrefix(command, "metadata ") || strings.HasPrefix(command, "quota ") && flag("--account-id") != "" {
			return f.identity.account(original, command, flag)
		}
		return f.identity.user(original, args, command, flag)
	default:
		return 0, nil, fmt.Errorf("unexpected command %v", args)
	}
}

func nativeReply(original []string, code int, result any) (int, io.Reader, error) {
	data, _ := json.Marshal(result)
	return Reply(original, code, Stream(code != 0, data))
}

// realmName is the name of the realm that holds the zonegroup, "" for none.
func (f *PlacementContainer) realmName() string {
	if id := f.Group["realm_id"]; id == nil || id == "" {
		return ""
	}
	return "realm"
}

func (f *PlacementContainer) period(original []string, command string, flag func(string) string) (int, io.Reader, error) {
	var result any
	code := 0
	switch {
	case command == "period get" && flag("--period") != "":
		if flag("--period") != "realm-id:staging" || flag("--epoch") != "1" || flag("--realm-id") != "realm-id" {
			return 0, nil, errors.New("wrong staging scope")
		}
		code = f.StagingExit
		if f.StagingPeriod == nil && code == 0 {
			code = 2
		}
		result = f.StagingPeriod
	case command == "period get":
		result = f.CurrentPeriod
	case command == "period update":
		f.StagingPeriod = Clone(f.CurrentPeriod)
		f.StagingPeriod["id"] = "realm-id:staging"
		group := f.StagingPeriod["period_map"].(map[string]any)["zonegroups"].([]any)[0].(map[string]any)
		data, _ := json.Marshal(f.Group["placement_targets"])
		var targets []any
		_ = json.Unmarshal(data, &targets)
		group["placement_targets"] = targets
		if f.OtherGroup != nil {
			f.StagingPeriod["period_map"].(map[string]any)["zonegroups"] = []any{group, Clone(f.OtherGroup)}
		}
		result = f.StagingPeriod
	case command == "period commit" && f.ForeignDefault && (flag("--rgw-realm") != f.realmName() || flag("--rgw-zone") != "active-zone"):
		// The command runs in the default realm's zone, which is not the
		// period's master zone, and has no key to send the period to it.
		return nativeReply(original, 22, "Sending period to new master zone")
	case command == "period commit":
		f.CurrentPeriod = Clone(f.StagingPeriod)
		f.CurrentPeriod["id"] = "period-id"
		epoch, err := strconv.Atoi(fmt.Sprint(f.CurrentPeriod["epoch"]))
		if err != nil {
			return 1, nil, err
		}
		f.CurrentPeriod["epoch"] = epoch + 1
		result = f.CurrentPeriod
	default:
		return 0, nil, errors.New("unexpected period command")
	}
	return nativeReply(original, code, result)
}

func (f *PlacementContainer) placement(original, args []string, command string, flag func(string) string) (int, io.Reader, error) {
	var result any
	class := flag("--storage-class")
	if class != "" && class == f.FailClass {
		return nativeReply(original, 1, "PRIVATE-KEY native failure")
	}
	if strings.HasPrefix(command, "zonegroup ") {
		if command == "zonegroup placement add" {
			target := GroupTarget(f.Group, flag("--placement-id"))
			if target == nil {
				target = map[string]any{"name": flag("--placement-id"), "tags": []any{}, "storage_classes": []any{}}
				f.Group["placement_targets"] = append(f.Group["placement_targets"].([]any), target)
			}
			if tags := flag("--tags"); tags != "" {
				target["tags"] = strings.Split(tags, ",")
			}
			target["storage_classes"] = append(target["storage_classes"].([]any), class)
		}
		result = f.Group
	} else {
		if command == "zone placement add" {
			if f.WithoutInlineData && slices.ContainsFunc(args, func(arg string) bool { return strings.HasPrefix(arg, "--placement-inline-data") }) {
				return nativeReply(original, 22, "ERROR: invalid flag --placement-inline-data")
			}
			mapping := ZonePlacement(f.Zone, flag("--placement-id"))
			if mapping == nil {
				mapping = map[string]any{"index_pool": flag("--index-pool"), "data_extra_pool": flag("--data-extra-pool"), "storage_classes": map[string]any{}}
				if !f.WithoutInlineData {
					mapping["inline_data"] = true
				}
				f.Zone["placement_pools"] = append(f.Zone["placement_pools"].([]any), map[string]any{"key": flag("--placement-id"), "val": mapping})
			}
			mapping["storage_classes"].(map[string]any)[class] = map[string]any{"data_pool": flag("--data-pool")}
			if slices.Contains(args, "--placement-inline-data=false") {
				mapping["inline_data"] = false
			}
		}
		result = f.Zone
	}
	return nativeReply(original, 0, result)
}

// Flag returns the reader of the value that follows a flag in args.
//
//testdouble:shared-double
func Flag(args []string) func(string) string {
	return func(name string) string {
		for i, arg := range args {
			if arg == name && i+1 < len(args) {
				return args[i+1]
			}
		}
		return ""
	}
}

// Command returns the positional words of a command line after its program:
// the leading global flags (a flag without "=" takes the next word as its
// value) are skipped and the words up to the next flag are returned, so a
// flag value is never read as a command word.
//
//testdouble:shared-double
func Command(args []string) []string {
	i := 1
	for i < len(args) && strings.HasPrefix(args[i], "-") {
		if !strings.Contains(args[i], "=") {
			i++
		}
		i++
	}
	i = min(i, len(args))
	end := i
	for end < len(args) && !strings.HasPrefix(args[end], "-") {
		end++
	}
	return args[i:end]
}

// placementCommands are the radosgw-admin commands that PlacementContainer
// answers; it refuses every other command.
var placementCommands = []string{"period get", "period update", "period commit", "zonegroup get", "zonegroup placement add", "zone get", "zone placement add"}

// accountCommands are the radosgw-admin commands that AccountContainer
// answers; it refuses every other command. "metadata get account:<id>"
// stands for the read of the metadata key of any account id.
var accountCommands = []string{"metadata get account:<id>", "account list", "account create", "account rm", "quota set", "quota enable", "quota disable", "user list", "user create", "user info", "user modify", "user stats", "user rm", "user suspend", "user enable", "caps add"}

// Clone returns a deep copy of a native document, with numbers preserved.
//
//testdouble:shared-double
func Clone(document map[string]any) map[string]any {
	data, _ := json.Marshal(document)
	clone, _ := gwbase.DecodeObject(data)
	return clone
}

// GroupTarget returns the placement target name of a zonegroup document.
//
//testdouble:shared-double
func GroupTarget(group map[string]any, name string) map[string]any {
	targets, _ := group["placement_targets"].([]any)
	for _, value := range targets {
		target, ok := value.(map[string]any)
		if ok && target["name"] == name {
			return target
		}
	}
	return nil
}

// ZonePlacement returns the placement mapping name of a zone document.
//
//testdouble:shared-double
func ZonePlacement(zone map[string]any, name string) map[string]any {
	pools, _ := zone["placement_pools"].([]any)
	for _, value := range pools {
		pool, ok := value.(map[string]any)
		if ok && pool["key"] == name {
			info, _ := pool["val"].(map[string]any)
			return info
		}
	}
	return nil
}

// AccountContainer extends a PlacementContainer with a model of the native
// users and the one account that radosgw-admin reads and changes: user and
// account listing, creation, removal, suspension, capabilities, quotas and
// the account's metadata with its version tag. Failed commands answer with
// output that contains PRIVATE-SECRET.
//
//testdouble:shared-double
type AccountContainer struct {
	AllowDefaultUserScope bool
	*PlacementContainer
	Users          map[string]map[string]any
	Account        map[string]any
	VersionTag     string
	MissingTag     bool
	FailRemove     bool
	UnrelatedQuota bool
	OnUserCreate   func(map[string]any)
	LostUserCreate bool
	OnModify       func(map[string]any)
	FailModify     bool
}

// NewAccountContainer returns the model over base without users or account,
// whose account metadata version tag is native-account-lifetime.
//
//testdouble:shared-double
func NewAccountContainer(base *PlacementContainer) *AccountContainer {
	base.identity = &AccountContainer{PlacementContainer: base, Users: map[string]map[string]any{}, VersionTag: "native-account-lifetime"}
	return base.identity
}

// SeedAccount records the native account id with name and tenant, as account
// create leaves it.
//
//testdouble:shared-double
func (f *AccountContainer) SeedAccount(id, name, tenant string) {
	f.Account = map[string]any{"id": id, "name": name, "tenant": tenant, "email": "", "max_users": 1000, "max_roles": 1000, "max_groups": 1000, "max_buckets": 1000, "max_access_keys": 4, "quota": map[string]any{"enabled": false, "max_size": -1, "max_objects": -1}, "bucket_quota": map[string]any{"enabled": false, "max_size": -1, "max_objects": -1}}
}

func (f *AccountContainer) account(original []string, command string, flag func(string) string) (int, io.Reader, error) {
	var result any
	code := 0
	switch {
	case command == "metadata get account:<id>":
		if f.Account == nil {
			code, result = 2, "PRIVATE-SECRET missing account"
			break
		}
		tag := f.VersionTag
		if f.MissingTag {
			tag = ""
		}
		result = map[string]any{"key": "account:" + f.Account["id"].(string), "ver": map[string]any{"tag": tag, "ver": 2}, "data": f.Account}
	case strings.HasPrefix(command, "account "):
		switch command {
		case "account list":
			ids := []string{}
			if f.Account != nil {
				ids = append(ids, f.Account["id"].(string))
			}
			result = ids
		case "account create":
			if f.Account != nil {
				return nativeReply(original, 17, "existing account")
			}
			f.SeedAccount(flag("--account-id"), flag("--account-name"), flag("--tenant"))
			f.Account["email"] = flag("--email")
			if flag("--max-buckets") != "" {
				value, _ := strconv.Atoi(flag("--max-buckets"))
				f.Account["max_buckets"] = value
			}
			result = f.Account
		case "account rm":
			if f.FailRemove {
				code = 13
				result = "PRIVATE-SECRET native nonempty account"
			} else {
				f.Account = nil
			}
		}
	case strings.HasPrefix(command, "quota ") && flag("--account-id") != "":
		field := "quota"
		if flag("--quota-scope") == "bucket" {
			field = "bucket_quota"
		}
		quota := f.Account[field].(map[string]any)
		if command == "quota set" {
			rawSize := flag("--max-size")
			size, _ := strconv.ParseInt(strings.TrimRight(rawSize, "BK"), 10, 64)
			if strings.HasSuffix(rawSize, "K") {
				size *= 1024
			}
			// Native account quota chooses the int64_t overload. Both -1 byte
			// and -1 KiB truncate to zero, so the disabled size needs -2 KiB.
			size = ((size + 1023) / 1024) * 1024
			if size < -1 {
				size = -1
			}
			objects, _ := strconv.ParseInt(flag("--max-objects"), 10, 64)
			quota["max_size"], quota["max_objects"] = size, objects
		} else {
			quota["enabled"] = command == "quota enable"
		}
		if f.UnrelatedQuota {
			f.Account["max_roles"] = 2
		}
		result = f.Account

	}
	return nativeReply(original, code, result)
}

func (f *AccountContainer) user(original, args []string, command string, flag func(string) string) (int, io.Reader, error) {
	var result any
	code := 0
	switch command {
	case "user list":
		ids := []string{}
		for id := range f.Users {
			ids = append(ids, id)
		}
		slices.Sort(ids)
		result = ids
	case "user create":
		id := flag("--uid")
		if f.Users[id] != nil {
			return nativeReply(original, 17, "existing user")
		}
		local := id
		if _, right, found := strings.Cut(id, "$"); found {
			local = right
		}
		var user map[string]any
		_ = json.Unmarshal([]byte(UserDocument(local, "SECRET-"+id, false, gwbase.Quota{MaxSizeBytes: -1, MaxObjects: -1})), &user)
		user["keys"] = []gwbase.NativeKey{{AccessKey: "ACCESS-" + id, SecretKey: "SECRET-" + id}}
		// Native CLI UserInfo::dump emits canonical user_id without separate
		// tenant/full_user_id fields; Admin Ops uses a different serializer.
		user["user_id"], user["type"], user["account_id"] = id, "rgw", ""
		if slices.Contains(args, "--account-root") {
			user["type"], user["account_id"] = "root", flag("--account-id")
		}
		user["display_name"] = flag("--display-name")
		f.Users[id] = user
		if f.OnUserCreate != nil {
			f.OnUserCreate(user)
		}
		result = user
		if f.LostUserCreate {
			code, result = 13, "PRIVATE-SECRET lost user creation response"
		}
	default:
		id := flag("--uid")
		user := f.Users[id]
		if user == nil {
			code = 2
			result = "PRIVATE-SECRET missing user"
			break
		}
		switch command {
		case "user modify":
			if f.FailModify {
				return nativeReply(original, 1, "PRIVATE-ACCESS PRIVATE-SECRET modify failed")
			}
			user["default_placement"] = flag("--placement-id")
			user["default_storage_class"] = flag("--storage-class")
			if flag("--storage-class") == "STANDARD" {
				// Native rgw_placement_rule persists STANDARD without a suffix,
				// then from_str clears the raw class on a later user info read.
				user["default_storage_class"] = ""
			}
			if flag("--tags") != "" {
				user["placement_tags"] = strings.Split(flag("--tags"), ",")
			}
			if f.OnModify != nil {
				f.OnModify(user)
			}
		case "user rm":
			delete(f.Users, id)
		case "user suspend":
			user["suspended"] = 1
		case "user enable":
			user["suspended"] = 0
		case "caps add":
			user["caps"] = []gwbase.AdminCapability{{Type: "users", Permission: "read"}}
		case "quota set", "quota enable", "quota disable":
			field := "user_quota"
			if flag("--quota-scope") == "bucket" {
				field = "bucket_quota"
			}
			quota := user[field].(map[string]any)
			if command == "quota set" {
				rawSize := flag("--max-size")
				size, _ := strconv.ParseInt(strings.TrimRight(rawSize, "BK"), 10, 64)
				if strings.HasSuffix(rawSize, "K") {
					size *= 1024
				}
				// Native set_quota_info explicitly normalizes any negative value,
				// unlike the account modify path's pre-clamp signed rounding.
				if size < 0 {
					size = -1
				} else {
					size = ((size + 1023) / 1024) * 1024
				}
				objects, _ := strconv.ParseInt(flag("--max-objects"), 10, 64)
				quota["max_size"], quota["max_objects"] = size, objects
			} else {
				quota["enabled"] = command == "quota enable"
			}
		}
		result = user
	}
	return nativeReply(original, code, result)
}
