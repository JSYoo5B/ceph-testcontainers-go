package ceph

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/moby/moby/api/types/container"
)

func TestCounterRows(t *testing.T) {
	const schema = `{"g":[{"labels":{"peer":"a"},"counters":{"n":{"type":2,"units":"bytes","description":"written"}}},{"labels":{"peer":"b"},"counters":{"lat":{"type":5},"total":{"type":6}}}]}`
	const data = `{"g":[{"labels":{"peer":"b"},"counters":{"lat":{"avgcount":0,"sum":0.000000000},"total":{"avgcount":1,"sum":18446744073709551615}}},{"labels":{"peer":"a"},"counters":{"n":0}}]}`
	rows, err := decodeCounterPair([]byte(schema), []byte(data), "g", labeledCounters)
	if err != nil {
		t.Fatal(err)
	}
	a, b := rows[1].Values["n"], rows[0].Values
	if *a.Integer != 0 || *a.Schema.Units != "bytes" || *a.Schema.Description != "written" || b["lat"].Average.Count != 0 || b["total"].Average.Sum.String() != "18446744073709551615" {
		t.Fatal(rows)
	}
	if _, ok := b["missing"]; ok {
		t.Fatal("invented field")
	}
	for _, tc := range []struct {
		from, to string
		want     error
	}{
		{`"n":0`, `"n":null`, ErrCounterMalformed},
		{`"n":0`, `"n":0,"n":1`, ErrCounterMalformed},
		{`"n":0`, `"n":0.5`, ErrCounterMalformed},
		{`"n":0`, `"other":0`, ErrCounterMalformed},
		{`"avgcount":0`, `"other":0`, ErrCounterMalformed},
		{`"peer":"a"`, `"peer":"c"`, ErrSampleChanged},
	} {
		if _, err := decodeCounterPair([]byte(schema), []byte(strings.Replace(data, tc.from, tc.to, 1)), "g", labeledCounters); !errors.Is(err, tc.want) {
			t.Errorf("%s: %v", tc.to, err)
		}
	}
	if _, err := decodeCounterPair([]byte(schema), []byte(data), "absent", labeledCounters); !errors.Is(err, ErrCounterMissing) {
		t.Fatal(err)
	}
}

func TestCounterHistogram(t *testing.T) {
	const schema = `{"osd":{"ops":{"type":26,"value_type":"integer-2d-histogram"}}}`
	const data = `{"osd":{"ops":{"axes":[{"name":"time","min":0,"scale_type":"log2","quant_size":2,"buckets":2},{"name":"bytes","min":0,"scale_type":"linear","quant_size":1,"buckets":3}],"values":[[1,0,3],[0,0,9007199254740993]]}}}`
	rows, err := decodeCounterPair([]byte(schema), []byte(data), "osd", histogramCounters)
	if err != nil {
		t.Fatal(err)
	}
	h := rows[0].Values["ops"].Histogram
	if h.Axes[0].Name != "time" || h.Values[1][2] != 9007199254740993 {
		t.Fatal(h)
	}
	for _, bad := range []string{"[0,0]", "[0,0,-1]", "[0,0,null]", "[0,0,1.1]"} {
		if _, err := decodeCounterPair([]byte(schema), []byte(strings.Replace(data, "[0,0,9007199254740993]", bad, 1)), "osd", histogramCounters); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", bad, err)
		}
	}
	if _, err := decodeCounterPair([]byte(`{"mon":{}}`), []byte(`{"mon":{}}`), "mon", histogramCounters); !errors.Is(err, ErrCounterUnsupported) {
		t.Fatal(err)
	}
}

func TestCounterRestart(t *testing.T) {
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
		ctr.state.StartedAt = "b"
		return []byte("{}"), nil
	})
	if !errors.Is(err, ErrSampleChanged) {
		t.Fatal(err)
	}
}

func TestCounterRefusesAStoppedDaemon(t *testing.T) {
	for _, state := range []container.State{{StartedAt: "a"}, {Running: true, Paused: true, StartedAt: "a"}, {Running: true}} {
		ctr := &debugLevelOSD{id: "osd", state: state}
		ran := false
		_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
			ran = true
			return []byte("{}"), nil
		})
		if !errors.Is(err, ErrInvalidRequest) || errors.Is(err, ErrSampleChanged) || ran {
			t.Errorf("%+v: ran %t, %v", state, ran, err)
		}
	}
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	_, err := collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) {
		ctr.state.Running = false
		return []byte("{}"), nil
	})
	if !errors.Is(err, ErrSampleChanged) || errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("stop during the read: %v", err)
	}
}

func TestCounterSchemaAndFailures(t *testing.T) {
	value, err := decodeCounter([]byte(`{"value_type":"integer"}`), []byte("18446744073709551615"), false)
	if err != nil || *value.Integer != ^uint64(0) || value.Schema.Type != nil || value.Schema.Description != nil || value.Schema.Units != nil {
		t.Fatalf("unreported metadata or exact integer lost: %+v %v", value, err)
	}
	for _, schema := range []string{`{"type":5,"value_type":"integer"}`, `{"type":26}`, `{"type":2,"units":123}`, `{}`} {
		if _, err := decodeCounter([]byte(schema), []byte("1"), false); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", schema, err)
		}
	}
	ctr := &debugLevelOSD{id: "osd", state: container.State{Running: true, StartedAt: "a"}}
	failure := errors.New("socket failed")
	_, err = collectCounters(t.Context(), ctr, "osd.0", "osd", false, func(context.Context, ...string) ([]byte, error) { return nil, failure })
	if !errors.Is(err, failure) {
		t.Fatal(err)
	}
}

func TestCounterGroupIsolation(t *testing.T) {
	const schema = `{"client":[{"labels":{},"counters":{"rdops":{"type":2},"rdops":{"type":2}}}],"cct" : [{"labels":{},"counters":{"total_workers":{"type":2}}}]}`
	const dump = `{"cct":[{"labels":{},"counters":{"total_workers":3}}],"client":[{"labels":{},"counters":{"rdops":0,"rdops":0}}]}`
	rows, err := decodeCounterPair([]byte(schema), []byte(dump), "cct", labeledCounters)
	if err != nil || len(rows) != 1 || *rows[0].Values["total_workers"].Integer != 3 {
		t.Fatalf("cct: %+v %v", rows, err)
	}
	if _, err := decodeCounterPair([]byte(schema), []byte(dump), "client", labeledCounters); !errors.Is(err, ErrCounterMalformed) {
		t.Fatal(err)
	}
	for _, bad := range []string{
		strings.Replace(dump, `"total_workers":3`, `"total_workers":3,"total_workers":4`, 1),
		strings.Replace(dump, `"labels":{}`, `"labels":null`, 1),
		strings.Replace(dump, `"cct":`, `"c\u0063t":[],"cct":`, 1),
		strings.Replace(dump, `"client":`, `"client":{},"client":`, 1),
		strings.Replace(dump, `"rdops":0`, `"rdops":`, 1),
		strings.Replace(dump, `"rdops":0`, `"rdops":`+strings.Repeat("[", 64)+"0"+strings.Repeat("]", 64), 1),
		dump + " {}", dump[:len(dump)-1],
	} {
		if _, err := decodeCounterPair([]byte(schema), []byte(bad), "cct", labeledCounters); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestFlatCounterGroupIsolation(t *testing.T) {
	const schema = `{"client":{"rdops":{"type":2},"rdops":{"type":2}},"cct":{"total_workers":{"type":2}}}`
	const dump = `{"client":{"rdops":0,"rdops":0},"cct":{"total_workers":3}}`
	rows, err := decodeCounterPair([]byte(schema), []byte(dump), "cct", flatCounters)
	if err != nil || len(rows) != 1 || *rows[0].Values["total_workers"].Integer != 3 {
		t.Fatalf("cct: %+v %v", rows, err)
	}
	if _, err := decodeCounterPair([]byte(schema), []byte(dump), "client", flatCounters); !errors.Is(err, ErrCounterMalformed) {
		t.Fatal(err)
	}
	bad := strings.Replace(schema, `"total_workers":`, `"total_workers":{},"total_workers":`, 1)
	if _, err := decodeCounterPair([]byte(bad), []byte(dump), "cct", flatCounters); !errors.Is(err, ErrCounterMalformed) {
		t.Fatal(err)
	}
}

func TestLegacyCounterPair(t *testing.T) {
	missing := nativeFailure("ceph", 22, nil, []byte("no valid command found"))
	for _, tc := range []struct{ daemon, group string }{
		{"mon.a", "cct"}, {"mgr.a", "cct"}, {"osd.0", "cct"}, {"mds.a", "mds_server"}, {"rgw.a", "rgw"}, {"rbd-mirror.a", "rbd_mirror"}, {"rbd-mirror.a", "rbd_mirror_snapshot"},
	} {
		t.Run(tc.daemon+"/"+tc.group, func(t *testing.T) {
			ctr := &debugLevelOSD{id: "first", state: container.State{Running: true, StartedAt: "a"}}
			var calls []string
			run := func(_ context.Context, args ...string) ([]byte, error) {
				cmd := strings.Join(args, " ")
				calls = append(calls, cmd)
				switch cmd {
				case "counter schema":
					return nil, missing
				case "perf schema":
					return []byte(`{"` + tc.group + `":{"n":{"type":2}}}`), nil
				case "perf dump":
					return []byte(`{"` + tc.group + `":{"n":9007199254740993}}`), nil
				default:
					t.Fatalf("unexpected command %s", cmd)
					return nil, nil
				}
			}
			got, err := collectCounters(t.Context(), ctr, tc.daemon, tc.group, false, run)
			if err != nil || strings.Join(calls, ",") != "counter schema,perf schema,perf dump" ||
				got.ContainerID != "first" || got.StartedAt != "a" || got.Group != tc.group || len(got.Rows) != 1 ||
				got.Rows[0].Labels == nil || len(got.Rows[0].Labels) != 0 || *got.Rows[0].Values["n"].Integer != 9007199254740993 {
				t.Fatalf("%v: %+v %v", calls, got, err)
			}
			for _, change := range []func(){func() { ctr.state.StartedAt = "b" }, func() { ctr.id = "second" }} {
				_, err = collectCounters(t.Context(), ctr, tc.daemon, tc.group, false, func(ctx context.Context, args ...string) ([]byte, error) {
					if strings.Join(args, " ") == "perf schema" {
						change()
					}
					return run(ctx, args...)
				})
				if !errors.Is(err, ErrSampleChanged) {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestLegacyMDSCounterRefusals(t *testing.T) {
	ctr := &debugLevelOSD{id: "first", state: container.State{Running: true, StartedAt: "a"}}
	missing := nativeFailure("ceph", 22, nil, []byte("no valid command found"))
	for _, tc := range []struct {
		group         string
		failure, want error
	}{
		{"mds", missing, ErrNotImplemented},
		{"mds_server", nativeFailure("ceph", 22, nil, []byte("invalid argument")), ErrNativeFailure},
		{"mds_server", nativeFailure("ceph", 1, nil, []byte("no valid command found")), ErrNativeFailure},
		{"mds_server", context.Canceled, context.Canceled},
	} {
		_, err := collectCounters(t.Context(), ctr, "mds.a", tc.group, false, func(_ context.Context, args ...string) ([]byte, error) {
			if strings.Join(args, " ") != "counter schema" {
				t.Fatalf("unexpected fallback: %v", args)
			}
			return nil, tc.failure
		})
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.group, err, tc.want)
		}
		var op *OperationError
		if tc.want == ErrNotImplemented && (!errors.As(err, &op) || op.Target != "mds.a" || op.Op != "read counters" || op.Capability != "legacy MDS counter lookup for mds" || errors.Is(err, ErrUnsupported)) {
			t.Errorf("unclassified MDS group: %v", err)
		}
	}
}

func TestLegacyCounterRefusals(t *testing.T) {
	ctr := &debugLevelOSD{id: "first", state: container.State{Running: true, StartedAt: "a"}}
	missing := nativeFailure("ceph", 22, nil, []byte("no valid command found"))
	for _, tc := range []struct {
		group   string
		failure error
		want    error
	}{
		{"rbd_mirror_snapshot_image", missing, ErrNotImplemented},
		{"rbd_mirror_journal_image", missing, ErrNotImplemented},
		{"rgw", missing, missing},
		{"rbd_mirror", nativeFailure("ceph", 22, nil, []byte("invalid argument")), ErrNativeFailure},
		{"rbd_mirror", nativeFailure("ceph", 1, nil, []byte("no valid command found")), ErrNativeFailure},
	} {
		calls := 0
		_, err := collectCounters(t.Context(), ctr, "rbd-mirror.a", tc.group, false, func(_ context.Context, args ...string) ([]byte, error) {
			calls++
			if strings.Join(args, " ") != "counter schema" {
				t.Fatalf("unexpected fallback: %v", args)
			}
			return nil, tc.failure
		})
		var op *OperationError
		if tc.want == ErrNotImplemented && (calls != 1 || errors.Is(err, ErrUnsupported) || !errors.As(err, &op) || op.Kind != tc.want ||
			op.Target != "rbd-mirror.a" || op.Version != "" || op.Op != "read counters" || op.Capability != "legacy per-image counter lookup for "+tc.group) {
			t.Fatal(err)
		}
		if !errors.Is(err, tc.want) {
			t.Errorf("%s: %v", tc.group, err)
		}
	}
	for _, bad := range []string{`{"g":{}}`, `{"g":{"n":null}}`, `{"g":{"n":1,"n":2}}`, `{"g":{"m":1}}`, `{"g":[{"labels":{},"counters":{"n":1}}]}`} {
		if _, err := decodeCounterPair([]byte(`{"g":{"n":{"type":2}}}`), []byte(bad), "g", flatCounters); !errors.Is(err, ErrCounterMalformed) {
			t.Errorf("%s: %v", bad, err)
		}
	}
}

func TestMirrorCountersWithoutCounterCommand(t *testing.T) {
	ctr := &debugLevelOSD{id: "first", state: container.State{Running: true, StartedAt: "a"}}
	missing := nativeFailure("ceph", 22, nil, []byte("no valid command found"))
	groups := []string{"cephfs_mirror", "cephfs_mirror_mirrored_filesystems", "cephfs_mirror_peers"}
	read := func(daemon, group, subcommand string, failure error) error {
		_, err := collectCounters(t.Context(), ctr, daemon, group, false, func(_ context.Context, args ...string) ([]byte, error) {
			switch got := strings.Join(args, " "); got {
			case "counter " + subcommand:
				return nil, failure
			case "counter schema":
				return []byte("{}"), nil
			default:
				t.Fatalf("unexpected command %s", got)
				return nil, nil
			}
		})
		return err
	}
	for _, group := range groups {
		err := read("cephfs-mirror.a", group, "schema", missing)
		var op *OperationError
		if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrNotImplemented) || !errors.As(err, &op) ||
			op.Op != "read counters" || op.Target != "cephfs-mirror.a" || op.Capability != "counter group "+group {
			t.Errorf("%s: %v", group, err)
		}
	}
	const peers = "cephfs_mirror_peers"
	for _, tc := range []struct {
		name, daemon, group, subcommand string
		failure                         error
	}{
		{"another EINVAL", "cephfs-mirror.a", peers, "schema", nativeFailure("ceph", 22, nil, []byte("invalid command json"))},
		{"another exit", "cephfs-mirror.a", peers, "schema", nativeFailure("ceph", 1, nil, []byte("no valid command found"))},
		{"another program", "cephfs-mirror.a", peers, "schema", nativeFailure("rbd", 22, nil, []byte("no valid command found"))},
		{"transport", "cephfs-mirror.a", peers, "schema", errors.New("no valid command found")},
		{"dump after a schema", "cephfs-mirror.a", peers, "dump", missing},
		{"group perf dump may have", "cephfs-mirror.a", "cct_other", "schema", missing},
		{"another daemon", "rbd-mirror.a", peers, "schema", missing},
	} {
		if err := read(tc.daemon, tc.group, tc.subcommand, tc.failure); !errors.Is(err, tc.failure) || errors.Is(err, ErrUnsupported) || errors.Is(err, ErrNotImplemented) {
			t.Errorf("%s: %v", tc.name, err)
		}
	}
}

func TestPerfCollectionSelection(t *testing.T) {
	const schema = `{"image":{"n":{"type":10}},"other":{}}`
	const dump = `{"image":{"n":7},"other":{}}`
	for _, tc := range []struct {
		schema, dump string
		change       func(*debugLevelOSD)
		want         error
	}{
		{schema, dump, nil, nil},
		{"{}", "{}", nil, ErrCounterMissing},
		{schema, "{}", nil, ErrSampleChanged},
		{schema, `{"image-0x1":{}}`, nil, ErrCounterMalformed},
		{`{"image-0xab-0x1":{}}`, dump, nil, ErrCounterMalformed},
		{schema, `{"image":{"n":7},"image-0xf":{}}`, nil, ErrCounterMalformed},
		{schema, dump, func(c *debugLevelOSD) { c.id = "new" }, ErrSampleChanged},
		{schema, dump, func(c *debugLevelOSD) { c.state.StartedAt = "b" }, ErrSampleChanged},
	} {
		ctr := &debugLevelOSD{id: "first", state: container.State{Running: true, StartedAt: "a"}}
		got, err := collectCounterFormat(t.Context(), ctr, "rbd-mirror.a", "image", namedCounters, func(_ context.Context, args ...string) ([]byte, error) {
			if strings.Join(args, " ") == "perf schema" {
				return []byte(tc.schema), nil
			}
			if tc.change != nil {
				tc.change(ctr)
			}
			return []byte(tc.dump), nil
		})
		if !errors.Is(err, tc.want) || err == nil && *got.Rows[0].Values["n"].Integer != 7 {
			t.Fatalf("%+v %v want %v", got, err, tc.want)
		}
	}
}
