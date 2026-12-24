package iolimit

import (
	"encoding/json"
	"errors"
	"os/exec"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestControlRejectsForeignAndMalformedSettings(t *testing.T) {
	python, err := exec.LookPath("python3")
	if err != nil {
		t.Skip("python3 unavailable")
	}
	// Execute the production parser and restore guard directly. No substitute
	// models the kernel or claims that a successful write throttles I/O.
	code := controlScript + `
baseline=dict(rbps="max",wbps="8192",riops="max",wiops="100")
applied=dict(rbps="1024",wbps="4096")
for current in (baseline,dict(baseline,**applied),dict(baseline,rbps="1024")):
 assert restore_allowed(current,baseline,applied)
assert not restore_allowed(dict(baseline,wbps="2048"),baseline,applied)
assert restore_allowed(dict(baseline,wiops="77"),baseline,applied)
assert values("", "8:0")==dict.fromkeys(KEYS,"max")
assert values("8:0 rbps=max wbps=8192 riops=max wiops=100", "8:0")==baseline
for raw in ("8:0 rbps=max", "8:0 rbps=max wbps=0 riops=max wiops=max", "8:0 rbps=max wbps=1 riops=max wiops=max rbps=2", "8:0 rbps=max wbps=1 riops=max wiops=max\n8:0 rbps=max wbps=1 riops=max wiops=max"):
 try: values(raw,"8:0")
 except ValueError: pass
 else: raise AssertionError("accepted malformed settings: "+raw)
`
	// A non-main name prevents the command-line entry point from running.
	out, err := exec.CommandContext(t.Context(), python, "-I", "-c", "exec(compile("+quotePython(code)+",'<control>','exec'),{'__name__':'test'})").CombinedOutput()
	if err != nil {
		t.Fatalf("%s: %v", out, err)
	}
}

func quotePython(s string) string {
	// JSON string literals are also Python string literals for these scripts.
	b, _ := json.Marshal(s)
	return string(b)
}

func TestParseSeparatesRefusalFromUnknown(t *testing.T) {
	if _, err := Parse([]byte(`{"refused":"changed outside the lease"}`)); !errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrEnvironmentUnavailable) {
		t.Fatalf("outside edit: %v", err)
	}
	for _, tc := range []struct {
		raw         string
		unavailable bool
	}{
		{`{"unavailable":"the target has no io.max controller"}`, true},
		{`{"error":"the target process generation changed"}`, false},
		{`{"error":"read failed","errno":5}`, false},
		{`{}`, false},
		{`not json`, false},
	} {
		_, err := Parse([]byte(tc.raw))
		if err == nil || errors.Is(err, ceph.ErrInvalidRequest) || errors.Is(err, ceph.ErrEnvironmentUnavailable) != tc.unavailable {
			t.Fatalf("%s: %v", tc.raw, err)
		}
	}
}
