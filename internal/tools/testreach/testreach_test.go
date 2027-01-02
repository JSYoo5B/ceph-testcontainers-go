package testreach

import (
	"maps"
	"slices"
	"testing"
)

func TestParseFollowsSubtestsAndLiterals(t *testing.T) {
	tests, err := Parse(map[string]string{"writes_test.go": testSource})
	if err != nil {
		t.Fatal(err)
	}
	keys := func(set map[string]bool) []string { return slices.Sorted(maps.Keys(set)) }
	for name, want := range map[string]struct{ subtests, literals []string }{
		"TestWrites": {
			[]string{"bridge", "host", "nested", "nested/crc", "nested/v1", "nested/v2"},
			[]string{"WRITE_RECEIPT host=%t", "bridge", "crc", "host", "nested", "v1", "v2"},
		},
		"TestNoSubtests": {},
		"TestOther":      {[]string{"foreign"}, []string{"OTHER_RECEIPT", "foreign"}},
		"TestComputed":   {nil, []string{"inner", "n%d"}},
		"TestPools": {
			[]string{"bridge", "bridge/TestCreate", "bridge/TestRemove", "host", "host/TestCreate", "host/TestRemove"},
			[]string{"CREATE_RECEIPT", "REMOVE_RECEIPT", "bridge", "host"},
		},
		"TestForeignTable": {[]string{"local"}, []string{"local"}},
		"TestShadowed":     {[]string{"outer"}, []string{"inner", "outer"}},
	} {
		test := tests[name]
		if test == nil {
			t.Errorf("%s was not found", name)
			continue
		}
		if got := keys(test.Subtests); !slices.Equal(got, want.subtests) {
			t.Errorf("%s runs subtests %q, want %q", name, got, want.subtests)
		}
		if got := keys(test.Literals); !slices.Equal(got, want.literals) {
			t.Errorf("%s reaches literals %q, want %q", name, got, want.literals)
		}
	}
	for method, want := range map[string]string{"TestCreate": "CREATE_RECEIPT", "TestRemove": "REMOVE_RECEIPT"} {
		if got := keys(tests["TestPools"].SuiteCases[method]); !slices.Equal(got, []string{want}) {
			t.Errorf("suite method %s reaches literals %q, want only %s", method, got, want)
		}
	}
	if _, err := Parse(map[string]string{"broken_test.go": "package"}); err == nil {
		t.Error("a file that does not parse was accepted")
	}
	if _, err := ParseDir(t.TempDir()); err == nil {
		t.Error("a directory without Go files was accepted")
	}
}

// testSource is a test package that uses each form the analysis follows. TestOther runs a subtest whose name no other
// test runs, and the subtests of TestComputed are below a computed name.
const testSource = `package fake

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/suite"
)

func TestWrites(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		host, name := mode.Host, mode.Name
		t.Run(name, func(t *testing.T) { writeAndReport(t, host) })
	}
	t.Run("nested", nestedCases)
}

func writeAndReport(t *testing.T, host bool) { t.Logf("WRITE_RECEIPT host=%t", host) }

func nestedCases(t *testing.T) {
	cases := []struct{ name string }{{name: "v1"}, {name: "v2"}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {})
	}
	for name := range map[string]bool{"crc": true} {
		check := func(t *testing.T) {}
		t.Run(name, check)
	}
}

func TestNoSubtests(t *testing.T) {}

func TestOther(t *testing.T) {
	t.Run("foreign", func(t *testing.T) { t.Log("OTHER_RECEIPT") })
}

func TestComputed(t *testing.T) {
	t.Run(fmt.Sprintf("n%d", 1), func(t *testing.T) { t.Run("inner", func(t *testing.T) {}) })
}

// The element type belongs to a package that the analysis does not load.
func TestForeignTable(t *testing.T) {
	label := "local"
	for _, tc := range []foreign.Case{{Name: label}} {
		t.Run(tc.Name, func(t *testing.T) {})
	}
}

// The inner name hides the one that names the subtest.
func TestShadowed(t *testing.T) {
	name := "outer"
	func() {
		name := "inner"
		_ = name
	}()
	t.Run(name, func(t *testing.T) {})
}

type poolSuite struct{ suite.Suite }

func (s *poolSuite) SetupSuite() {}
func (s *poolSuite) TestCreate() { createAndReport(s.T()) }
func (s *poolSuite) TestRemove() { s.T().Log("REMOVE_RECEIPT") }

func createAndReport(t *testing.T) { t.Log("CREATE_RECEIPT") }

type unrunSuite struct{ suite.Suite }

func (s *unrunSuite) TestUnrun() {}

func TestPools(t *testing.T) {
	for _, mode := range harness.NetworkModes(t, "host", "bridge") {
		t.Run(mode.Name, func(t *testing.T) { suite.Run(t, &poolSuite{}) })
	}
}
`
