package cpulimit

import (
	"errors"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
)

func TestParse(t *testing.T) {
	const (
		own  = "0::/\n0::/\n"
		stat = "nr_periods 1\nnr_throttled 0\nthrottled_usec 0\n"
	)
	for name, test := range map[string]struct {
		data string
		max  Max
		stat Stat
	}{
		"quota":      {own + "25000 100000\n" + stat, Max{Quota: 25_000, Period: 100_000}, Stat{Periods: 1}},
		"unlimited":  {own + "max 100000\n" + stat, Max{Unlimited: true, Period: 100_000}, Stat{Periods: 1}},
		"statistics": {own + "max 100000\nusage_usec 9\nnr_periods 5\nnr_throttled 2\nthrottled_usec 70\n", Max{Unlimited: true, Period: 100_000}, Stat{Periods: 5, Throttled: 2, ThrottledUsec: 70}},
	} {
		if max, stat, err := Parse([]byte(test.data)); err != nil || max != test.max || stat != test.stat {
			t.Errorf("%s: %s %+v %v", name, max, stat, err)
		}
	}
	// environment marks a target whose files cannot answer, rather than files
	// that are malformed.
	for name, test := range map[string]struct {
		data        string
		environment bool
	}{
		"empty":             {"", false},
		"truncated":         {own + "max 100000", false},
		"cgroup v1":         {"12:cpu,cpuacct:/\n0::/\nmax 100000\n" + stat, true},
		"other cgroup":      {"0::/\n0::/child\nmax 100000\n" + stat, true},
		"no period":         {own + "max\n" + stat, false},
		"zero period":       {own + "max 0\n" + stat, false},
		"zero quota":        {own + "0 100000\n" + stat, false},
		"no stat keys":      {own + "max 100000\nusage_usec 1\n", true},
		"duplicate":         {own + "max 100000\n" + stat + "nr_periods 2\n", false},
		"negative":          {own + "max 100000\nnr_periods -1\nnr_throttled 0\nthrottled_usec 0\n", false},
		"stat without text": {own + "max 100000\nnr_periods\n", false},
	} {
		max, stat, err := Parse([]byte(test.data))
		if err == nil || max != (Max{}) || stat != (Stat{}) {
			t.Errorf("%s accepted: %s %+v", name, max, stat)
		}
		if got := errors.Is(err, ceph.ErrEnvironmentUnavailable); got != test.environment {
			t.Errorf("%s: environment error = %t, want %t: %v", name, got, test.environment, err)
		}
	}
}
