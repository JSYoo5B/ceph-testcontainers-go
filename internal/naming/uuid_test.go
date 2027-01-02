package naming

import (
	"strings"
	"testing"

	"github.com/google/uuid"
)

// TestUUIDRules runs every accepted spelling of a UUID, the nil UUID and
// values that are no UUID through the three rules.
func TestUUIDRules(t *testing.T) {
	const valid = "6f1b2c50-8b39-4c39-a0b1-6d4f55e1a3c2"
	for _, c := range []struct {
		input                                string
		canonical, canonicalOrNil, anyNonNil bool
	}{
		{valid, true, true, true},
		{strings.ToUpper(valid), false, false, true},
		{"{" + valid + "}", false, false, true},
		{"urn:uuid:" + valid, false, false, true},
		{strings.ReplaceAll(valid, "-", ""), false, false, true},
		{uuid.Nil.String(), false, true, false},
		{"", false, false, false},
		{"not-a-uuid", false, false, false},
		{valid + " ", false, false, false},
	} {
		for _, rule := range []struct {
			name string
			rule UUIDRule
			want bool
		}{
			{"CanonicalUUID", CanonicalUUID, c.canonical},
			{"CanonicalOrNilUUID", CanonicalOrNilUUID, c.canonicalOrNil},
			{"AnyNonNilUUID", AnyNonNilUUID, c.anyNonNil},
		} {
			parsed, ok := ParseUUID(c.input, rule.rule)
			if ok != rule.want || ValidUUID(c.input, rule.rule) != rule.want {
				t.Errorf("%s: %q admitted = %v, want %v", rule.name, c.input, ok, rule.want)
			}
			if ok && parsed != uuid.MustParse(c.input) {
				t.Errorf("%s: %q parsed as %s", rule.name, c.input, parsed)
			}
			if !ok && parsed != uuid.Nil {
				t.Errorf("%s: a refused %q returned %s", rule.name, c.input, parsed)
			}
		}
	}
}
