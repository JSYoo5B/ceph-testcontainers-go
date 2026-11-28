package naming

import "github.com/google/uuid"

// UUIDRule is how one site reads a UUID that a native reply, a recorded
// identity or a caller supplies. The sites differ on purpose, so each names
// its rule instead of restating the parse.
type UUIDRule struct {
	// AnySpelling admits every spelling uuid.Parse accepts: upper case,
	// braces, a urn:uuid: prefix and the form without hyphens. Otherwise
	// only the canonical lower-case hyphenated form is admitted.
	AnySpelling bool
	// AdmitNil admits the nil UUID.
	AdmitNil bool
}

var (
	// CanonicalUUID admits only the canonical form of a non-nil UUID. It is
	// the rule for a cluster FSID that the fixture pins or compares as text.
	CanonicalUUID = UUIDRule{}
	// CanonicalOrNilUUID admits the canonical form of any UUID, nil included.
	CanonicalOrNilUUID = UUIDRule{AdmitNil: true}
	// AnyNonNilUUID admits any spelling of a non-nil UUID; equal identities
	// compare equal through the parsed value.
	AnyNonNilUUID = UUIDRule{AnySpelling: true}
)

// ParseUUID parses s and reports whether rule admits it.
func ParseUUID(s string, rule UUIDRule) (uuid.UUID, bool) {
	parsed, err := uuid.Parse(s)
	if err != nil || (!rule.AnySpelling && parsed.String() != s) || (!rule.AdmitNil && parsed == uuid.Nil) {
		return uuid.Nil, false
	}
	return parsed, true
}

// ValidUUID reports whether rule admits s.
func ValidUUID(s string, rule UUIDRule) bool {
	_, ok := ParseUUID(s, rule)
	return ok
}
