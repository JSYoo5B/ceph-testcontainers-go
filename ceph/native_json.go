package ceph

import (
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// decodeNativeReport bounds reports with a fixed size budget. Like
// decodeInventory it refuses duplicate fields, keys that match a known
// field only when case is ignored, nulls of known fields and trailing
// documents, none of which may silently change an assertion's native identity
// or value; unrelated unknown fields are allowed. Map keys, such as health
// codes, are case-sensitive and their values get the full nested validation.
func decodeNativeReport(data []byte, value any) error {
	if len(data) > 4<<20 {
		return strictjson.ErrSize
	}
	return decodeInventory(data, value)
}

// decodeInventory applies the same wire rules to variable-size inventories.
// Their size grows with the number of PGs, pools or OSDs.
func decodeInventory(data []byte, value any) error {
	return strictjson.Decode(data, value, strictjson.Options{RejectNull: true})
}
