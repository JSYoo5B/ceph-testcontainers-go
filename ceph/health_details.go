package ceph

import (
	"errors"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// HealthSnapshot is one MON health observation. Status reflects the worst
// unmuted check; HEALTH_OK can therefore include muted warnings or errors.
// Checks retain native, case-sensitive codes, including unknown future codes.
type HealthSnapshot struct {
	FSID, Status string
	Checks       map[string]HealthCheck
	Mutes        []HealthMute
}

// HealthCheck reports the native summary count and detail messages. Count is
// signed and need not equal the number of details, which Ceph may truncate.
type HealthCheck struct {
	Severity, Summary string
	Count             int64
	Details           []string
	Muted             bool
}

// HealthMute is a native stored mute, which can outlive its current check.
// ExpiresAt is empty for no TTL, otherwise the original Ceph timestamp:
// YYYY-MM-DDTHH:MM:SS.ffffff+HHMM (or -HHMM), or seconds.ffffff for an early
// epoch below 315360000 seconds. Expiry is not compared with the caller's clock;
// an expired or cleared nonsticky mute can remain visible before the MON tick.
type HealthMute struct {
	Code, Summary, ExpiresAt string
	Count                    int64
	Sticky                   bool
}

func decodeHealthDetails(data []byte, fsid string) (HealthSnapshot, error) {
	var native struct {
		Status *string `json:"status"`
		Checks *map[string]struct {
			Severity *string `json:"severity"`
			Summary  *struct {
				Message *string `json:"message"`
				Count   *int64  `json:"count"`
			} `json:"summary"`
			Detail *[]struct {
				Message *string `json:"message"`
			} `json:"detail"`
			Muted *bool `json:"muted"`
		} `json:"checks"`
		Mutes *[]struct {
			Code    *string `json:"code"`
			Summary *string `json:"summary"`
			Count   *int64  `json:"count"`
			Sticky  *bool   `json:"sticky"`
			TTL     *string `json:"ttl"`
		} `json:"mutes"`
	}
	failure := func() (HealthSnapshot, error) {
		return HealthSnapshot{}, errors.New("incomplete or invalid native health details")
	}
	if err := decodeNativeReport(data, &native); err != nil || native.Status == nil || native.Checks == nil || native.Mutes == nil {
		return failure()
	}
	if _, valid := healthDetailsSeverity(*native.Status); !valid {
		return failure()
	}
	result := HealthSnapshot{FSID: fsid, Status: *native.Status,
		Checks: make(map[string]HealthCheck, len(*native.Checks)), Mutes: make([]HealthMute, 0, len(*native.Mutes))}
	mutedCodes := make(map[string]bool, len(*native.Mutes))
	for _, mute := range *native.Mutes {
		if mute.Code == nil || *mute.Code == "" || mute.Summary == nil || mute.Count == nil || mute.Sticky == nil || mutedCodes[*mute.Code] {
			return failure()
		}
		expires := ""
		if mute.TTL != nil {
			if !healthDetailsExpiry(*mute.TTL) {
				return failure()
			}
			expires = *mute.TTL
		}
		mutedCodes[*mute.Code] = true
		result.Mutes = append(result.Mutes, HealthMute{Code: *mute.Code, Summary: *mute.Summary,
			Count: *mute.Count, Sticky: *mute.Sticky, ExpiresAt: expires})
	}
	worst := 0
	for code, check := range *native.Checks {
		if code == "" || check.Severity == nil || check.Summary == nil || check.Summary.Message == nil || check.Summary.Count == nil || check.Detail == nil || check.Muted == nil {
			return failure()
		}
		severity, valid := healthDetailsSeverity(*check.Severity)
		if !valid || *check.Muted != mutedCodes[code] {
			return failure()
		}
		if !*check.Muted {
			worst = max(worst, severity)
		}
		details := make([]string, 0, len(*check.Detail))
		for _, detail := range *check.Detail {
			if detail.Message == nil {
				return failure()
			}
			details = append(details, *detail.Message)
		}
		result.Checks[code] = HealthCheck{Severity: *check.Severity, Summary: *check.Summary.Message,
			Count: *check.Summary.Count, Details: details, Muted: *check.Muted}
	}
	status, _ := healthDetailsSeverity(result.Status)
	if status != worst {
		return failure()
	}
	return result, nil
}

func healthDetailsSeverity(value string) (int, bool) {
	switch value {
	case "HEALTH_OK":
		return 0, true
	case "HEALTH_WARN":
		return 1, true
	case "HEALTH_ERR":
		return 2, true
	default:
		return 0, false
	}
}

var healthDetailsAbsoluteExpiry = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{6}[+-][0-9]{4}$`)
var healthDetailsEarlyExpiry = regexp.MustCompile(`^(0|[1-9][0-9]{0,8})\.[0-9]{6}$`)

func healthDetailsExpiry(value string) bool {
	if healthDetailsEarlyExpiry.MatchString(value) {
		seconds, err := strconv.ParseUint(strings.SplitN(value, ".", 2)[0], 10, 32)
		return err == nil && seconds < 315360000
	}
	if !healthDetailsAbsoluteExpiry.MatchString(value) {
		return false
	}
	// Go permits a numeric offset of exactly 24 hours; native %z does not
	// emit an hour/minute outside the ordinary clock range.
	hours, _ := strconv.Atoi(value[len(value)-4 : len(value)-2])
	minutes, _ := strconv.Atoi(value[len(value)-2:])
	if hours > 23 || minutes > 59 {
		return false
	}
	_, err := time.Parse("2006-01-02T15:04:05.000000-0700", value)
	return err == nil
}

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
