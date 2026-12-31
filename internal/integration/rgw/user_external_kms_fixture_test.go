package rgw_test

import "testing"

func TestRGWSSES3OptionMissingRejectsUnprovenAbsence(t *testing.T) {
	if err := rgwSSES3OptionMissing([]byte(`["fsid","rgw_crypt_s3_kms_backend"]`)); err != nil {
		t.Fatal(err)
	}
	for name, names := range map[string]string{
		"no output":      ``,
		"not a list":     `{"options":[]}`,
		"null":           `null`,
		"empty":          `[]`,
		"no RGW options": `["fsid"]`,
		"option present": `["rgw_crypt_s3_kms_backend","rgw_crypt_sse_s3_backend"]`,
	} {
		if err := rgwSSES3OptionMissing([]byte(names)); err == nil {
			t.Errorf("%s passes as a missing option", name)
		}
	}
}
