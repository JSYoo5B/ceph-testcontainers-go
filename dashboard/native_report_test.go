package dashboard

import "testing"

func TestStrictDashboardProbe(t *testing.T) {
	for _, input := range []string{`{}`, `{"finished":null}`, `{"Finished":true}`, `{"finished":false,"finished":true}`} {
		if _, err := decodeProbeReport([]byte(input)); err == nil {
			t.Errorf("accepted %s", input)
		}
	}
}
