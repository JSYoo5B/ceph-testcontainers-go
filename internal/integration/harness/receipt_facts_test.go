package harness

import (
	"encoding/json"
	"testing"
)

func TestReceiptFactsComeFromTheContainerAndTheDaemon(t *testing.T) {
	for out, want := range map[string]string{"Linux aarch64\n": "linux/arm64", "Linux x86_64": "linux/amd64", "Linux riscv64": "linux/riscv64", "Linux": "", "": ""} {
		if got, err := unamePlatform(out); got != want || (err == nil) != (want != "") {
			t.Errorf("uname %q: %q, %v; want %q", out, got, err, want)
		}
	}
	if got, err := daemonRelease([]byte(`{"version":"20.2.6","release":"tentacle"}`)); err != nil || got != "20.2.6" {
		t.Errorf("release %q, %v", got, err)
	}
	for _, raw := range []string{`{"version":""}`, `{}`, `not JSON`} {
		if got, err := daemonRelease([]byte(raw)); err == nil {
			t.Errorf("release %q accepted from %s", got, raw)
		}
	}
	env := map[string]string{"GITHUB_RUN_ID": "12", "GITHUB_RUN_ATTEMPT": "3"}
	if got := workflowRun(func(name string) string { return env[name] }); got != "12/3" {
		t.Errorf("run %q", got)
	}
	data, err := json.Marshal(struct {
		ReceiptFacts
		Case string `json:"case"`
	}{ReceiptFacts{Release: "20.2.6", Platform: "linux/arm64"}, "drain"})
	if err != nil || string(data) != `{"release":"20.2.6","platform":"linux/arm64","case":"drain"}` {
		t.Errorf("receipt %s, %v", data, err)
	}
}
