package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"runtime"
	"strings"
)

// engineVersion is the pinned Gremlins release.
const engineVersion = "0.7.0"

// engineArchives holds the SHA-256 of each supported platform's release
// archive, gremlins_<version>_<os>_<arch>.tar.gz, from the release's
// checksums.txt. Change the version and every sum together, and repeat the
// calibration in docs/contributing/testing.md.
var engineArchives = map[string]string{
	"darwin/amd64": "ef057b4e62c05ce3c3deebb9568506de18d5139057f6732ed749613110f9a8c6",
	"darwin/arm64": "38b70286ad1c6aa7eaeac71c3c874f989bced701bc5258b2ee5a9e8779e43a5a",
	"linux/amd64":  "fea655ddc0719109637698dae8bdca4b7d286e6d3975d7db8666fac2a2664686",
	"linux/arm64":  "4aa8b314bee05faba5eabd237d4f2989e3da168a4f1d21f479b01c9fea7df169",
}

// maxArchive bounds the download and every extracted file.
const maxArchive = 64 << 20

// Engine describes the engine binary a run used.
type Engine struct {
	Name    string `json:"name"`
	Version string `json:"version"`
	Archive string `json:"archive"`
	SHA256  string `json:"sha256"`
	path    string
}

func archiveName(platform string) string {
	return fmt.Sprintf("gremlins_%s_%s.tar.gz", engineVersion, strings.ReplaceAll(platform, "/", "_"))
}

// obtainEngine reads the archive from local, or downloads it, verifies its
// SHA-256, extracts the binary into dir and checks the version it reports.
func obtainEngine(ctx context.Context, dir, local string) (Engine, error) {
	platform := runtime.GOOS + "/" + runtime.GOARCH
	sum, ok := engineArchives[platform]
	if !ok {
		return Engine{}, fmt.Errorf("no pinned Gremlins archive for %s", platform)
	}
	name := archiveName(platform)
	var data []byte
	var err error
	if local != "" {
		data, err = readBounded(local)
	} else {
		data, err = download(ctx, "https://github.com/go-gremlins/gremlins/releases/download/v"+engineVersion+"/"+name)
	}
	if err != nil {
		return Engine{}, err
	}
	path, err := extractEngine(data, sum, dir)
	if err != nil {
		return Engine{}, fmt.Errorf("%s: %w", name, err)
	}
	out, err := exec.CommandContext(ctx, path, "--version").Output()
	if err != nil {
		return Engine{}, fmt.Errorf("gremlins --version: %w", err)
	}
	if !strings.HasPrefix(strings.TrimSpace(string(out)), "gremlins version "+engineVersion+" ") {
		return Engine{}, fmt.Errorf("gremlins --version printed %q, want version %s", strings.TrimSpace(string(out)), engineVersion)
	}
	return Engine{Name: "gremlins", Version: "v" + engineVersion, Archive: name, SHA256: sum, path: path}, nil
}

func readBounded(path string) ([]byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() { _ = f.Close() }()
	return readLimited(f)
}

func readLimited(r io.Reader) ([]byte, error) {
	data, err := io.ReadAll(io.LimitReader(r, maxArchive+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxArchive {
		return nil, fmt.Errorf("larger than %d bytes", maxArchive)
	}
	return data, nil
}

func download(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("GET %s: %s", url, resp.Status)
	}
	return readLimited(resp.Body)
}

// extractEngine checks that data has the SHA-256 want and writes the archive's
// gremlins binary to dir.
func extractEngine(data []byte, want, dir string) (string, error) {
	got := sha256.Sum256(data)
	if hex.EncodeToString(got[:]) != want {
		return "", fmt.Errorf("SHA-256 %x, want %s", got, want)
	}
	gz, err := gzip.NewReader(bytes.NewReader(data))
	if err != nil {
		return "", err
	}
	tr := tar.NewReader(gz)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			return "", errors.New("archive has no gremlins binary")
		}
		if err != nil {
			return "", err
		}
		if hdr.Typeflag != tar.TypeReg || hdr.Name != "gremlins" {
			continue
		}
		bin, err := readLimited(tr)
		if err != nil {
			return "", err
		}
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return "", err
		}
		path := filepath.Join(dir, "gremlins")
		if err := os.WriteFile(path, bin, 0o755); err != nil {
			return "", err
		}
		return path, nil
	}
}

// engineArgs are the arguments of one Gremlins run of target, with every
// operator but conditional negation disabled and no threshold.
func engineArgs(o options, dryRun bool, excluded []string, output string) []string {
	args := []string{
		"unleash",
		fmt.Sprintf("--dry-run=%t", dryRun),
		"--workers", fmt.Sprint(o.workers),
		"--test-cpu", fmt.Sprint(o.testCPU),
		"--timeout-coefficient", fmt.Sprint(o.coefficient),
		"--timeout-min", o.timeoutMin.String(),
		"--threshold-efficacy", "0",
		"--threshold-mcover", "0",
		"--conditionals-negation=true",
	}
	for _, op := range []string{
		"arithmetic-base", "conditionals-boundary", "increment-decrement", "invert-assignments",
		"invert-bitwise", "invert-bwassign", "invert-logical", "invert-loopctrl", "invert-negatives",
		"remove-self-assignments",
	} {
		args = append(args, "--"+op+"=false")
	}
	// Gremlins matches exclusions against slash-separated paths relative to
	// the target.
	for _, rel := range excluded {
		args = append(args, "--exclude-files", "^"+regexp.QuoteMeta(rel)+"$")
	}
	return append(args, "--output", output, "./"+o.target)
}
