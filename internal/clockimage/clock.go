// Package clockimage holds the clock helper file contract shared by fixture
// startup and explicit image preflight. It never starts a helper process.
package clockimage

import (
	"bytes"
	"context"
	"crypto/sha256"
	"debug/elf"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"regexp"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/containerd/errdefs"
	"github.com/testcontainers/testcontainers-go"
)

// The clock extension's contract-1 files and maximum individual file size.
const (
	InterposerPath = "/opt/ceph-testcontainers/clock/libfaketime.so.1"
	ManifestPath   = "/opt/ceph-testcontainers/clock/build.json"
	FileLimit      = 16 << 20
)

// ErrCapability means that the image's files do not meet the clock contract.
var ErrCapability = errors.New("the clock helper image does not meet its contract")

// Identity records the admitted interposer and its build manifest.
type Identity struct {
	// HelperImage is the reference given to ClockConfig.WithHelperImage.
	HelperImage string
	// SourceRepository, SourceTag, SourceCommit and SourceTree identify the
	// libfaketime source the helper built.
	SourceRepository, SourceTag, SourceCommit, SourceTree string
	// Compiler and Libc are the helper's build toolchain.
	Compiler, Libc string
	// Architecture is the machine the interposer is built for (x86_64 or
	// aarch64).
	Architecture string
	// SHA256 is the hash of the interposer, checked against the manifest.
	SHA256 string
	// Build is the libfaketime build, always "default".
	Build string
}

// manifest is build.json of contract 1 of the clock helper.
type manifest struct {
	Schema int `json:"schema"`
	Source struct {
		Repository string `json:"repository"`
		Tag        string `json:"tag"`
		Commit     string `json:"commit"`
		Tree       string `json:"tree"`
	} `json:"source"`
	Toolchain struct {
		Compiler string `json:"compiler"`
		Libc     string `json:"libc"`
	} `json:"toolchain"`
	Architecture string `json:"architecture"`
	Interposer   struct {
		Path             string  `json:"path"`
		SHA256           string  `json:"sha256"`
		Build            string  `json:"build"`
		InterceptSyscall *bool   `json:"intercept_syscall"`
		CompileFlags     *string `json:"compile_flags"`
	} `json:"interposer"`
}

var (
	gitObject     = regexp.MustCompile(`^[0-9a-f]{40}$`)
	sha256Pattern = regexp.MustCompile(`^[0-9a-f]{64}$`)
)

// machines maps the manifest architecture to the ELF machine of the
// interposer.
var machines = map[string]elf.Machine{"x86_64": elf.EM_X86_64, "aarch64": elf.EM_AARCH64}

// Validate checks the helper's manifest and interposer and
// returns their identity. Any refusal names the helper image.
func Validate(image string, manifestData, interposer []byte) (Identity, error) {
	refuse := func(format string, args ...any) (Identity, error) {
		return Identity{}, fmt.Errorf("%w: clock helper %s: %s", ErrCapability, image, fmt.Sprintf(format, args...))
	}
	var m manifest
	decoder := json.NewDecoder(bytes.NewReader(manifestData))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&m); err != nil {
		return refuse("build manifest is not one contract-1 JSON object: %v", err)
	}
	if decoder.More() {
		return refuse("build manifest holds more than one JSON value")
	}
	switch {
	case m.Schema != 1:
		return refuse("build manifest schema %d is not 1", m.Schema)
	case m.Source.Repository == "" || m.Source.Tag == "":
		return refuse("build manifest names no source repository or tag")
	case !gitObject.MatchString(m.Source.Commit) || !gitObject.MatchString(m.Source.Tree):
		return refuse("build manifest source commit and tree must be 40 lowercase hexadecimal digits")
	case m.Interposer.Path != InterposerPath:
		return refuse("build manifest names interposer %q, not %s", m.Interposer.Path, InterposerPath)
	case m.Interposer.InterceptSyscall == nil || *m.Interposer.InterceptSyscall || m.Interposer.Build != "default":
		return refuse("the interposer is not the libfaketime default build: the intercept-syscall build hangs every process that loads tcmalloc, as Ceph daemons do")
	case m.Interposer.CompileFlags == nil || *m.Interposer.CompileFlags != "":
		return refuse("the interposer was built with extra compile flags; only the upstream default flags are accepted")
	case !sha256Pattern.MatchString(m.Interposer.SHA256):
		return refuse("build manifest interposer hash is not a lowercase SHA-256")
	}
	machine, ok := machines[m.Architecture]
	if !ok {
		return refuse("build manifest architecture %q is not x86_64 or aarch64", m.Architecture)
	}
	sum := sha256.Sum256(interposer)
	if hex.EncodeToString(sum[:]) != m.Interposer.SHA256 {
		return refuse("interposer hash differs from its build manifest")
	}
	if err := checkIdentityELF(interposer, machine); err != nil {
		return refuse("interposer: %v", err)
	}
	return Identity{
		HelperImage:      image,
		SourceRepository: m.Source.Repository, SourceTag: m.Source.Tag, SourceCommit: m.Source.Commit, SourceTree: m.Source.Tree,
		Compiler: m.Toolchain.Compiler, Libc: m.Toolchain.Libc,
		Architecture: m.Architecture, SHA256: m.Interposer.SHA256, Build: m.Interposer.Build,
	}, nil
}

// checkIdentityELF requires a little-endian ELF64 shared object for
// machine that defines no syscall symbol: the intercept-syscall build exports
// one, whatever its manifest says.
func checkIdentityELF(data []byte, machine elf.Machine) error {
	file, err := elf.NewFile(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("not an ELF file: %w", err)
	}
	defer func() { _ = file.Close() }()
	switch {
	case file.Class != elf.ELFCLASS64 || file.Data != elf.ELFDATA2LSB:
		return errors.New("not a little-endian ELF64 file")
	case file.Type != elf.ET_DYN:
		return errors.New("not a shared object")
	case file.Machine != machine:
		return fmt.Errorf("built for %s, not %s", file.Machine, machine)
	}
	symbols, err := file.DynamicSymbols()
	if err != nil {
		return fmt.Errorf("read dynamic symbols: %w", err)
	}
	for _, symbol := range symbols {
		if symbol.Name == "syscall" && symbol.Section != elf.SHN_UNDEF {
			return errors.New("exports syscall, as the intercept-syscall build does")
		}
	}
	return nil
}

// Options create the helper without starting it, as fixture startup does.
// The caller adds ownership labels and owns removing the created container.
func Options() []testcontainers.ContainerCustomizer {
	return []testcontainers.ContainerCustomizer{
		testcontainers.WithEntrypoint("/clock-helper-is-not-started"),
		testcontainers.WithCmd(), testcontainers.WithNoStart(),
	}
}

// FileSource reads a file from a created helper without starting it.
//
//testdouble:dependency-port
type FileSource interface {
	CopyFileFromContainer(context.Context, string) (io.ReadCloser, error)
}

// ReadFiles copies the manifest and interposer from an unstarted helper.
// The caller retains container ownership on every return path.
func ReadFiles(ctx context.Context, ctr FileSource) (manifest, interposer []byte, err error) {
	read := func(path string) ([]byte, error) {
		r, err := ctr.CopyFileFromContainer(ctx, path)
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			if errdefs.IsNotFound(err) {
				return nil, fmt.Errorf("%w: cannot read %s: %w", ErrCapability, path, err)
			}
			return nil, err
		}
		defer func() { _ = r.Close() }()
		data, err := clusterutil.ReadLimited(r, FileLimit)
		var tooLarge *clusterutil.LimitError
		if errors.As(err, &tooLarge) {
			return nil, fmt.Errorf("%w: %s is larger than %d bytes", ErrCapability, path, FileLimit)
		}
		return data, err
	}
	if manifest, err = read(ManifestPath); err != nil {
		return nil, nil, err
	}
	if interposer, err = read(InterposerPath); err != nil {
		return nil, nil, err
	}
	return manifest, interposer, nil
}
