// Package cephconf reads and rewrites the text of a native ceph.conf: the
// fixture's bootstrap configuration and the copies in its containers. It
// holds the two comment rules, the key normaliser, the strict line scanner
// that finds the global mon_host and fsid entries, and the edits built on it.
// It knows nothing about a cluster.
package cephconf

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"unicode/utf8"

	"github.com/testcontainers/testcontainers-go"

	"github.com/JSYoo5B/ceph-testcontainers-go/internal/clusterutil"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/naming"
)

// MaxBytes bounds a configuration that the scanner accepts.
const MaxBytes = 1 << 20

// Path is the configuration file of every fixture container.
const Path = "/etc/ceph/ceph.conf"

// NormalizeKey applies Ceph's equivalence of spaces, dashes and underscores
// in option names.
func NormalizeKey(key string) string {
	return strings.Join(strings.Fields(strings.NewReplacer("_", " ", "-", " ").Replace(key)), "_")
}

// NativeComment finds the first unescaped # or ; of line. It ignores quotes,
// as ceph-conf does, so it is the rule for reading what a user wrote.
func NativeComment(line string) (int, error) {
	escaped := false
	for index := range len(line) {
		switch {
		case escaped:
			escaped = false
		case line[index] == '\\':
			escaped = true
		case line[index] == '#' || line[index] == ';':
			return index, nil
		}
	}
	if escaped {
		return -1, errors.New("line continuations are not supported")
	}
	return -1, nil
}

// QuotedComment finds the first unescaped # or ; outside quotes and refuses
// an unterminated quote or a trailing escape. The rewriters use it: a line
// whose comment start depends on whether quotes count is ambiguous, and
// WithConfigFile refuses a user entry where NativeComment and QuotedComment
// disagree, so every entry the fixture rewrites reads the same under both.
func QuotedComment(line string) (int, error) {
	var quoted byte
	escaped := false
	for index := range len(line) {
		char := line[index]
		if escaped {
			escaped = false
			continue
		}
		if char == '\\' {
			escaped = true
			continue
		}
		if quoted != 0 {
			if char == quoted {
				quoted = 0
			}
			continue
		}
		switch char {
		case '\'', '"':
			quoted = char
		case '#', ';':
			return index, nil
		}
	}
	if quoted != 0 || escaped {
		return -1, errors.New("ambiguous configuration quoting or continuation")
	}
	return -1, nil
}

// line is one configuration line: its text without the line ending, the part
// before any comment, that part trimmed, and the ending.
type line struct {
	text, content, trimmed, ending string
}

func splitLine(original string) (line, error) {
	text := strings.TrimSuffix(strings.TrimSuffix(original, "\n"), "\r")
	comment, err := QuotedComment(text)
	if err != nil {
		return line{}, err
	}
	content := text
	if comment >= 0 {
		content = text[:comment]
	}
	return line{text: text, content: content, trimmed: strings.TrimSpace(content), ending: original[len(text):]}, nil
}

// withValue is the line with its value replaced by value, keeping the key,
// the blanks around the value, any comment and the line ending.
func (l line) withValue(value string) string {
	start := strings.IndexByte(l.text, '=') + 1
	for start < len(l.text) && (l.text[start] == ' ' || l.text[start] == '\t') {
		start++
	}
	end := len(l.content)
	for end > start && (l.text[end-1] == ' ' || l.text[end-1] == '\t') {
		end--
	}
	return l.text[:start] + value + l.text[end:] + l.ending
}

// entry is one key = value line of a scanned configuration.
type entry struct {
	index  int
	global bool
	// key is the normalised key; rawKey is the key as written, trimmed.
	key, rawKey string
	value       string
}

// file is a configuration that passed the strict scan.
type file struct {
	lines   []line
	entries []entry
	// header is the index of the global section header, or -1.
	header int
}

// scan reads config line by line and refuses any line whose meaning would be
// ambiguous to Ceph's parser: a malformed or repeated global section, an
// entry outside a section, an include, a continuation, unbalanced quoting,
// and a repeated global mon_host. It also refuses oversized, non-UTF-8 and
// NUL-containing input.
func scan(config []byte) (file, error) {
	if len(config) > MaxBytes || !utf8.Valid(config) || bytes.IndexByte(config, 0) >= 0 {
		return file{}, errors.New("invalid or oversized monitor bootstrap configuration")
	}
	f := file{header: -1}
	section, global, hosts := false, false, 0
	for index, original := range strings.SplitAfter(string(config), "\n") {
		l, err := splitLine(original)
		if err != nil {
			return file{}, err
		}
		f.lines = append(f.lines, l)
		switch {
		case l.trimmed == "":
			continue
		case strings.HasPrefix(l.trimmed, "["):
			name, err := sectionName(l.trimmed)
			if err != nil {
				return file{}, err
			}
			section, global = true, name == "global"
			if global {
				if f.header >= 0 {
					return file{}, errors.New("duplicate global configuration section")
				}
				f.header = index
			}
			continue
		}
		rawKey, value, hasValue := strings.Cut(l.content, "=")
		if !section || !hasValue || strings.TrimSpace(rawKey) == "" || strings.HasPrefix(l.trimmed, "!") || strings.HasSuffix(l.trimmed, "\\") {
			return file{}, errors.New("ambiguous configuration entry or include/continuation")
		}
		key := NormalizeKey(rawKey)
		if key == "include" || key == "includedir" {
			return file{}, errors.New("configuration include cannot be refreshed unambiguously")
		}
		if global && key == "mon_host" {
			hosts++
			if hosts != 1 {
				return file{}, errors.New("duplicate global mon_host configuration")
			}
		}
		f.entries = append(f.entries, entry{index: index, global: global, key: key, rawKey: strings.TrimSpace(rawKey), value: strings.TrimSpace(value)})
	}
	return f, nil
}

func sectionName(header string) (string, error) {
	if !strings.HasSuffix(header, "]") || strings.Count(header, "[") != 1 || strings.Count(header, "]") != 1 {
		return "", errors.New("ambiguous configuration section")
	}
	name := strings.TrimSpace(header[1 : len(header)-1])
	if name == "" {
		return "", errors.New("ambiguous configuration section")
	}
	return name, nil
}

// monitorHost is the index of the one global mon_host line.
func (f file) monitorHost() (int, error) {
	host := -1
	for _, e := range f.entries {
		if e.global && e.key == "mon_host" {
			host = e.index
		}
	}
	if f.header < 0 || host < 0 {
		return -1, errors.New("configuration needs exactly one explicit global mon_host entry")
	}
	return host, nil
}

// fsid is the value of the one fsid entry, which must be global, unquoted
// and a canonical, non-nil UUID. The key is matched as written: Ceph does not
// fold a spelling such as "fs id" into fsid.
func (f file) fsid() (string, error) {
	var fsid string
	count := 0
	for _, e := range f.entries {
		if e.rawKey != "fsid" {
			continue
		}
		count++
		if !e.global || count != 1 {
			return "", errors.New("client configuration has an ambiguous cluster FSID")
		}
		value := e.value
		if len(value) >= 2 && (value[0] == '\'' || value[0] == '"') && value[len(value)-1] == value[0] {
			value = value[1 : len(value)-1]
		}
		if !naming.ValidUUID(value, naming.CanonicalUUID) {
			return "", errors.New("client configuration has an invalid cluster FSID")
		}
		fsid = value
	}
	if count != 1 {
		return "", errors.New("client configuration needs exactly one explicit global FSID")
	}
	return fsid, nil
}

func (f file) render() []byte {
	var out strings.Builder
	for _, l := range f.lines {
		out.WriteString(l.text + l.ending)
	}
	return []byte(out.String())
}

// Scan is what the strict scan reports about a configuration that has one
// global section with one mon_host entry: that entry's value and the cluster
// FSID, or the reason the FSID is unusable.
type Scan struct {
	MonitorHost string
	FSID        string
	FSIDErr     error
}

// Read scans config and reports its global mon_host and fsid. It refuses
// what ReplaceGlobalMonitorHost refuses; an unusable FSID is reported in
// FSIDErr, not as the error.
func Read(config []byte) (Scan, error) {
	f, err := scan(config)
	if err != nil {
		return Scan{}, err
	}
	host, err := f.monitorHost()
	if err != nil {
		return Scan{}, err
	}
	result := Scan{MonitorHost: strings.TrimSpace(f.lines[host].content[strings.IndexByte(f.lines[host].content, '=')+1:])}
	result.FSID, result.FSIDErr = f.fsid()
	return result, nil
}

// ClusterFSID returns the cluster FSID of config. It refuses what Read
// refuses and an FSID entry that is not the one canonical, non-nil global
// UUID.
func ClusterFSID(config []byte) (string, error) {
	result, err := Read(config)
	if err != nil {
		return "", err
	}
	return result.FSID, result.FSIDErr
}

// ReplaceGlobalMonitorHost sets the value of the one global mon_host entry
// to addresses, keeping the key spelling, blanks, comments and every other
// line. Ambiguous sections, duplicates, includes, continuations and
// malformed quoted values are refused without rewriting.
func ReplaceGlobalMonitorHost(config []byte, addresses string) ([]byte, error) {
	if strings.TrimSpace(addresses) == "" || strings.ContainsAny(addresses, "\r\n\x00#;") {
		return nil, errors.New("invalid or oversized monitor bootstrap configuration")
	}
	f, err := scan(config)
	if err != nil {
		return nil, err
	}
	host, err := f.monitorHost()
	if err != nil {
		return nil, err
	}
	rendered := f.lines[host].withValue(addresses)
	f.lines[host] = line{text: strings.TrimSuffix(rendered, f.lines[host].ending), ending: f.lines[host].ending}
	return f.render(), nil
}

// SetGlobal removes every global entry whose normalised key is key's and
// writes "key = value" right after the global section header.
func SetGlobal(config []byte, key, value string) ([]byte, error) {
	f, err := withoutGlobal(config, key)
	if err != nil {
		return nil, err
	}
	header := f.lines[f.header]
	if header.ending == "" {
		header.ending = "\n"
		f.lines[f.header] = header
	}
	f.lines = append(f.lines[:f.header+1], append([]line{{text: key + " = " + value, ending: "\n"}}, f.lines[f.header+1:]...)...)
	return f.render(), nil
}

// DeleteGlobal removes every global entry whose normalised key is key's.
func DeleteGlobal(config []byte, key string) ([]byte, error) {
	f, err := withoutGlobal(config, key)
	if err != nil {
		return nil, err
	}
	return f.render(), nil
}

func withoutGlobal(config []byte, key string) (file, error) {
	f, err := scan(config)
	if err != nil {
		return file{}, err
	}
	if f.header < 0 {
		return file{}, errors.New("configuration has no global section")
	}
	key = NormalizeKey(key)
	drop := make(map[int]bool)
	for _, e := range f.entries {
		if e.global && e.key == key {
			drop[e.index] = true
		}
	}
	kept := f.lines[:0:0]
	header := f.header
	for index, l := range f.lines {
		if drop[index] {
			continue
		}
		if index == f.header {
			header = len(kept)
		}
		kept = append(kept, l)
	}
	f.lines, f.header, f.entries = kept, header, nil
	return f, nil
}

// WithSectionValues returns config with lines added at the start of
// section, or with a new section at the end when config has none. The keys
// must not already be set in that section.
func WithSectionValues(config []byte, section string, lines []string) []byte {
	if len(lines) == 0 {
		return bytes.Clone(config)
	}
	block := strings.Join(lines, "\n") + "\n"
	header := "[" + section + "]"
	var out bytes.Buffer
	inserted := false
	for _, line := range bytes.SplitAfter(config, []byte("\n")) {
		out.Write(line)
		if !inserted && strings.TrimSpace(string(line)) == header {
			if !bytes.HasSuffix(line, []byte("\n")) {
				out.WriteByte('\n')
			}
			out.WriteString(block)
			inserted = true
		}
	}
	if !inserted {
		if out.Len() > 0 && !bytes.HasSuffix(out.Bytes(), []byte("\n")) {
			out.WriteByte('\n')
		}
		out.WriteString(header + "\n" + block)
	}
	return out.Bytes()
}

// AppendSection returns a copy of config followed by a new section that
// holds lines.
func AppendSection(config []byte, section string, lines ...string) []byte {
	out := bytes.Clone(config)
	out = append(out, "\n["+section+"]\n"...)
	for _, l := range lines {
		out = append(out, l+"\n"...)
	}
	return out
}

// CopyMonitorHost rewrites the global mon_host of ctr's configuration to
// addresses through Docker's archive API, which also works on a stopped
// container. With a non-empty expectedFSID the file must belong to that
// cluster. An unchanged file is not written back.
func CopyMonitorHost(ctx context.Context, ctr testcontainers.Container, addresses, expectedFSID string) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	reader, err := ctr.CopyFileFromContainer(ctx, Path)
	if err != nil {
		return err
	}
	config, readErr := clusterutil.ReadLimited(reader, MaxBytes)
	if err := errors.Join(readErr, reader.Close()); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if expectedFSID != "" {
		fsid, err := ClusterFSID(config)
		if err != nil {
			return err
		}
		if fsid != expectedFSID {
			return errors.New("client configuration belongs to another Ceph cluster")
		}
	}
	updated, err := ReplaceGlobalMonitorHost(config, addresses)
	if err != nil {
		return err
	}
	if bytes.Equal(config, updated) {
		return nil
	}
	return ctr.CopyToContainer(ctx, updated, Path, 0o644)
}
