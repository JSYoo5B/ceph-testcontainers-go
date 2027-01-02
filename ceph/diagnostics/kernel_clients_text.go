package diagnostics

import (
	"fmt"
	"reflect"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/internal/evidence"
	"github.com/JSYoo5B/ceph-testcontainers-go/ceph/kernelclient"
)

// The enum types of a report, which are reported as they are.
var kernelEnums = map[reflect.Type]bool{
	reflect.TypeFor[KernelClientState]():       true,
	reflect.TypeFor[KernelObservationStatus](): true,
	reflect.TypeFor[kernelclient.Kind]():       true,
	reflect.TypeFor[kernelclient.Outcome]():    true,
}

// The free text fields of a report, by their struct type and field name;
// every other string is structural.
var kernelFreeText = map[reflect.Type][]string{
	reflect.TypeFor[KernelClientEvidence](): {"Name"},
	reflect.TypeFor[KernelRecordVerdict]():  {"Detail"},
	reflect.TypeFor[KernelHolder]():         {"Command"},
}

// textBudget applies the redaction and the text limit to a part of a report
// and records the fields it cut or omitted.
type textBudget struct {
	redact                func(string) string
	limit                 int
	cut, large, sensitive []string
}

func (b *textBudget) walk(v reflect.Value, path string) {
	switch v.Kind() {
	case reflect.Pointer:
		if !v.IsNil() {
			b.walk(v.Elem(), path)
		}
	case reflect.Struct:
		for i := range v.NumField() {
			field := v.Type().Field(i)
			if !field.IsExported() || kernelEnums[field.Type] {
				continue
			}
			name := strings.TrimPrefix(path+"."+field.Name, ".")
			if field.Type.Kind() == reflect.String && slices.Contains(kernelFreeText[v.Type()], field.Name) {
				b.text(v.Field(i), name)
				continue
			}
			b.walk(v.Field(i), name)
		}
	case reflect.Slice:
		for i := range v.Len() {
			b.walk(v.Index(i), fmt.Sprintf("%s[%d]", path, i))
		}
	case reflect.String:
		b.value(v, path)
	}
}

// text redacts a free text and cuts it at the limit.
func (b *textBudget) text(v reflect.Value, path string) {
	text, clipped := evidence.BoundText(b.redact(v.String()), b.limit)
	v.SetString(text)
	if clipped {
		b.cut = append(b.cut, path)
	}
}

// value keeps a structural value whole or omits it.
func (b *textBudget) value(v reflect.Value, path string) {
	switch value := v.String(); {
	case value == "":
	case b.redact(value) != value:
		v.SetString("")
		b.sensitive = append(b.sensitive, path)
	case len(value) > b.limit || !utf8.ValidString(value):
		v.SetString("")
		b.large = append(b.large, path)
	}
}

func (b *textBudget) truncated() bool { return len(b.cut)+len(b.large) > 0 }

// note names the cut and omitted fields, empty when there are none.
func (b *textBudget) note() string {
	var parts []string
	for _, part := range []struct {
		what   string
		fields []string
	}{
		{"cut at MaxOutputBytes", b.cut},
		{"omitted, longer than MaxOutputBytes", b.large},
		{"omitted, they hold redacted values", b.sensitive},
	} {
		if len(part.fields) > 0 {
			parts = append(parts, part.what+": "+strings.Join(part.fields, ", "))
		}
	}
	return strings.Join(parts, "; ")
}
