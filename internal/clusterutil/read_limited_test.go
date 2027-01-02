package clusterutil

import (
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
)

func TestReadLimitedAcceptsTheLimitAndRefusesMore(t *testing.T) {
	for _, input := range []string{"", "abc", "abcd"} {
		if data, err := ReadLimited(strings.NewReader(input), 4); err != nil || string(data) != input {
			t.Errorf("%q: read %q, %v", input, data, err)
		}
	}
	reader := strings.NewReader("abcdefgh")
	data, err := ReadLimited(reader, 4)
	var limit *LimitError
	if data != nil || !errors.As(err, &limit) || limit.Limit != 4 {
		t.Errorf("over the limit: read %q, %v", data, err)
	}
	if reader.Len() != 3 {
		t.Errorf("%d bytes are left of 8, want 3: one more than the limit is read", reader.Len())
	}
}

func TestReadLimitedKeepsTheReadError(t *testing.T) {
	broken := errors.New("broken stream")
	data, err := ReadLimited(io.MultiReader(strings.NewReader("ab"), iotest.ErrReader(broken)), 4)
	if data != nil || !errors.Is(err, broken) {
		t.Errorf("read %q, %v", data, err)
	}
}
