package servicehook

import (
	"errors"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/hookreg"
)

// onlyLock satisfies hooks (through the embedded nil interface) and nothing
// else. Calling any method it does not define panics with a nil dereference.
type onlyLock struct {
	hooks
	locked *int
}

func (o onlyLock) Lock(*ceph.Container) { *o.locked++ }

func methodNames(t reflect.Type) []string {
	names := make([]string, 0, t.NumMethod())
	for i := range t.NumMethod() {
		names = append(names, t.Method(i).Name)
	}
	return names
}

func TestAssertedHooksHaveNoTestAccessMethod(t *testing.T) {
	for _, name := range methodNames(reflect.TypeFor[hooks]()) {
		if strings.HasPrefix(name, "Test") {
			t.Errorf("test-only method %s re-entered the asserted production interface", name)
		}
	}
}

// Invalid reaches the construction that package ceph registered: the refusal
// matches ErrInvalidRequest and keeps its cause, and one without a cause is
// still a refusal.
func TestInvalidKeepsTheKindAndTheCause(t *testing.T) {
	cause := errors.New("cause")
	if err := Invalid(cause); !errors.Is(err, ceph.ErrInvalidRequest) || !errors.Is(err, cause) {
		t.Errorf("Invalid(cause) = %#v", err)
	}
	if err := Invalid(nil); !errors.Is(err, ceph.ErrInvalidRequest) {
		t.Errorf("Invalid(nil) = %#v, want a refusal", err)
	}
}

var registrationMu sync.Mutex

func TestProductionCallDoesNotNeedTestAccess(t *testing.T) {
	registrationMu.Lock()
	defer registrationMu.Unlock()
	saved := hookreg.Service
	defer func() { hookreg.Service = saved }()

	calls := 0
	hookreg.Service = onlyLock{locked: &calls}
	Lock(nil)
	if calls != 1 {
		t.Fatalf("Lock reached the hooks %d times", calls)
	}
}

func TestRegisteredHooksSatisfyProductionContract(t *testing.T) {
	registrationMu.Lock()
	defer registrationMu.Unlock()
	if _, ok := hookreg.Service.(hooks); !ok {
		t.Error("package ceph registered hooks that do not satisfy the production contract")
	}
}
