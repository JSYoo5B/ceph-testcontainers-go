package dashboard

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"

	"github.com/JSYoo5B/ceph-testcontainers-go/ceph"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/servicehook"
	"github.com/JSYoo5B/ceph-testcontainers-go/internal/strictjson"
)

// createAccount creates the owned account; an existing one is refused.
func (s *state) createAccount(ctx context.Context, write inputCommand) error {
	if _, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-show", s.username); err == nil {
		return &ceph.OperationError{Kind: ceph.ErrInvalidRequest, Op: "create dashboard account", Err: fmt.Errorf("dashboard account %s already exists", s.username)}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	// Both creation and its readback can lose their reply. The display name
	// binds cleanup to this creation attempt even then.
	s.accountMarker = "tc-dashboard-" + rand.Text()
	if err := write(ctx, s.cluster, "create dashboard account", []byte(s.password), "dashboard", "ac-user-create", s.username, "-i", "-", s.role, s.accountMarker); err != nil {
		return s.accountCreate.track(err)
	}
	return s.checkAccount(ctx)
}

// Credentials returns the owned account's login name and password for the SUT.
// Keep its display name unchanged. Restore uses it as the ownership marker.
//
//purpose:handoff
func (d *Dashboard) Credentials() (username, password string) {
	if d == nil || d.state == nil {
		return "", ""
	}
	return d.username, d.password
}

// checkAccount verifies the creation marker in the native account. The
// full account record contains a password hash and must stay out of errors.
func (s *state) checkAccount(ctx context.Context) error {
	data, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-show", s.username)
	if err != nil {
		return err
	}
	var account struct {
		Username string `json:"username"`
		Name     string `json:"name"`
	}
	if err := strictjson.Decode(data, &account, strictjson.Options{RejectNull: true}); err != nil {
		return errors.New("decode dashboard account")
	}
	if account.Username != s.username || s.accountMarker == "" || account.Name != s.accountMarker {
		return servicehook.Invalid(fmt.Errorf("dashboard account %s does not carry its creation marker", s.username))
	}
	return nil
}

func (s *state) deleteAccount(ctx context.Context) error {
	if err := s.accountCreate.settle(ctx); err != nil {
		return err
	}
	if err := s.checkAccount(ctx); errors.Is(err, fs.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if _, err := s.cluster.Ceph(ctx, "dashboard", "ac-user-delete", s.username); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("delete dashboard account %s: %w", s.username, err)
	}
	return nil
}

// passwordAlphabets avoid vowels and the letters of the words that the
// default password policy excludes, such as osd, rbd and nfs.
var passwordAlphabets = []string{"BCDGHJKMPQTVWXZ", "bcdghjkmpqtvwxz", "23456789", "-_"}

// generatePassword returns a 24-character password that cycles through the
// character classes, so it has every class and no repeated or sequential
// neighbours, which the default policy accepts.
func generatePassword() (string, error) {
	random := make([]byte, 24)
	if _, err := rand.Read(random); err != nil {
		return "", err
	}
	password := make([]byte, 0, len(random))
	for i, b := range random {
		alphabet := passwordAlphabets[i%len(passwordAlphabets)]
		password = append(password, alphabet[int(b)%len(alphabet)])
	}
	return string(password), nil
}
