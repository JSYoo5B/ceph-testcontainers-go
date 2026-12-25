package ceph

import (
	"errors"
	"maps"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNormalizeAuthConfigDefaults(t *testing.T) {
	for name, test := range map[string]struct {
		config                      AuthConfig
		service, preferred, allowed string
	}{
		"key type only":        {AuthConfig{KeyType: CipherAES}, "aes", "aes", "aes"},
		"strong key type":      {AuthConfig{KeyType: CipherAES256K}, "aes256k", "aes256k", "aes256k"},
		"weaker service":       {AuthConfig{KeyType: CipherAES256K, ServiceCipher: CipherAES}, "aes", "aes256k", "aes256k,aes"},
		"weaker preferred":     {AuthConfig{KeyType: CipherAES256K, PreferredCipher: CipherAES}, "aes256k", "aes", "aes256k,aes"},
		"explicit allowed":     {AuthConfig{KeyType: CipherAES, AllowedCiphers: []CephxCipher{CipherAES256K, CipherAES}}, "aes", "aes", "aes256k,aes"},
		"lifetimes only":       {AuthConfig{MonTicketTTL: time.Second}, "", "", ""},
		"zero configuration":   {AuthConfig{}, "", "", ""},
		"allowed contains all": {AuthConfig{KeyType: CipherAES, ServiceCipher: CipherAES256K, AllowedCiphers: []CephxCipher{CipherAES, CipherAES256K}}, "aes256k", "aes", "aes,aes256k"},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := normalizeAuthConfig(test.config)
			if err != nil {
				t.Fatal(err)
			}
			allowed := make([]string, len(got.AllowedCiphers))
			for i, cipher := range got.AllowedCiphers {
				allowed[i] = string(cipher)
			}
			if string(got.ServiceCipher) != test.service || string(got.PreferredCipher) != test.preferred || strings.Join(allowed, ",") != test.allowed {
				t.Fatalf("service=%s preferred=%s allowed=%v", got.ServiceCipher, got.PreferredCipher, allowed)
			}
		})
	}
}

func TestNormalizeAuthConfigRefusals(t *testing.T) {
	for name, config := range map[string]AuthConfig{
		"unknown key type":         {KeyType: "aes128"},
		"unknown service cipher":   {KeyType: CipherAES, ServiceCipher: "none"},
		"unknown allowed cipher":   {KeyType: CipherAES, AllowedCiphers: []CephxCipher{CipherAES, ""}},
		"ciphers without key type": {ServiceCipher: CipherAES},
		"duplicate allowed cipher": {KeyType: CipherAES, AllowedCiphers: []CephxCipher{CipherAES, CipherAES}},
		"allowed without key type": {AllowedCiphers: []CephxCipher{CipherAES}},
		"allowed lacks key type":   {KeyType: CipherAES256K, AllowedCiphers: []CephxCipher{CipherAES}},
		"allowed lacks service":    {KeyType: CipherAES, ServiceCipher: CipherAES256K, AllowedCiphers: []CephxCipher{CipherAES}},
		"negative MON ticket":      {MonTicketTTL: -time.Second},
		"negative service ticket":  {ServiceTicketTTL: -time.Millisecond},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := normalizeAuthConfig(config); err == nil {
				t.Fatalf("%+v accepted", config)
			}
		})
	}
}

func TestNormalizeAuthConfigKeepsCallerSlice(t *testing.T) {
	allowed := []CephxCipher{CipherAES256K, CipherAES}
	got, err := normalizeAuthConfig(AuthConfig{KeyType: CipherAES, AllowedCiphers: allowed})
	if err != nil {
		t.Fatal(err)
	}
	got.AllowedCiphers[0] = CipherAES
	if allowed[0] != CipherAES256K {
		t.Fatal("the normalized configuration shares the caller's slice")
	}
}

// WithAuth owns AllowedCiphers from its creation: a change to the caller's
// slice before the first application or between two applications reaches
// neither, and each application resolves its own slice. An explicit empty
// list still takes the defaults.
func TestWithAuthOwnsItsCiphersFromCreation(t *testing.T) {
	allowed := []CephxCipher{CipherAES256K, CipherAES}
	option := WithAuth(AuthConfig{KeyType: CipherAES, AllowedCiphers: allowed})
	allowed[1] = "none"
	var first options
	if err := option(&first); err != nil || !slices.Equal(first.auth.AllowedCiphers, []CephxCipher{CipherAES256K, CipherAES}) {
		t.Fatalf("first application: ciphers %v, %v", first.auth.AllowedCiphers, err)
	}
	allowed[0] = CipherAES
	first.auth.AllowedCiphers[0] = "none"
	var second options
	if err := option(&second); err != nil || !slices.Equal(second.auth.AllowedCiphers, []CephxCipher{CipherAES256K, CipherAES}) {
		t.Fatalf("second application: ciphers %v, %v", second.auth.AllowedCiphers, err)
	}
	var empty options
	if err := WithAuth(AuthConfig{KeyType: CipherAES, AllowedCiphers: []CephxCipher{}})(&empty); err != nil || !slices.Equal(empty.auth.AllowedCiphers, []CephxCipher{CipherAES}) {
		t.Fatalf("explicit empty list: ciphers %v, %v", empty.auth.AllowedCiphers, err)
	}
}

func TestAuthConfigEnvironment(t *testing.T) {
	config, err := normalizeAuthConfig(AuthConfig{KeyType: CipherAES256K, ServiceCipher: CipherAES,
		MonTicketTTL: 1500 * time.Millisecond, ServiceTicketTTL: 2 * time.Minute})
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{
		"CEPH_KEY_TYPE":                "aes256k",
		"CEPH_AUTH_SERVICE_CIPHER":     "aes",
		"CEPH_AUTH_ALLOWED_CIPHERS":    "aes256k,aes",
		"CEPH_AUTH_PREFERRED_CIPHER":   "aes256k",
		"CEPH_AUTH_MON_TICKET_TTL":     "1.5",
		"CEPH_AUTH_SERVICE_TICKET_TTL": "120",
	}
	if got := config.environment(); !maps.Equal(got, want) {
		t.Fatalf("environment %v", got)
	}
	if got := (AuthConfig{}).environment(); len(got) != 0 {
		t.Fatalf("default configuration set %v", got)
	}
}

// Tentacle before 20.2.4 has no --key-type, like Squid before 19.2.6: AES keys are its
// default and only type. Generation follows the detected option, not the
// release number.
func TestGenerateKeyArgsFollowsKeyTypeOption(t *testing.T) {
	for _, test := range []struct {
		version string
		option  bool
		keyType CephxCipher
		want    []string
	}{
		{"20.2.4", true, "", []string{"ceph-authtool", "--gen-print-key"}},
		{"20.2.4", true, CipherAES, []string{"ceph-authtool", "--gen-print-key", "--key-type", "aes"}},
		{"20.2.4", true, CipherAES256K, []string{"ceph-authtool", "--gen-print-key", "--key-type", "aes256k"}},
		{"20.2.3", false, "", []string{"ceph-authtool", "--gen-print-key"}},
		{"20.2.3", false, CipherAES, []string{"ceph-authtool", "--gen-print-key"}},
		{"20.2.3", false, CipherAES256K, nil},
		{"19.2.5", false, CipherAES, []string{"ceph-authtool", "--gen-print-key"}},
		{"19.2.5", false, CipherAES256K, nil},
		{"19.2.6", true, CipherAES256K, []string{"ceph-authtool", "--gen-print-key", "--key-type", "aes256k"}},
	} {
		c := &Container{bootstrap: bootstrapRecord{cephVersion: test.version}, startup: startupIdentity{keyTypeOption: test.option}}
		got, err := c.generateKeyArgs(test.keyType)
		if (test.want == nil) != (err != nil) || !slices.Equal(got, test.want) {
			t.Errorf("%s option=%t %q: %v, %v", test.version, test.option, test.keyType, got, err)
		}
	}
}

func TestClientOptionsKeyTypeComposition(t *testing.T) {
	for _, cipher := range []CephxCipher{"aes128", ""} {
		if _, err := resolveClientOptions(CipherAES, []ClientOptions{ClientOptions{}.WithKeyType(cipher)}); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("cipher %q accepted: %v", cipher, err)
		}
	}
	if got, err := resolveClientOptions(CipherAES, []ClientOptions{ClientOptions{}.WithKeyType(CipherAES256K)}); err != nil || got != CipherAES256K {
		t.Fatalf("aes256k: %v %q", err, got)
	}
	if got, err := resolveClientOptions(CipherAES, []ClientOptions{{}, ClientOptions{}.WithKeyType("des").WithKeyType(CipherAES256K)}); err != nil || got != CipherAES256K {
		t.Fatalf("a later call in one value did not replace the earlier one: %v %q", err, got)
	}
	if got, err := resolveClientOptions(CipherAES256K, nil); err != nil || got != CipherAES256K {
		t.Fatalf("no value did not keep the default: %v %q", err, got)
	}
	twice := ClientOptions{}.WithKeyType(CipherAES)
	if _, err := resolveClientOptions("", []ClientOptions{twice, twice}); !errors.Is(err, ErrInvalidRequest) {
		t.Fatalf("a key type set by two values was accepted: %v", err)
	}
}
