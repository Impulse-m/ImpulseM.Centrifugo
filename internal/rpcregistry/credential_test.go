package rpcregistry

import (
	"strings"
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

// testIdentity returns a valid identity config, the one a registry needs for the identity credential.
func testIdentity() configtypes.RPCRegistryIdentity {
	return configtypes.RPCRegistryIdentity{
		Key:      strings.Repeat("k", 32),
		Kid:      "k1",
		Issuer:   "centrifugo",
		Audience: "internal",
	}
}

// credentialOfMethod prepares a registry with one target and one method, with the given credential at each level,
// and returns the resolved credential of the method. An empty string leaves the level unset.
func credentialOfMethod(t *testing.T, defaults string, target string, method string) Credential {
	t.Helper()
	reg := testRegistry()
	reg.Identity = testIdentity()
	reg.Defaults.Credential = defaults
	reg.Targets = []configtypes.RPCTarget{
		{Name: "users", Endpoint: "dns:///users.example:9000", Credential: target},
	}
	reg.Methods = []configtypes.RPCMethod{
		{
			Method:     testGetUserMethod,
			GRPCMethod: "/example.v1.UserService/GetUser",
			Target:     "users",
			Credential: method,
		},
	}
	r := New()
	reloadWith(t, r, reg)
	return r.Lookup(testGetUserMethod).Credential
}

func TestMethodCredentialInheritsMethodTargetDefaultsBearer(t *testing.T) {
	testCases := []struct {
		name     string
		defaults string
		target   string
		method   string
		want     Credential
	}{
		{name: "nothing set is bearer", want: CredentialBearer},
		{name: "defaults identity is inherited", defaults: configtypes.RPCCredentialIdentity, want: CredentialIdentity},
		{name: "defaults bearer is inherited", defaults: configtypes.RPCCredentialBearer, want: CredentialBearer},
		{name: "target identity wins over defaults bearer", defaults: configtypes.RPCCredentialBearer, target: configtypes.RPCCredentialIdentity, want: CredentialIdentity},
		{name: "target bearer wins over defaults identity", defaults: configtypes.RPCCredentialIdentity, target: configtypes.RPCCredentialBearer, want: CredentialBearer},
		{name: "method identity wins over target bearer", defaults: configtypes.RPCCredentialBearer, target: configtypes.RPCCredentialBearer, method: configtypes.RPCCredentialIdentity, want: CredentialIdentity},
		{name: "method bearer wins over defaults identity", defaults: configtypes.RPCCredentialIdentity, method: configtypes.RPCCredentialBearer, want: CredentialBearer},
		{name: "method bearer wins over target identity", target: configtypes.RPCCredentialIdentity, method: configtypes.RPCCredentialBearer, want: CredentialBearer},
	}
	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, credentialOfMethod(t, tc.defaults, tc.target, tc.method))
		})
	}
}

func TestCredentialZeroValueIsBearer(t *testing.T) {
	var credential Credential
	require.Equal(t, CredentialBearer, credential)
}

func TestStartRefusesBearerMethodWithDroppedTokens(t *testing.T) {
	reg := testRegistry()
	reg.Identity = testIdentity()
	reg.Identity.DropBearerTokens = true
	_, err := Start(reg, nil)
	require.Error(t, err)
}

func TestReloadChecksFileAgainstIdentityOfStart(t *testing.T) {
	reg := testRegistry()
	reg.Identity = testIdentity()
	reg.Identity.DropBearerTokens = true
	reg.Defaults.Credential = configtypes.RPCCredentialIdentity
	r := New()
	reloadWith(t, r, reg)
	before := r.Lookup(testGetUserMethod)
	require.Equal(t, CredentialIdentity, before.Credential)

	// A reload which turns drop_bearer_tokens off, and makes the method forward the bearer, is still refused: the
	// registry is checked against the identity of the start.
	bearer := testRegistry()
	bearer.Identity = testIdentity()
	bearer.Defaults.Credential = configtypes.RPCCredentialBearer
	_, _, err := r.PrepareReload(bearer)
	require.Error(t, err)
	require.Same(t, before, r.Lookup(testGetUserMethod))
}

func TestReloadKeepsIdentityOfStart(t *testing.T) {
	reg := testRegistry()
	reg.Identity = testIdentity()
	reg.Defaults.Credential = configtypes.RPCCredentialIdentity
	r := New()
	reloadWith(t, r, reg)

	// A reload with another identity is applied, but its identity is not: the registry keeps the start-time settings.
	// Without the start-time identity this reload would be refused, as its identity has no key.
	reloaded := testRegistry()
	reloaded.Defaults.Credential = configtypes.RPCCredentialIdentity
	reloadWith(t, r, reloaded)

	require.Equal(t, testIdentity().Key, r.cfg.Identity.Key)
	require.Equal(t, CredentialIdentity, r.Lookup(testGetUserMethod).Credential)
}
