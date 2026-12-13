package config

import (
	"strings"
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

// identityTestKey is a valid identity key: 32 bytes or more, and no secret of the test configs.
const identityTestKey = "identity-key-for-tests-0123456789abcdef"

// validIdentityConfig returns a config with a valid identity: the key, kid, issuer, audience and two claims.
func validIdentityConfig() Config {
	cfg := configWithRegistry(validInlineRegistry())
	cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{
		Key:      identityTestKey,
		Kid:      "2026-12",
		Issuer:   "centrifugo",
		Audience: "internal",
		Claims:   []string{"jti", "tenant"},
	}
	return cfg
}

func TestValidateRPCRegistryIdentity(t *testing.T) {
	const namePattern = "^[A-Za-z0-9_.:/-]{1,128}$"

	testCases := []struct {
		name    string
		modify  func(cfg *Config)
		wantErr string
	}{
		{
			name:   "valid",
			modify: func(cfg *Config) {},
		},
		{
			name: "valid with the registry disabled",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Enabled = false
			},
		},
		{
			name: "valid with a key of exactly 32 bytes",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Key = strings.Repeat("k", 32)
			},
		},
		{
			name: "valid with a claim which has dots",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Claims = []string{"a.b", "x:y/z-1"}
			},
		},
		{
			name: "valid with another secret of a different value",
			modify: func(cfg *Config) {
				cfg.Client.Token.HMACSecretKey = "other-secret-for-tests-0123456789abcdef"
				cfg.SharedPoll.HMACPreviousSecretKey = "another-secret-for-tests-0123456789abcdef"
			},
		},
		{
			name: "key of 31 bytes",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Key = strings.Repeat("k", 31)
			},
			wantErr: "rpc.registry.identity.key: must be at least 32 bytes, got 31",
		},
		{
			name: "short key with the registry disabled is still checked",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Enabled = false
				cfg.RPC.Registry.Identity.Key = "short"
			},
			wantErr: "rpc.registry.identity.key: must be at least 32 bytes, got 5",
		},
		{
			name: "kid without key",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{Kid: "2026-12"}
			},
			wantErr: "rpc.registry.identity.kid: needs rpc.registry.identity.key",
		},
		{
			name: "issuer without key",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{Issuer: "centrifugo"}
			},
			wantErr: "rpc.registry.identity.issuer: needs rpc.registry.identity.key",
		},
		{
			name: "audience without key",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{Audience: "internal"}
			},
			wantErr: "rpc.registry.identity.audience: needs rpc.registry.identity.key",
		},
		{
			name: "claims without key",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{Claims: []string{"jti"}}
			},
			wantErr: "rpc.registry.identity.claims: needs rpc.registry.identity.key",
		},
		{
			name: "drop_bearer_tokens without key",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity = configtypes.RPCRegistryIdentity{DropBearerTokens: true}
			},
			wantErr: "rpc.registry.identity.drop_bearer_tokens: needs rpc.registry.identity.key",
		},
		{
			name: "kid missing",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Kid = ""
			},
			wantErr: "rpc.registry.identity.kid: must be set with rpc.registry.identity.key",
		},
		{
			name: "kid with a space",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Kid = "bad kid"
			},
			wantErr: "rpc.registry.identity.kid: must match " + namePattern,
		},
		{
			name: "kid of 129 bytes",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Kid = strings.Repeat("k", 129)
			},
			wantErr: "rpc.registry.identity.kid: must match " + namePattern,
		},
		{
			name: "issuer missing",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Issuer = ""
			},
			wantErr: "rpc.registry.identity.issuer: must be set with rpc.registry.identity.key",
		},
		{
			name: "audience missing",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Audience = ""
			},
			wantErr: "rpc.registry.identity.audience: must be set with rpc.registry.identity.key",
		},
		{
			name: "claim which does not match the name pattern",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Claims = []string{"bad name"}
			},
			wantErr: "rpc.registry.identity.claims: each name must match " + namePattern,
		},
		{
			name: "reserved claim sub",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Claims = []string{"sub"}
			},
			wantErr: "rpc.registry.identity.claims: sub is set by the node and can't be listed",
		},
		{
			name: "reserved claim exp",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Claims = []string{"jti", "exp"}
			},
			wantErr: "rpc.registry.identity.claims: exp is set by the node and can't be listed",
		},
		{
			name: "duplicate claim",
			modify: func(cfg *Config) {
				cfg.RPC.Registry.Identity.Claims = []string{"jti", "tenant", "jti"}
			},
			wantErr: "rpc.registry.identity.claims: duplicate claim jti",
		},
		{
			name: "insecure client",
			modify: func(cfg *Config) {
				cfg.Client.Insecure = true
			},
			wantErr: "rpc.registry.identity.key: can't be used with client.insecure",
		},
		{
			name: "insecure token signature skip",
			modify: func(cfg *Config) {
				cfg.Client.InsecureSkipTokenSignatureVerify = true
			},
			wantErr: "rpc.registry.identity.key: can't be used with client.insecure_skip_token_signature_verify",
		},
		{
			name: "key equal to client token hmac_secret_key",
			modify: func(cfg *Config) {
				cfg.Client.Token.HMACSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from client.token.hmac_secret_key",
		},
		{
			name: "key equal to client token hmac_previous_secret_key",
			modify: func(cfg *Config) {
				cfg.Client.Token.HMACPreviousSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from client.token.hmac_previous_secret_key",
		},
		{
			name: "key equal to subscription token hmac_secret_key",
			modify: func(cfg *Config) {
				cfg.Client.SubscriptionToken.Token.HMACSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from client.subscription_token.token.hmac_secret_key",
		},
		{
			name: "key equal to subscription token hmac_previous_secret_key",
			modify: func(cfg *Config) {
				cfg.Client.SubscriptionToken.Token.HMACPreviousSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from client.subscription_token.token.hmac_previous_secret_key",
		},
		{
			name: "key equal to shared poll hmac_secret_key",
			modify: func(cfg *Config) {
				cfg.SharedPoll.HMACSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from shared_poll.hmac_secret_key",
		},
		{
			name: "key equal to shared poll hmac_previous_secret_key",
			modify: func(cfg *Config) {
				cfg.SharedPoll.HMACPreviousSecretKey = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from shared_poll.hmac_previous_secret_key",
		},
		{
			name: "key equal to admin secret",
			modify: func(cfg *Config) {
				cfg.Admin.Secret = identityTestKey
			},
			wantErr: "rpc.registry.identity.key: must differ from admin.secret",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := validIdentityConfig()
			tc.modify(&cfg)
			err := validateRPCRegistryIdentity(cfg)
			if err != nil {
				require.NotContains(t, err.Error(), identityTestKey)
			}
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}

func TestCheckRPCRegistryIdentityReload(t *testing.T) {
	const prefix = "rpc.registry.identity: can't change on reload, a restart applies it; changed: "
	newKey := strings.Repeat("z", 32)

	testCases := []struct {
		name    string
		modify  func(identity *configtypes.RPCRegistryIdentity)
		wantErr string
	}{
		{
			name:   "same identity",
			modify: func(identity *configtypes.RPCRegistryIdentity) {},
		},
		{
			name: "key",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Key = newKey
			},
			wantErr: prefix + "key",
		},
		{
			name: "kid",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Kid = "2027-01"
			},
			wantErr: prefix + "kid",
		},
		{
			name: "issuer",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Issuer = "other"
			},
			wantErr: prefix + "issuer",
		},
		{
			name: "audience",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Audience = "other"
			},
			wantErr: prefix + "audience",
		},
		{
			name: "claims in another order",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Claims = []string{"tenant", "jti"}
			},
			wantErr: prefix + "claims",
		},
		{
			name: "drop_bearer_tokens",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.DropBearerTokens = true
			},
			wantErr: prefix + "drop_bearer_tokens",
		},
		{
			name: "several fields name each of them",
			modify: func(identity *configtypes.RPCRegistryIdentity) {
				identity.Kid = "2027-01"
				identity.DropBearerTokens = true
			},
			wantErr: prefix + "kid, drop_bearer_tokens",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			oldCfg := validIdentityConfig()
			newCfg := validIdentityConfig()
			tc.modify(&newCfg.RPC.Registry.Identity)
			err := CheckRPCRegistryIdentityReload(oldCfg, newCfg)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
			require.NotContains(t, err.Error(), identityTestKey)
			require.NotContains(t, err.Error(), newKey)
		})
	}
}

func TestCheckRPCRegistryIdentityReloadNilAndEmptyClaimsAreEqual(t *testing.T) {
	oldCfg := validIdentityConfig()
	oldCfg.RPC.Registry.Identity.Claims = nil
	newCfg := validIdentityConfig()
	newCfg.RPC.Registry.Identity.Claims = []string{}
	require.NoError(t, CheckRPCRegistryIdentityReload(oldCfg, newCfg))
}

// credentialFixture returns a registry with an identity key, and a file with one target and one method which the
// defaults authenticate. The method forwards the bearer credential unless a test says otherwise.
func credentialFixture() (configtypes.RPCRegistry, configtypes.RPCRegistryFile) {
	reg := configtypes.RPCRegistry{
		Identity: configtypes.RPCRegistryIdentity{
			Key:      identityTestKey,
			Kid:      "2026-12",
			Issuer:   "centrifugo",
			Audience: "internal",
		},
	}
	file := configtypes.RPCRegistryFile{
		Version: 1,
		Defaults: configtypes.RPCMethodDefaults{
			AuthClass: configtypes.RPCAuthClassAuthenticated,
		},
		Targets: []configtypes.RPCTarget{
			{
				Name:     "users",
				Endpoint: "dns:///users.example.svc.cluster.local:9000",
			},
		},
		Methods: []configtypes.RPCMethod{
			{
				Method:     "users.getUser",
				GRPCMethod: "/example.v1.UserService/GetUser",
				Target:     "users",
			},
		},
	}
	return reg, file
}

func TestValidateRPCRegistryCredentials(t *testing.T) {
	testCases := []struct {
		name    string
		modify  func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile)
		wantErr string
	}{
		{
			name:   "bare registry",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {},
		},
		{
			name: "bearer on every level",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				file.Defaults.Credential = configtypes.RPCCredentialBearer
				file.Targets[0].Credential = configtypes.RPCCredentialBearer
				file.Methods[0].Credential = configtypes.RPCCredentialBearer
			},
		},
		{
			name: "unknown defaults credential",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				file.Defaults.Credential = "token"
			},
			wantErr: `rpc registry: defaults: credential: unknown credential "token"`,
		},
		{
			name: "unknown target credential",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				file.Targets[0].Credential = "token"
			},
			wantErr: `rpc registry target "users": credential: unknown credential "token"`,
		},
		{
			name: "unknown method credential",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				file.Methods[0].Credential = "token"
			},
			wantErr: `rpc registry method "users.getUser": credential: unknown credential "token"`,
		},
		{
			name: "identity on defaults without key",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.Key = ""
				file.Defaults.Credential = configtypes.RPCCredentialIdentity
			},
			wantErr: "rpc registry: defaults: credential: identity needs rpc.registry.identity.key",
		},
		{
			name: "identity on target without key",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.Key = ""
				file.Targets[0].Credential = configtypes.RPCCredentialIdentity
			},
			wantErr: `rpc registry target "users": credential: identity needs rpc.registry.identity.key`,
		},
		{
			name: "identity on method without key",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.Key = ""
				file.Methods[0].Credential = configtypes.RPCCredentialIdentity
			},
			wantErr: `rpc registry method "users.getUser": credential: identity needs rpc.registry.identity.key`,
		},
		{
			name: "identity on method with key",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				file.Methods[0].Credential = configtypes.RPCCredentialIdentity
			},
		},
		{
			name: "drop_bearer_tokens refuses a bearer method",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.DropBearerTokens = true
			},
			wantErr: `rpc registry method "users.getUser": credential: must resolve to identity, as rpc.registry.identity.drop_bearer_tokens keeps no token`,
		},
		{
			name: "drop_bearer_tokens accepts identity from defaults",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.DropBearerTokens = true
				file.Defaults.Credential = configtypes.RPCCredentialIdentity
			},
		},
		{
			name: "drop_bearer_tokens accepts identity from target",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.DropBearerTokens = true
				file.Targets[0].Credential = configtypes.RPCCredentialIdentity
			},
		},
		{
			name: "drop_bearer_tokens refuses a method which overrides identity with bearer",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.DropBearerTokens = true
				file.Defaults.Credential = configtypes.RPCCredentialIdentity
				file.Methods[0].Credential = configtypes.RPCCredentialBearer
			},
			wantErr: `rpc registry method "users.getUser": credential: must resolve to identity, as rpc.registry.identity.drop_bearer_tokens keeps no token`,
		},
		{
			name: "drop_bearer_tokens accepts a bearer anonymous method",
			modify: func(reg *configtypes.RPCRegistry, file *configtypes.RPCRegistryFile) {
				reg.Identity.DropBearerTokens = true
				file.Methods[0].AuthClass = configtypes.RPCAuthClassAnonymous
			},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			reg, file := credentialFixture()
			tc.modify(&reg, &file)
			err := validateRPCRegistryCredentials(reg, file)
			if tc.wantErr == "" {
				require.NoError(t, err)
				return
			}
			require.EqualError(t, err, tc.wantErr)
		})
	}
}
