package config

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

// The token options of subscription tokens sit directly on client.subscription_token. The documentation and the
// validation errors name that path, so the tests pin it through the config file and the environment.

func loadSubscriptionTokenConfig(t *testing.T, content string) (Config, Meta) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "config.json")
	require.NoError(t, os.WriteFile(file, []byte(content), 0o600))
	return getConfig(t, file)
}

func TestSubscriptionTokenKeysAreLoadedFromFile(t *testing.T) {
	conf, meta := loadSubscriptionTokenConfig(t, `{
		"client": {
			"subscription_token": {
				"enabled": true,
				"ed25519_public_keys": [{"kid": "e1", "public_key": "placeholder"}],
				"mldsa_public_keys": [{"kid": "s1", "public_key": "placeholder"}]
			}
		}
	}`)
	require.Empty(t, meta.UnknownKeys)
	require.True(t, conf.Client.SubscriptionToken.Enabled)
	require.Equal(t, configtypes.Ed25519PublicKeys{{KID: "e1", PublicKey: "placeholder"}}, conf.Client.SubscriptionToken.Ed25519PublicKeys)
	require.Equal(t, configtypes.MLDSAPublicKeys{{KID: "s1", PublicKey: "placeholder"}}, conf.Client.SubscriptionToken.MLDSAPublicKeys)
	require.Empty(t, conf.Client.Token.MLDSAPublicKeys)
}

func TestSubscriptionTokenKeysUnderTokenAreUnknown(t *testing.T) {
	conf, meta := loadSubscriptionTokenConfig(t, `{
		"client": {
			"subscription_token": {
				"enabled": true,
				"token": {
					"mldsa_public_keys": [{"kid": "s1", "public_key": "placeholder"}]
				}
			}
		}
	}`)
	require.Equal(t, []string{"client.subscription_token.token"}, meta.UnknownKeys)
	require.Empty(t, conf.Client.SubscriptionToken.MLDSAPublicKeys)
}

func TestSubscriptionTokenKeysAreLoadedFromEnv(t *testing.T) {
	t.Setenv("CENTRIFUGO_CLIENT_SUBSCRIPTION_TOKEN_MLDSA_PUBLIC_KEYS", `[{"kid": "s1", "public_key": "placeholder"}]`)
	conf, meta := loadSubscriptionTokenConfig(t, `{}`)
	require.Empty(t, meta.UnknownEnvs)
	require.Equal(t, configtypes.MLDSAPublicKeys{{KID: "s1", PublicKey: "placeholder"}}, conf.Client.SubscriptionToken.MLDSAPublicKeys)
	require.Empty(t, conf.Client.Token.MLDSAPublicKeys)
}
