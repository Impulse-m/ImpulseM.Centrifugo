package confighelpers

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"strings"
	"testing"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/stretchr/testify/require"
)

func TestMakeVerifierConfig_MLDSAPublicKeys(t *testing.T) {
	pubKey65 := generateMLDSAPublicKeyForTest(t, mldsa.MLDSA65())
	pubKey87 := generateMLDSAPublicKeyForTest(t, mldsa.MLDSA87())
	pem65 := encodeTestPublicKeyPEM(t, pubKey65)
	pem87 := encodeTestPublicKeyPEM(t, pubKey87)

	t.Run("keys parsed by kid", func(t *testing.T) {
		cfg, err := MakeVerifierConfig(configtypes.Token{
			MLDSAPublicKeys: configtypes.MLDSAPublicKeys{
				{KID: "k65", PublicKey: pem65},
				{KID: "k87", PublicKey: pem87},
			},
		})
		require.NoError(t, err)
		require.Len(t, cfg.MLDSAPublicKeys, 2)
		require.True(t, cfg.MLDSAPublicKeys["k65"].Equal(pubKey65))
		require.True(t, cfg.MLDSAPublicKeys["k87"].Equal(pubKey87))
	})

	t.Run("single key without kid", func(t *testing.T) {
		cfg, err := MakeVerifierConfig(configtypes.Token{
			MLDSAPublicKeys: configtypes.MLDSAPublicKeys{
				{PublicKey: pem65},
			},
		})
		require.NoError(t, err)
		require.True(t, cfg.MLDSAPublicKeys[""].Equal(pubKey65))
	})

	t.Run("no keys", func(t *testing.T) {
		cfg, err := MakeVerifierConfig(configtypes.Token{})
		require.NoError(t, err)
		require.Empty(t, cfg.MLDSAPublicKeys)
	})

	t.Run("duplicate kid is rejected", func(t *testing.T) {
		_, err := MakeVerifierConfig(configtypes.Token{
			MLDSAPublicKeys: configtypes.MLDSAPublicKeys{
				{KID: "k1", PublicKey: pem65},
				{KID: "k1", PublicKey: pem87},
			},
		})
		require.ErrorContains(t, err, "duplicate ML-DSA public key kid \"k1\" at index 1")
	})

	t.Run("not ML-DSA key is rejected with index and kid, not the key", func(t *testing.T) {
		edPub, _, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(t, err)
		edPEM := encodeTestPublicKeyPEM(t, edPub)
		_, err = MakeVerifierConfig(configtypes.Token{
			MLDSAPublicKeys: configtypes.MLDSAPublicKeys{
				{KID: "k65", PublicKey: pem65},
				{KID: "ed", PublicKey: edPEM},
			},
		})
		require.ErrorContains(t, err, "error parsing ML-DSA public key at index 1 (kid \"ed\")")
		require.NotContains(t, err.Error(), strings.TrimSpace(edPEM))
	})

	t.Run("not PEM is rejected without the value", func(t *testing.T) {
		_, err := MakeVerifierConfig(configtypes.Token{
			MLDSAPublicKeys: configtypes.MLDSAPublicKeys{
				{KID: "k1", PublicKey: "secret-garbage-value"},
			},
		})
		require.ErrorContains(t, err, "error parsing ML-DSA public key at index 0 (kid \"k1\")")
		require.NotContains(t, err.Error(), "secret-garbage-value")
	})
}

func generateMLDSAPublicKeyForTest(t *testing.T, params mldsa.Parameters) *mldsa.PublicKey {
	privKey, err := mldsa.GenerateKey(params)
	require.NoError(t, err)
	return privKey.PublicKey()
}
