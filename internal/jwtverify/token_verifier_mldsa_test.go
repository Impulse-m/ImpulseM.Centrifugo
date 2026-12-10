package jwtverify

import (
	"crypto/ed25519"
	"crypto/mldsa"
	"crypto/rand"
	"encoding/base64"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/config"

	"github.com/cristalhq/jwt/v5"
	"github.com/stretchr/testify/require"
)

// mldsaTestSigner signs the JWS signing input with an ML-DSA private key, as jwt.Signer.
type mldsaTestSigner struct {
	algorithm jwt.Algorithm
	signSize  int
	privKey   *mldsa.PrivateKey
}

func (s *mldsaTestSigner) Algorithm() jwt.Algorithm {
	return s.algorithm
}

func (s *mldsaTestSigner) SignSize() int {
	return s.signSize
}

func (s *mldsaTestSigner) Sign(payload []byte) ([]byte, error) {
	return s.privKey.Sign(nil, payload, nil)
}

func generateTestMLDSAKey(tb testing.TB, params mldsa.Parameters) (*mldsa.PrivateKey, *mldsa.PublicKey) {
	privKey, err := mldsa.GenerateKey(params)
	require.NoError(tb, err)
	return privKey, privKey.PublicKey()
}

// getMLDSAToken signs claims with privKey, with the alg header given by alg. The signature is sized by params.
func getMLDSAToken(
	tb testing.TB,
	alg jwt.Algorithm,
	params mldsa.Parameters,
	privKey *mldsa.PrivateKey,
	claims any,
	opts ...jwt.BuilderOption,
) string {
	signer := &mldsaTestSigner{algorithm: alg, signSize: params.SignatureSize(), privKey: privKey}
	token, err := jwt.NewBuilder(signer, opts...).Build(claims)
	require.NoError(tb, err)
	return token.String()
}

func getMLDSAConnToken(
	tb testing.TB,
	params mldsa.Parameters,
	privKey *mldsa.PrivateKey,
	user string,
	exp int64,
	opts ...jwt.BuilderOption,
) string {
	claims := &ConnectTokenClaims{
		Base64Info: "e30=",
		RegisteredClaims: jwt.RegisteredClaims{
			Subject: user,
		},
	}
	if exp > 0 {
		claims.ExpiresAt = jwt.NewNumericDate(time.Unix(exp, 0))
	}
	return getMLDSAToken(tb, jwt.Algorithm(params.String()), params, privKey, claims, opts...)
}

// replaceTokenPart returns token with the part at index replaced by data, the other parts kept.
func replaceTokenPart(t *testing.T, token string, index int, data []byte) string {
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	parts[index] = base64.RawURLEncoding.EncodeToString(data)
	return strings.Join(parts, ".")
}

// tokenSignature returns the decoded signature of token.
func tokenSignature(t *testing.T, token string) []byte {
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	require.NoError(t, err)
	return sig
}

func Test_tokenVerifierJWT_MLDSA(t *testing.T) {
	cfg := config.DefaultConfig()
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)
	exp := time.Now().Add(time.Hour).Unix()

	priv44, pub44 := generateTestMLDSAKey(t, mldsa.MLDSA44())
	priv65, pub65 := generateTestMLDSAKey(t, mldsa.MLDSA65())
	priv87, pub87 := generateTestMLDSAKey(t, mldsa.MLDSA87())
	priv65Other, _ := generateTestMLDSAKey(t, mldsa.MLDSA65())

	t.Run("keys of each parameter set verify", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k44": pub44, "k65": pub65, "k87": pub87},
		}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA44(), priv44, "user44", exp, jwt.WithKeyID("k44")), false)
		require.NoError(t, err)
		require.Equal(t, "user44", ct.UserID)

		ct, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user65", exp, jwt.WithKeyID("k65")), false)
		require.NoError(t, err)
		require.Equal(t, "user65", ct.UserID)

		ct, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA87(), priv87, "user87", exp, jwt.WithKeyID("k87")), false)
		require.NoError(t, err)
		require.Equal(t, "user87", ct.UserID)
	})

	t.Run("tampered claims rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		token := getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("k65"))
		claims := fmt.Sprintf(`{"sub":"user2","exp":%d}`, exp)
		_, err = verifier.VerifyConnectToken(replaceTokenPart(t, token, 1, []byte(claims)), false)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("wrong key rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65Other, "user1", exp, jwt.WithKeyID("k65")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("alg of another parameter set rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		claims := &ConnectTokenClaims{
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user1",
				ExpiresAt: jwt.NewNumericDate(time.Unix(exp, 0)),
			},
		}
		token := getMLDSAToken(t, algMLDSA44, mldsa.MLDSA65(), priv65, claims, jwt.WithKeyID("k65"))
		_, err = verifier.VerifyConnectToken(token, false)
		require.ErrorIs(t, err, ErrInvalidToken)
		require.ErrorContains(t, err, jwt.ErrAlgorithmMismatch.Error())
	})

	t.Run("signature of wrong length rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		token := getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("k65"))
		sig := tokenSignature(t, token)
		_, err = verifier.VerifyConnectToken(replaceTokenPart(t, token, 2, sig[:len(sig)-1]), false)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("unknown kid rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k1": pub65, "k2": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("unknown")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
		require.ErrorContains(t, err, "unknown ML-DSA key ID")
	})

	t.Run("kid of another key rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k1": pub65, "k2": priv65Other.PublicKey()},
		}, cfgContainer)
		require.NoError(t, err)

		// Signed with priv65 but claims kid k2: must fail signature check, no fallback to other keys.
		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("k2")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
	})

	t.Run("no kid with one key accepted", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp), false)
		require.NoError(t, err)
		require.Equal(t, "user1", ct.UserID)
	})

	t.Run("single key without kid is selected by any kid", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("any")), false)
		require.NoError(t, err)
		require.Equal(t, "user1", ct.UserID)
	})

	t.Run("no kid with two keys rejected", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k1": pub65, "k2": priv65Other.PublicKey()},
		}, cfgContainer)
		require.NoError(t, err)

		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp), false)
		require.ErrorIs(t, err, ErrInvalidToken)
		require.ErrorContains(t, err, "unknown ML-DSA key ID")
	})

	t.Run("no keys configured rejected as disabled algorithm", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{HMACSecretKey: "secret"}, cfgContainer)
		require.NoError(t, err)

		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("k65")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
		require.ErrorContains(t, err, "disabled JWT algorithm")
	})

	t.Run("HS256 and ML-DSA accepted together", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			HMACSecretKey:   "secret",
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		ct, err := verifier.VerifyConnectToken(getHMACConnToken("user1", exp, "secret"), false)
		require.NoError(t, err)
		require.Equal(t, "user1", ct.UserID)

		ct, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user2", exp, jwt.WithKeyID("k65")), false)
		require.NoError(t, err)
		require.Equal(t, "user2", ct.UserID)
	})

	t.Run("reload adds and removes keys", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		err = verifier.Reload(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65, "k87": pub87},
		})
		require.NoError(t, err)
		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA87(), priv87, "user1", exp, jwt.WithKeyID("k87")), false)
		require.NoError(t, err)

		err = verifier.Reload(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k87": pub87},
		})
		require.NoError(t, err)
		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("k65")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA87(), priv87, "user1", exp, jwt.WithKeyID("k87")), false)
		require.NoError(t, err)

		err = verifier.Reload(VerifierConfig{})
		require.NoError(t, err)
		_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA87(), priv87, "user1", exp, jwt.WithKeyID("k87")), false)
		require.ErrorIs(t, err, ErrInvalidToken)
		require.ErrorContains(t, err, "disabled JWT algorithm")
	})

	t.Run("JWKS endpoint conflicts with ML-DSA keys", func(t *testing.T) {
		_, err := NewTokenVerifierJWT(VerifierConfig{
			JWKSPublicEndpoint: "https://example.com/.well-known/jwks.json",
			MLDSAPublicKeys:    map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.ErrorContains(t, err, "ML-DSA")
	})

	t.Run("subscription token verifies", func(t *testing.T) {
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k65": pub65},
		}, cfgContainer)
		require.NoError(t, err)

		claims := &SubscribeTokenClaims{
			Channel: "test",
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user1",
				ExpiresAt: jwt.NewNumericDate(time.Unix(exp, 0)),
			},
		}
		token := getMLDSAToken(t, algMLDSA65, mldsa.MLDSA65(), priv65, claims, jwt.WithKeyID("k65"))
		st, err := verifier.VerifySubscribeToken(token, false)
		require.NoError(t, err)
		require.Equal(t, "user1", st.UserID)
		require.Equal(t, "test", st.Channel)
	})
}

// Ed25519 and ML-DSA keys configured together each verify their own tokens; a kid names a key of its family only.
func Test_tokenVerifierJWT_MLDSAAndEd25519(t *testing.T) {
	cfg := config.DefaultConfig()
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)
	exp := time.Now().Add(time.Hour).Unix()

	edPriv, edPub := generateTestEd25519Keys(t)
	priv65, pub65 := generateTestMLDSAKey(t, mldsa.MLDSA65())

	verifier, err := NewTokenVerifierJWT(VerifierConfig{
		Ed25519PublicKeys: map[string]ed25519.PublicKey{"e1": edPub},
		MLDSAPublicKeys:   map[string]*mldsa.PublicKey{"m1": pub65},
	}, cfgContainer)
	require.NoError(t, err)

	ct, err := verifier.VerifyConnectToken(getEd25519ConnToken(t, "user1", exp, edPriv, jwt.WithKeyID("e1")), false)
	require.NoError(t, err)
	require.Equal(t, "user1", ct.UserID)

	ct, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user2", exp, jwt.WithKeyID("m1")), false)
	require.NoError(t, err)
	require.Equal(t, "user2", ct.UserID)

	// An EdDSA token whose kid names an ML-DSA key.
	_, err = verifier.VerifyConnectToken(getEd25519ConnToken(t, "user1", exp, edPriv, jwt.WithKeyID("m1")), false)
	require.ErrorIs(t, err, ErrInvalidToken)
	require.ErrorContains(t, err, "unknown Ed25519 key ID")

	// An ML-DSA token whose kid names an Ed25519 key.
	_, err = verifier.VerifyConnectToken(getMLDSAConnToken(t, mldsa.MLDSA65(), priv65, "user1", exp, jwt.WithKeyID("e1")), false)
	require.ErrorIs(t, err, ErrInvalidToken)
	require.ErrorContains(t, err, "unknown ML-DSA key ID")
}

// The verifier of one parameter set refuses a header of another one, whatever the key is.
func Test_mldsaVerifierAlgorithmMismatch(t *testing.T) {
	priv65, pub65 := generateTestMLDSAKey(t, mldsa.MLDSA65())
	verifier := &mldsaVerifier{params: mldsa.MLDSA65(), publicKey: pub65}

	token, err := jwt.ParseNoVerify([]byte(getMLDSAToken(t, algMLDSA44, mldsa.MLDSA65(), priv65, `{"sub":"user1"}`)))
	require.NoError(t, err)
	require.ErrorIs(t, verifier.Verify(token), jwt.ErrAlgorithmMismatch)

	token, err = jwt.ParseNoVerify([]byte(getMLDSAToken(t, algMLDSA65, mldsa.MLDSA65(), priv65, `{"sub":"user1"}`)))
	require.NoError(t, err)
	require.NoError(t, verifier.Verify(token))
}

func BenchmarkTokenVerifyConnectTokenSignatures(b *testing.B) {
	cfgContainer, err := config.NewContainer(config.DefaultConfig())
	require.NoError(b, err)
	exp := time.Now().Add(time.Hour).Unix()

	for _, tc := range []struct {
		name   string
		params mldsa.Parameters
	}{
		{name: "MLDSA44", params: mldsa.MLDSA44()},
		{name: "MLDSA65", params: mldsa.MLDSA65()},
		{name: "MLDSA87", params: mldsa.MLDSA87()},
	} {
		b.Run(tc.name, func(b *testing.B) {
			privKey, pubKey := generateTestMLDSAKey(b, tc.params)
			verifier, err := NewTokenVerifierJWT(VerifierConfig{
				MLDSAPublicKeys: map[string]*mldsa.PublicKey{"k": pubKey},
			}, cfgContainer)
			require.NoError(b, err)
			token := getMLDSAConnToken(b, tc.params, privKey, "user1", exp, jwt.WithKeyID("k"))

			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if _, err := verifier.VerifyConnectToken(token, false); err != nil {
					b.Fatal(err)
				}
			}
		})
	}

	b.Run("Ed25519", func(b *testing.B) {
		edPub, edPriv, err := ed25519.GenerateKey(rand.Reader)
		require.NoError(b, err)
		verifier, err := NewTokenVerifierJWT(VerifierConfig{
			Ed25519PublicKey: edPub,
		}, cfgContainer)
		require.NoError(b, err)
		signer, err := jwt.NewSignerEdDSA(edPriv)
		require.NoError(b, err)
		claims := &ConnectTokenClaims{
			Base64Info: "e30=",
			RegisteredClaims: jwt.RegisteredClaims{
				Subject:   "user1",
				ExpiresAt: jwt.NewNumericDate(time.Unix(exp, 0)),
			},
		}
		token, err := jwt.NewBuilder(signer).Build(claims)
		require.NoError(b, err)
		tokenString := token.String()

		b.ReportAllocs()
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := verifier.VerifyConnectToken(tokenString, false); err != nil {
				b.Fatal(err)
			}
		}
	})
}
