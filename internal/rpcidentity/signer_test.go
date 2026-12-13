package rpcidentity

import (
	"encoding/base64"
	"encoding/json"
	"strings"
	"testing"

	"github.com/cristalhq/jwt/v5"
	"github.com/stretchr/testify/require"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

const testKey = "0123456789abcdef0123456789abcdef"

// newTestSigner returns a signer of testKey with the kid k1, the issuer centrifugo and the audience internal.
func newTestSigner(t *testing.T) *Signer {
	t.Helper()

	signer, err := NewSigner(configtypes.RPCRegistryIdentity{
		Key:      testKey,
		Kid:      "k1",
		Issuer:   "centrifugo",
		Audience: "internal",
	})
	require.NoError(t, err)
	require.NotNil(t, signer)
	return signer
}

// splitToken strips the "Bearer " prefix and returns the three compact segments of the identity.
func splitToken(t *testing.T, value string) []string {
	t.Helper()

	token, ok := strings.CutPrefix(value, "Bearer ")
	require.True(t, ok, "value has no Bearer prefix")
	parts := strings.Split(token, ".")
	require.Len(t, parts, 3)
	return parts
}

// decodePayload returns the payload segment of an identity, decoded from base64url.
func decodePayload(t *testing.T, value string) []byte {
	t.Helper()

	parts := splitToken(t, value)
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	require.NoError(t, err)
	return payload
}

func TestNewSignerOffWithoutKey(t *testing.T) {
	signer, err := NewSigner(configtypes.RPCRegistryIdentity{})
	require.NoError(t, err)
	require.Nil(t, signer)
}

func TestNewSignerRequiresKidIssuerAudience(t *testing.T) {
	base := configtypes.RPCRegistryIdentity{
		Key:      testKey,
		Kid:      "k1",
		Issuer:   "centrifugo",
		Audience: "internal",
	}

	noKid := base
	noKid.Kid = ""
	_, err := NewSigner(noKid)
	require.EqualError(t, err, "rpcidentity: kid, issuer and audience are required with key")

	noIssuer := base
	noIssuer.Issuer = ""
	_, err = NewSigner(noIssuer)
	require.EqualError(t, err, "rpcidentity: kid, issuer and audience are required with key")

	noAudience := base
	noAudience.Audience = ""
	_, err = NewSigner(noAudience)
	require.EqualError(t, err, "rpcidentity: kid, issuer and audience are required with key")
}

func TestNewSignerRefusesInvalidUTF8Issuer(t *testing.T) {
	_, err := NewSigner(configtypes.RPCRegistryIdentity{
		Key:      testKey,
		Kid:      "k1",
		Issuer:   "bad\xff",
		Audience: "internal",
	})
	require.EqualError(t, err, "rpcidentity: issuer is not valid UTF-8")
}

func TestSignHeaderBytes(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("42", "", 0, 0, nil)
	require.NoError(t, err)

	parts := splitToken(t, value)
	wantHeader := `{"alg":"HS256","typ":"identity+jwt","kid":"k1"}`
	require.Equal(t, base64.RawURLEncoding.EncodeToString([]byte(wantHeader)), parts[0])
}

func TestSignPayloadOrderAndTypes(t *testing.T) {
	signer := newTestSigner(t)

	claims := []byte(`"jti":"x","beta":true,"n":1.50,"o":{"a":[1,2]},"s":"v"`)
	value, err := signer.Sign("42", "authenticated", 1765584000, 1765587600, claims)
	require.NoError(t, err)

	want := `{"iss":"centrifugo","aud":"internal","sub":"42","auth_class":"authenticated",` +
		`"iat":1765584000,"exp":1765587600,"jti":"x","beta":true,"n":1.50,"o":{"a":[1,2]},"s":"v"}`
	require.Equal(t, want, string(decodePayload(t, value)))
}

func TestSignOmitsMissingClaimsWithoutTrailingComma(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("42", "", 0, 1765587600, nil)
	require.NoError(t, err)

	want := `{"iss":"centrifugo","aud":"internal","sub":"42","exp":1765587600}`
	require.Equal(t, want, string(decodePayload(t, value)))
}

func TestSignNoExpOrIatWhenZero(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("42", "", 0, 0, nil)
	require.NoError(t, err)

	want := `{"iss":"centrifugo","aud":"internal","sub":"42"}`
	require.Equal(t, want, string(decodePayload(t, value)))
}

func TestSignNoSubWithoutUser(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("", "", 1765584000, 0, nil)
	require.NoError(t, err)

	want := `{"iss":"centrifugo","aud":"internal","iat":1765584000}`
	require.Equal(t, want, string(decodePayload(t, value)))
}

func TestSignAuthClassOnlyWhenSet(t *testing.T) {
	signer := newTestSigner(t)

	withClass, err := signer.Sign("42", "bot", 0, 0, nil)
	require.NoError(t, err)
	require.Contains(t, string(decodePayload(t, withClass)), `"auth_class":"bot"`)

	withoutClass, err := signer.Sign("42", "", 0, 0, nil)
	require.NoError(t, err)
	require.NotContains(t, string(decodePayload(t, withoutClass)), "auth_class")
}

func TestSignEscapesNodeStrings(t *testing.T) {
	signer, err := NewSigner(configtypes.RPCRegistryIdentity{
		Key:      testKey,
		Kid:      `k"1\`,
		Issuer:   "iss\"\\\x01",
		Audience: "aud\"\\\n",
	})
	require.NoError(t, err)

	value, err := signer.Sign("us\"er\\\x02", "auth\"\\", 0, 0, nil)
	require.NoError(t, err)

	var got struct {
		Iss       string `json:"iss"`
		Aud       string `json:"aud"`
		Sub       string `json:"sub"`
		AuthClass string `json:"auth_class"`
	}
	require.NoError(t, json.Unmarshal(decodePayload(t, value), &got))
	require.Equal(t, "iss\"\\\x01", got.Iss)
	require.Equal(t, "aud\"\\\n", got.Aud)
	require.Equal(t, "us\"er\\\x02", got.Sub)
	require.Equal(t, "auth\"\\", got.AuthClass)
}

func TestSignUserIDRoundTripsByteForByte(t *testing.T) {
	signer := newTestSigner(t)

	users := []string{
		"3f2504e0-4f89-11d3-9a0c-0305e82c3301",
		"user@example.com",
		"usr_123",
		"007",
		"Üser 名前",
		"<a>&b",
		"12345",
	}
	for _, user := range users {
		value, err := signer.Sign(user, "", 0, 0, nil)
		require.NoError(t, err)

		var got struct {
			Sub string `json:"sub"`
		}
		require.NoError(t, json.Unmarshal(decodePayload(t, value), &got))
		require.Equal(t, user, got.Sub)
	}
}

func TestSignUserIDIsWrittenWithoutHTMLEscaping(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("<a>&b", "", 0, 0, nil)
	require.NoError(t, err)
	require.Contains(t, string(decodePayload(t, value)), `"sub":"<a>&b"`)
}

func TestSignRefusesInvalidUTF8UserID(t *testing.T) {
	signer := newTestSigner(t)

	_, err := signer.Sign("bad\xffsecret", "", 0, 0, nil)
	require.EqualError(t, err, "rpcidentity: user ID is not valid UTF-8")
	require.NotContains(t, err.Error(), "secret")
}

func TestSignVerifiesWithHS256Verifier(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("42", "authenticated", 1765584000, 1765587600, []byte(`"jti":"x"`))
	require.NoError(t, err)

	token, ok := strings.CutPrefix(value, "Bearer ")
	require.True(t, ok)

	verifier, err := jwt.NewVerifierHS(jwt.HS256, []byte(testKey))
	require.NoError(t, err)

	parsed, err := jwt.Parse([]byte(token), verifier)
	require.NoError(t, err)
	require.Equal(t, "k1", parsed.Header().KeyID)
	require.Equal(t, "identity+jwt", parsed.Header().Type)

	var got struct {
		Iss       string `json:"iss"`
		Aud       string `json:"aud"`
		Sub       string `json:"sub"`
		AuthClass string `json:"auth_class"`
		Iat       int64  `json:"iat"`
		Exp       int64  `json:"exp"`
		Jti       string `json:"jti"`
	}
	require.NoError(t, parsed.DecodeClaims(&got))
	require.Equal(t, "centrifugo", got.Iss)
	require.Equal(t, "internal", got.Aud)
	require.Equal(t, "42", got.Sub)
	require.Equal(t, "authenticated", got.AuthClass)
	require.Equal(t, int64(1765584000), got.Iat)
	require.Equal(t, int64(1765587600), got.Exp)
	require.Equal(t, "x", got.Jti)
}

func TestSignFailsWithAnotherKey(t *testing.T) {
	signer := newTestSigner(t)

	value, err := signer.Sign("42", "", 0, 0, nil)
	require.NoError(t, err)

	token, ok := strings.CutPrefix(value, "Bearer ")
	require.True(t, ok)

	verifier, err := jwt.NewVerifierHS(jwt.HS256, []byte(strings.Repeat("z", 32)))
	require.NoError(t, err)

	_, err = jwt.Parse([]byte(token), verifier)
	require.ErrorIs(t, err, jwt.ErrInvalidSignature)
}
