package jwtverify

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/config"

	"github.com/stretchr/testify/require"
)

// identityClaimsTestVerifier returns a verifier which copies the listed claims into the identity.
func identityClaimsTestVerifier(t testing.TB, claims []string) *VerifierJWT {
	t.Helper()
	cfgContainer, err := config.NewContainer(config.DefaultConfig())
	require.NoError(t, err)
	verifier, err := NewTokenVerifierJWT(VerifierConfig{
		HMACSecretKey:  filterTemplateTestSecret,
		IdentityClaims: claims,
	}, cfgContainer)
	require.NoError(t, err)
	return verifier
}

// signedRawConnectToken returns an HS256 connection token whose payload is written as given, after sub and exp. Unlike
// signedConnectToken it can hold a claim twice, because the payload is not built from a map.
func signedRawConnectToken(t *testing.T, claims string) string {
	t.Helper()
	payload := fmt.Sprintf(`{"sub":"user1","exp":%d,%s}`, time.Now().Add(time.Hour).Unix(), claims)
	header := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"HS256","typ":"JWT"}`))
	body := base64.RawURLEncoding.EncodeToString([]byte(payload))
	signingInput := header + "." + body
	mac := hmac.New(sha256.New, []byte(filterTemplateTestSecret))
	mac.Write([]byte(signingInput))
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
}

func TestIdentityClaimsFollowConfiguredOrder(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"tenant", "jti", "beta"})
	token := signedConnectToken(t, map[string]any{
		"jti":    "j1",
		"tenant": "acme",
		"beta":   true,
		"other":  1,
	})
	connectToken, err := verifier.VerifyConnectToken(token, false)
	require.NoError(t, err)
	require.Equal(t, `"tenant":"acme","jti":"j1","beta":true`, string(connectToken.IdentityClaims))
}

func TestIdentityClaimsExactTopLevelName(t *testing.T) {
	// A dotted name is a key with a dot, not a path: org.tenant is not found inside org.
	verifier := identityClaimsTestVerifier(t, []string{"org.tenant", "org", "a.b"})
	token := signedRawConnectToken(t, `"org":{"tenant":"acme"},"a":{"b":2},"a.b":1`)
	connectToken, err := verifier.VerifyConnectToken(token, false)
	require.NoError(t, err)
	require.Equal(t, `"org":{"tenant":"acme"},"a.b":1`, string(connectToken.IdentityClaims))
}

func TestIdentityClaimsKeepRawValues(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"s", "n", "b", "o", "a", "z", "m"})
	// The string keeps its escapes, the number keeps its literal, an object and an array are copied whole, and a
	// listed claim which is absent (m) is left out. A present null is copied as null.
	raw := `{"s":"xé\"q","n":9007199254740993,"b":false,"o":{"k":[1,2.50]},"a":[true,null],"z":null,"unused":1}`
	fragment, err := verifier.identityClaimsFromClaims([]byte(raw))
	require.NoError(t, err)
	require.Equal(t, `"s":"xé\"q","n":9007199254740993,"b":false,"o":{"k":[1,2.50]},"a":[true,null],"z":null`, string(fragment))
	require.True(t, json.Valid([]byte("{"+string(fragment)+"}")))
}

func TestIdentityClaimsAbsentOrNotListed(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"tenant", "beta"})

	// Nothing of the list is in the token.
	connectToken, err := verifier.VerifyConnectToken(signedConnectToken(t, map[string]any{"other": 1}), false)
	require.NoError(t, err)
	require.Nil(t, connectToken.IdentityClaims)

	// Only one of the listed claims is in the token, and it is copied alone.
	connectToken, err = verifier.VerifyConnectToken(signedConnectToken(t, map[string]any{"beta": true}), false)
	require.NoError(t, err)
	require.Equal(t, `"beta":true`, string(connectToken.IdentityClaims))
}

func TestIdentityClaimsNothingListed(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, nil)
	connectToken, err := verifier.VerifyConnectToken(signedConnectToken(t, map[string]any{"tenant": "acme"}), false)
	require.NoError(t, err)
	require.Nil(t, connectToken.IdentityClaims)

	// Without a list the claims are not parsed at all, so even invalid JSON gives nothing and no error.
	fragment, err := verifier.identityClaimsFromClaims([]byte(`not json`))
	require.NoError(t, err)
	require.Nil(t, fragment)
}

func TestIdentityClaimsListedDuplicateRefusesToken(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"tenant"})
	token := signedRawConnectToken(t, `"tenant":"a","tenant":"b"`)
	connectToken, err := verifier.VerifyConnectToken(token, false)
	require.ErrorIs(t, err, ErrInvalidToken)
	require.Empty(t, connectToken.IdentityClaims)
	// The error names the claim, never its values.
	require.ErrorContains(t, err, `"tenant"`)
	require.NotContains(t, err.Error(), `"a"`)
	require.NotContains(t, err.Error(), `"b"`)
}

func TestIdentityClaimsUnlistedDuplicateIgnored(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"tenant"})
	token := signedRawConnectToken(t, `"x":1,"x":2,"tenant":"acme"`)
	connectToken, err := verifier.VerifyConnectToken(token, false)
	require.NoError(t, err)
	require.Equal(t, `"tenant":"acme"`, string(connectToken.IdentityClaims))
}

func TestIdentityClaimsKeptOnReload(t *testing.T) {
	verifier := identityClaimsTestVerifier(t, []string{"tenant"})

	// A reload with another list, and then with none, does not change the start-time list.
	apply, discard, err := verifier.PrepareReload(VerifierConfig{
		HMACSecretKey:  filterTemplateTestSecret,
		IdentityClaims: []string{"beta"},
	})
	require.NoError(t, err)
	apply()
	discard()
	require.Equal(t, []string{"tenant"}, verifier.identityClaims)

	apply, discard, err = verifier.PrepareReload(VerifierConfig{HMACSecretKey: filterTemplateTestSecret})
	require.NoError(t, err)
	apply()
	discard()
	require.Equal(t, []string{"tenant"}, verifier.identityClaims)

	connectToken, err := verifier.VerifyConnectToken(signedRawConnectToken(t, `"tenant":"acme","beta":true`), false)
	require.NoError(t, err)
	require.Equal(t, `"tenant":"acme"`, string(connectToken.IdentityClaims))
}
