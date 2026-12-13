package client

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/centrifugal/centrifugo/v6/internal/accessrevoke"
	"github.com/centrifugal/centrifugo/v6/internal/config"
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
	"github.com/centrifugal/centrifugo/v6/internal/jwtverify"
	"github.com/centrifugal/centrifugo/v6/internal/rpcidentity"
	"github.com/centrifugal/centrifugo/v6/internal/rpcregistry"
	"github.com/centrifugal/centrifugo/v6/internal/tools"

	"github.com/centrifugal/centrifuge"
	"github.com/stretchr/testify/require"
)

// identityTestConfig returns the identity settings of the identity tests, with a 32 byte key. A registry which uses the
// identity credential needs them, or its validation refuses it.
func identityTestConfig() configtypes.RPCRegistryIdentity {
	return configtypes.RPCRegistryIdentity{
		Key:      strings.Repeat("k", 32),
		Kid:      "k1",
		Issuer:   "centrifugo",
		Audience: "internal",
	}
}

// identityTestSigner returns the signer of identityTestConfig.
func identityTestSigner(t *testing.T) *rpcidentity.Signer {
	t.Helper()
	signer, err := rpcidentity.NewSigner(identityTestConfig())
	require.NoError(t, err)
	require.NotNil(t, signer)
	return signer
}

// identityTestRegistry returns the registry config of the identity tests: the test registry, with the identity settings
// and the identity as the default credential of its methods.
func identityTestRegistry() configtypes.RPCRegistry {
	reg := registryTestRegistryConfig()
	reg.Identity = identityTestConfig()
	reg.Defaults.Credential = configtypes.RPCCredentialIdentity
	return reg
}

// newIdentityTestHandler returns a handler of cfg, which uses registry for RPC calls and signs identities with signer.
// The verifier copies the identity claims listed in identityClaims, and reads the auth class claim of cfg. drop is the
// drop_bearer_tokens flag of the handler. The access revocation store and the rate limits are set up, as the rebind tests
// set them up.
func newIdentityTestHandler(
	t *testing.T,
	cfg config.Config,
	registry *rpcregistry.Registry,
	identityClaims []string,
	signer *rpcidentity.Signer,
	drop bool,
) (*Handler, *accessrevoke.Store) {
	t.Helper()
	node := tools.NodeWithMemoryEngine()
	t.Cleanup(func() {
		_ = node.Shutdown(context.Background())
	})
	cfgContainer, err := config.NewContainer(cfg)
	require.NoError(t, err)
	verifier, err := jwtverify.NewTokenVerifierJWT(jwtverify.VerifierConfig{
		HMACSecretKey:  "secret",
		AuthClassClaim: cfg.RPC.Registry.AuthClassClaim,
		IdentityClaims: identityClaims,
	}, cfgContainer)
	require.NoError(t, err)
	h := NewHandler(node, cfgContainer, verifier, nil, &ProxyMap{})
	h.SetRPCRegistry(registry)
	h.SetRPCIdentity(signer, drop)
	require.NoError(t, h.setupRateLimit(cfgContainer.ConfigRef()))
	store := accessrevoke.NewStore(time.Minute)
	h.SetAccessRevoke(store, nil)
	return h, store
}

// identityParts returns the header and the payload of an identity value. The value is "Bearer " and the compact JWS. The
// signature is not checked here: the signer's tests check it.
func identityParts(t *testing.T, value string) (map[string]any, map[string]any) {
	t.Helper()
	require.True(t, strings.HasPrefix(value, "Bearer "), "the identity is forwarded as a bearer authorization")
	parts := strings.Split(strings.TrimPrefix(value, "Bearer "), ".")
	require.Len(t, parts, 3)
	return identitySegment(t, parts[0]), identitySegment(t, parts[1])
}

// identitySegment decodes one base64url segment of an identity into its JSON object.
func identitySegment(t *testing.T, segment string) map[string]any {
	t.Helper()
	raw, err := base64.RawURLEncoding.DecodeString(segment)
	require.NoError(t, err)
	var object map[string]any
	require.NoError(t, json.Unmarshal(raw, &object))
	return object
}

// TestRPCIdentityConnectSignsFromVerifiedToken checks that a connect with a token signs an identity from the verified
// token: the node claims, the token's iat and exp, and the listed claims, under the header of the signer.
func TestRPCIdentityConnectSignsFromVerifiedToken(t *testing.T) {
	now := time.Now().Unix()
	reg := identityTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, []string{"tenant"}, identityTestSigner(t), false)

	token := getConnTokenWithClaims(t, map[string]any{"sub": "42", "iat": now - 10, "exp": now + 3600, "tenant": "acme"})
	reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
		ClientID: "c1",
		Token:    token,
	}, nil, false)
	require.NoError(t, err)

	id := connectReplyIdentity(t, reply)
	require.NotNil(t, id.registryIdentity)
	require.Equal(t, now+3600, id.exp)
	header, payload := identityParts(t, *id.registryIdentity)
	require.Equal(t, "HS256", header["alg"])
	require.Equal(t, "identity+jwt", header["typ"])
	require.Equal(t, "k1", header["kid"])
	require.Equal(t, "centrifugo", payload["iss"])
	require.Equal(t, "internal", payload["aud"])
	require.Equal(t, "42", payload["sub"])
	require.Equal(t, float64(now-10), payload["iat"])
	require.Equal(t, float64(now+3600), payload["exp"])
	require.Equal(t, "acme", payload["tenant"])
}

// TestRPCIdentityDropBearerKeepsNoToken checks the memory rule: a connection keeps its identity, and with
// drop_bearer_tokens it keeps no raw token. Without the flag it keeps both.
func TestRPCIdentityDropBearerKeepsNoToken(t *testing.T) {
	tests := []struct {
		name      string
		drop      bool
		wantToken bool
	}{
		{name: "keeps the token", drop: false, wantToken: true},
		{name: "drops the token", drop: true, wantToken: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			reg := identityTestRegistry()
			registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
			cfg := config.DefaultConfig()
			cfg.RPC.Registry = reg
			h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), tt.drop)

			token := getConnTokenHS("42", 0)
			reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
				ClientID: "c1",
				Token:    token,
			}, nil, false)
			require.NoError(t, err)

			id := connectReplyIdentity(t, reply)
			require.NotNil(t, id.registryIdentity)
			if tt.wantToken {
				require.Equal(t, "Bearer "+token, id.bearer)
			} else {
				require.Empty(t, id.bearer)
			}
		})
	}
}

// TestRPCIdentityRefreshSameIdentitySignsAgain checks that a refresh which keeps the identity of the connection signs it
// again from the new token: its iat, its exp and its listed claims.
func TestRPCIdentityRefreshSameIdentitySignsAgain(t *testing.T) {
	now := time.Now().Unix()
	reg := identityTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, []string{"tenant"}, identityTestSigner(t), false)

	reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
		ClientID: "c1",
		Token:    getConnTokenWithClaims(t, map[string]any{"sub": "42", "iat": now - 10, "exp": now + 3600, "tenant": "acme"}),
	}, nil, false)
	require.NoError(t, err)
	client := newRegistryTestClient("c1", "42", reply.Context, reply.Storage)

	refreshed := now + 7200
	_, _, err = h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: getConnTokenWithClaims(t, map[string]any{"sub": "42", "iat": now - 5, "exp": refreshed, "tenant": "beta"}),
	}, nil)
	require.NoError(t, err)

	id := connStateOf(client).identity.Load()
	require.Equal(t, refreshed, id.exp)
	require.NotNil(t, id.registryIdentity)
	_, payload := identityParts(t, *id.registryIdentity)
	require.Equal(t, float64(now-5), payload["iat"])
	require.Equal(t, float64(refreshed), payload["exp"])
	require.Equal(t, "beta", payload["tenant"])
}

// TestRPCIdentityRebindSignsAgainWithSubAndClass checks that a rebind signs the identity of the token it moves to: a
// pending_2fa connection which becomes authenticated carries its user and the authenticated class.
func TestRPCIdentityRebindSignsAgainWithSubAndClass(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := newRebindTestConfig(configtypes.Rebind{Enabled: true}, configtypes.RateLimitUserCommand{})
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	client, state := newRebindTestClientWithToken("", "42", "pending_2fa")

	_, _, err := h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: rebindTestToken(t, "42", "authenticated", revokeTestOtherUUID, nil),
	}, nil)
	require.NoError(t, err)
	require.Len(t, state.rebinds, 1)

	id := connStateOf(client).identity.Load()
	require.Equal(t, rpcregistry.AuthClassAuthenticated, id.class)
	require.NotNil(t, id.registryIdentity)
	_, payload := identityParts(t, *id.registryIdentity)
	require.Equal(t, "42", payload["sub"])
	require.Equal(t, "authenticated", payload["auth_class"])
}

// TestRPCIdentityAnonymousRebindGetsIdentity checks that an anonymous connection which a token rebinds to a user gets an
// identity, as it gets the bearer, and that it keeps its anonymous origin.
func TestRPCIdentityAnonymousRebindGetsIdentity(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := newRebindTestConfig(configtypes.Rebind{Enabled: true}, configtypes.RateLimitUserCommand{})
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	client, _ := newAccountTestClient("anonymous")

	_, _, err := h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: rebindTestToken(t, "42", "authenticated", revokeTestOtherUUID, nil),
	}, nil)
	require.NoError(t, err)

	id := connStateOf(client).identity.Load()
	require.Equal(t, originAnonymous, id.origin)
	require.NotNil(t, id.registryIdentity)
	_, payload := identityParts(t, *id.registryIdentity)
	require.Equal(t, "42", payload["sub"])
	require.Equal(t, "authenticated", payload["auth_class"])
}

// TestRPCIdentityLogoutSignsAnonymousClass checks that a logout which allow_downgrade keeps signs the identity as
// anonymous: it has no user, and its class is anonymous. The connection then calls no method above anonymous.
func TestRPCIdentityLogoutSignsAnonymousClass(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	backend := newRegistryTestBackend(t)
	registry := startRegistryTestRegistry(t, reg, backend)
	cfg := newRebindTestConfig(configtypes.Rebind{Enabled: true, AllowDowngrade: true}, configtypes.RateLimitUserCommand{})
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	client, _ := newRebindTestClientWithToken("42", "42", "authenticated")

	_, _, err := h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: rebindTestToken(t, "", "anonymous", revokeTestOtherUUID, nil),
	}, nil)
	require.NoError(t, err)

	id := connStateOf(client).identity.Load()
	require.Equal(t, rpcregistry.AuthClassAnonymous, id.class)
	require.NotNil(t, id.registryIdentity)
	_, payload := identityParts(t, *id.registryIdentity)
	require.NotContains(t, payload, "sub")
	require.Equal(t, "anonymous", payload["auth_class"])

	_, err = h.OnRPC(client, centrifuge.RPCEvent{Method: "users.get", Data: []byte("x")}, nil)
	require.Equal(t, uint32(103), requireProtocolError(t, err).Code)
	require.Empty(t, backend.Calls())
}

// TestRPCIdentityRejectedRefreshRestoresIdentity checks that a refresh which the access revocation rejects, after its
// identity was stored, puts the previous identity back, with its signed value.
func TestRPCIdentityRejectedRefreshRestoresIdentity(t *testing.T) {
	reg := identityTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, store := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	now := time.Now().Unix()

	reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
		ClientID: "c1",
		Token:    getConnTokenWithClaims(t, map[string]any{"sub": "42", "jti": revokeTestUUID, "iat": now - 10}),
	}, nil, false)
	require.NoError(t, err)
	client := newRegistryTestClient("c1", "42", reply.Context, reply.Storage)
	prev := connStateOf(client).identity.Load()
	require.NotNil(t, prev.registryIdentity)

	require.NoError(t, store.RevokeSession(revokeTestOtherUUID, now, 0, nil))
	refreshed, _, err := h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: getConnTokenWithClaims(t, map[string]any{"sub": "42", "jti": revokeTestOtherUUID, "iat": now - 5}),
	}, nil)
	// A revoked refresh token is answered as expired, without an error, see refreshRevokeReply.
	require.NoError(t, err)
	require.True(t, refreshed.Expired)
	require.Same(t, prev, connStateOf(client).identity.Load())
}

// TestRPCIdentityFailedRebindRestoresIdentity checks that a rebind which Core refuses puts the previous identity back,
// with the signed value it held.
func TestRPCIdentityFailedRebindRestoresIdentity(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := newRebindTestConfig(configtypes.Rebind{Enabled: true}, configtypes.RateLimitUserCommand{})
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	client, state := newRebindTestClientWithToken("", "42", "pending_2fa")
	previous := "Bearer previous-identity"
	prev := nextIdentity(nil, originToken, rpcregistry.AuthClassPending2FA, rebindTestClaim, "", &previous, jwtverify.ConnectToken{UserID: "42"})
	state.record.identity.Store(prev)
	state.rebindErr = errors.New("rebind refused")

	_, _, err := h.OnRefresh(client, centrifuge.RefreshEvent{
		Token: rebindTestToken(t, "42", "authenticated", revokeTestOtherUUID, nil),
	}, nil)
	require.Error(t, err)
	require.Len(t, state.rebinds, 1)
	require.Same(t, prev, connStateOf(client).identity.Load())
	require.Equal(t, previous, *connStateOf(client).identity.Load().registryIdentity)
}

// TestRPCIdentitySigningErrorChangesNothing checks that a rebind whose identity can't be signed leaves the connection as
// it was: its identity and its Core user do not move, nothing is rebound, and the client gets the internal error.
func TestRPCIdentitySigningErrorChangesNothing(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := newRebindTestConfig(configtypes.Rebind{Enabled: true}, configtypes.RateLimitUserCommand{})
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)
	client, state := newRebindTestClientWithToken("", "", "pending_2fa")
	prev := state.record.identity.Load()

	// The Sign of the identity refuses a user ID which is not valid UTF-8, so the rebind fails before anything moves.
	_, _, err := h.onRefreshRebind(client, state.record, "token", jwtverify.ConnectToken{UserID: "\xff"}, rpcregistry.AuthClassAuthenticated)
	require.Equal(t, centrifuge.ErrorInternal, err)
	require.Same(t, prev, state.record.identity.Load())
	require.Empty(t, state.rebinds)
	require.Empty(t, state.user)
}

// TestRPCIdentityRefreshProxyKeepsSignedValue checks that a move of the identity by a refresh proxy keeps the signed
// value and the exp of the connection, as the proxy returns no token of this server.
func TestRPCIdentityRefreshProxyKeepsSignedValue(t *testing.T) {
	h, _ := newRebindTestHandler(t, configtypes.Rebind{Enabled: true}, false)
	client, state := newRebindTestClient("42", "authenticated")
	signed := "Bearer signed-identity"
	state.record.identity.Store(nextIdentity(nil, originToken, rpcregistry.AuthClassAuthenticated, rebindTestClaim, "", &signed,
		jwtverify.ConnectToken{UserID: "42", TokenExp: 1900000000}))
	before := state.record.identity.Load()

	moved := accessrevoke.Identity(revokeTestOtherUUID, 0, time.Now().Unix()-10)
	h.moveProxyIdentity(client, state.record, moved)

	after := state.record.identity.Load()
	require.Equal(t, moved, after.identity)
	require.NotNil(t, after.registryIdentity)
	require.Equal(t, signed, *after.registryIdentity)
	require.Equal(t, before.exp, after.exp)
}

// TestRPCIdentityProxyAndAnonymousHaveNoIdentity checks that a connection made through a connect proxy, and an anonymous
// connection which holds no token, keep no identity, as they forward no bearer today.
func TestRPCIdentityProxyAndAnonymousHaveNoIdentity(t *testing.T) {
	reg := identityTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)

	tests := []struct {
		name   string
		origin connOrigin
		creds  *centrifuge.Credentials
	}{
		{name: "connect proxy", origin: originProxy, creds: &centrifuge.Credentials{UserID: "42"}},
		{name: "anonymous", origin: originAnonymous},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rec, err := h.connectRecord(h.cfgContainer.ConfigRef(), map[string]any{}, tt.origin, "", jwtverify.ConnectToken{}, tt.creds)
			require.NoError(t, err)
			require.NotNil(t, rec)
			id := rec.identity.Load()
			require.Equal(t, tt.origin, id.origin)
			require.Nil(t, id.registryIdentity)
			require.Empty(t, id.bearer)
			require.Zero(t, id.exp)
		})
	}
}

// TestRPCIdentityKeepsAuthClassUnderOtherClaim checks that an identity signed under an auth class claim keeps its
// auth_class, and that the record of the connection holds the claim it was signed under, so a connection whose claim is
// not that one is anonymous to the registry.
func TestRPCIdentityKeepsAuthClassUnderOtherClaim(t *testing.T) {
	reg := registryAuthClassTestRegistry()
	registry := startRegistryTestRegistry(t, reg, newRegistryTestBackend(t))
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)

	reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
		ClientID: "c1",
		Token:    getConnTokenWithClaims(t, map[string]any{"sub": "42", "auth_class": "pending_2fa"}),
	}, nil, false)
	require.NoError(t, err)

	id := connectReplyIdentity(t, reply)
	require.NotNil(t, id.registryIdentity)
	_, payload := identityParts(t, *id.registryIdentity)
	require.Equal(t, "pending_2fa", payload["auth_class"])
	require.Equal(t, rpcregistry.AuthClassAnonymous, effectiveClass(id, "other_claim", ""))
}

// TestRPCIdentityRefusesExpiredIdentityOnly checks that refuse_expired_tokens applies to a connection which keeps only its
// identity: once the token's exp has passed, the call is refused and no call reaches the backend.
func TestRPCIdentityRefusesExpiredIdentityOnly(t *testing.T) {
	reg := expiryTestRegistry(true)
	reg.Identity = identityTestConfig()
	reg.Defaults.Credential = configtypes.RPCCredentialIdentity
	backend := newRegistryTestBackend(t)
	registry := startRegistryTestRegistry(t, reg, backend)
	cfg := config.DefaultConfig()
	cfg.Client.RefreshLead = configtypes.Duration(60 * time.Second)
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), true)

	exp := time.Now().Unix() + 2
	client := expiryTestClient(t, h, "c1", expiryTestToken(t, "42", exp, 0), "")
	require.Empty(t, connStateOf(client).identity.Load().bearer)
	waitUntilUnix(t, exp)

	_, err := h.OnRPC(client, centrifuge.RPCEvent{Method: "users.get", Data: []byte("x")}, nil)
	require.Equal(t, uint32(109), requireProtocolError(t, err).Code)
	require.Empty(t, backend.Calls())
}

// TestRPCIdentityCredentialSelection checks which credential each method forwards: the method's own credential wins,
// then its target's, then the defaults', then the bearer. An anonymous method forwards none.
func TestRPCIdentityCredentialSelection(t *testing.T) {
	reg := identityTestRegistry()
	reg.Targets = append(reg.Targets, configtypes.RPCTarget{
		Name:       "legacy",
		Endpoint:   "dns:///backend.example:9000",
		Credential: configtypes.RPCCredentialBearer,
	})
	reg.Methods = append(reg.Methods,
		configtypes.RPCMethod{Method: "users.legacy", GRPCMethod: registryTestBackendMethod, Target: "legacy"},
		configtypes.RPCMethod{Method: "users.bearer", GRPCMethod: registryTestBackendMethod, Target: "backend", Credential: configtypes.RPCCredentialBearer},
		configtypes.RPCMethod{Method: "users.identity", GRPCMethod: registryTestBackendMethod, Target: "legacy", Credential: configtypes.RPCCredentialIdentity},
	)
	backend := newRegistryTestBackend(t)
	registry := startRegistryTestRegistry(t, reg, backend)
	cfg := config.DefaultConfig()
	cfg.RPC.Registry = reg
	h, _ := newIdentityTestHandler(t, cfg, registry, nil, identityTestSigner(t), false)

	token := getConnTokenHS("42", 0)
	reply, err := h.OnClientConnecting(context.Background(), centrifuge.ConnectEvent{
		ClientID: "c1",
		Token:    token,
	}, nil, false)
	require.NoError(t, err)
	client := newRegistryTestClient("c1", "42", reply.Context, reply.Storage)

	for _, method := range []string{"users.get", "users.legacy", "users.bearer", "users.identity", "system.config"} {
		_, err = h.OnRPC(client, centrifuge.RPCEvent{Method: method, Data: []byte("x")}, nil)
		require.NoError(t, err, method)
	}

	calls := backend.Calls()
	require.Len(t, calls, 5)
	// users.get inherits the identity from the defaults.
	inherited := calls[0].Metadata.Get("authorization")
	require.Len(t, inherited, 1)
	require.NotEqual(t, "Bearer "+token, inherited[0])
	_, payload := identityParts(t, inherited[0])
	require.Equal(t, "42", payload["sub"])
	// users.legacy inherits the bearer from its target, and users.bearer has it from its own method.
	require.Equal(t, []string{"Bearer " + token}, calls[1].Metadata.Get("authorization"))
	require.Equal(t, []string{"Bearer " + token}, calls[2].Metadata.Get("authorization"))
	// users.identity takes the identity from its own method, over the bearer of its target.
	own := calls[3].Metadata.Get("authorization")
	require.Len(t, own, 1)
	_, payload = identityParts(t, own[0])
	require.Equal(t, "42", payload["sub"])
	// An anonymous method forwards no credential.
	require.Empty(t, calls[4].Metadata.Get("authorization"))
}

// TestRPCIdentityDedupPathForwardsIdentity checks that a call which runs through the exactly-once path forwards the
// identity of its method, as a call without a msg_id does.
func TestRPCIdentityDedupPathForwardsIdentity(t *testing.T) {
	reg := dedupRegistryConfig()
	reg.Identity = identityTestConfig()
	reg.Defaults.Credential = configtypes.RPCCredentialIdentity
	backend := newDedupBackend(t)
	h := newDedupHandler(t, reg, backend)
	h.SetRPCIdentity(identityTestSigner(t), false)

	token := getConnTokenHS("42", 0)
	client := expiryTestClient(t, h, "c1", token, testInstance)
	_, err := dedupCall(h, client, "users.put", dedupMsgID(3), "put")
	require.NoError(t, err)

	calls := backend.Calls()
	require.Len(t, calls, 1)
	authorization := calls[0].Metadata.Get("authorization")
	require.Len(t, authorization, 1)
	require.NotEqual(t, "Bearer "+token, authorization[0])
	_, payload := identityParts(t, authorization[0])
	require.Equal(t, "42", payload["sub"])
}
