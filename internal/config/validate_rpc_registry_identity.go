package config

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// rpcRegistryIdentityKeyMinBytes is the shortest identity key: the HS256 minimum of RFC 7518 section 3.2.
const rpcRegistryIdentityKeyMinBytes = 32

// validateRPCRegistryIdentity checks rpc.registry.identity. It runs whether or not the registry is enabled.
func validateRPCRegistryIdentity(c Config) error {
	identity := c.RPC.Registry.Identity
	if identity.Key == "" {
		return validateRPCRegistryIdentityWithoutKey(identity)
	}
	if len(identity.Key) < rpcRegistryIdentityKeyMinBytes {
		return fmt.Errorf("rpc.registry.identity.key: must be at least %d bytes, got %d", rpcRegistryIdentityKeyMinBytes, len(identity.Key))
	}
	if identity.Kid == "" {
		return errors.New("rpc.registry.identity.kid: must be set with rpc.registry.identity.key")
	}
	if !rpcRegistryMethodRe.MatchString(identity.Kid) {
		return fmt.Errorf("rpc.registry.identity.kid: must match %s", rpcRegistryMethodRe.String())
	}
	if identity.Issuer == "" {
		return errors.New("rpc.registry.identity.issuer: must be set with rpc.registry.identity.key")
	}
	if identity.Audience == "" {
		return errors.New("rpc.registry.identity.audience: must be set with rpc.registry.identity.key")
	}
	err := validateRPCIdentityClaims(identity.Claims)
	if err != nil {
		return err
	}
	if c.Client.Insecure {
		return errors.New("rpc.registry.identity.key: can't be used with client.insecure")
	}
	if c.Client.InsecureSkipTokenSignatureVerify {
		return errors.New("rpc.registry.identity.key: can't be used with client.insecure_skip_token_signature_verify")
	}
	return validateRPCRegistryIdentityKeyReuse(c, identity.Key)
}

// validateRPCRegistryIdentityWithoutKey checks that no other identity field is set when the key is not set.
func validateRPCRegistryIdentityWithoutKey(identity configtypes.RPCRegistryIdentity) error {
	fields := []struct {
		name string
		set  bool
	}{
		{name: "kid", set: identity.Kid != ""},
		{name: "issuer", set: identity.Issuer != ""},
		{name: "audience", set: identity.Audience != ""},
		{name: "claims", set: len(identity.Claims) > 0},
		{name: "drop_bearer_tokens", set: identity.DropBearerTokens},
	}
	for _, field := range fields {
		if field.set {
			return fmt.Errorf("rpc.registry.identity.%s: needs rpc.registry.identity.key", field.name)
		}
	}
	return nil
}

// validateRPCIdentityClaims checks the claims copied into an identity. Each name matches the name pattern, is not one
// the node sets itself, and occurs once. The pattern is what lets the names be written between quotes without escaping.
func validateRPCIdentityClaims(claims []string) error {
	seen := make(map[string]struct{}, len(claims))
	for _, claim := range claims {
		if !rpcRegistryMethodRe.MatchString(claim) {
			return fmt.Errorf("rpc.registry.identity.claims: each name must match %s", rpcRegistryMethodRe.String())
		}
		if slices.Contains(configtypes.RPCIdentityReservedClaims, claim) {
			return fmt.Errorf("rpc.registry.identity.claims: %s is set by the node and can't be listed", claim)
		}
		_, exists := seen[claim]
		if exists {
			return fmt.Errorf("rpc.registry.identity.claims: duplicate claim %s", claim)
		}
		seen[claim] = struct{}{}
	}
	return nil
}

// validateRPCRegistryIdentityKeyReuse checks that the identity key differs from every HMAC secret the node verifies
// tokens with. Otherwise an identity would verify as one of those tokens. Empty secrets are not in use, so they are skipped.
func validateRPCRegistryIdentityKeyReuse(c Config, key string) error {
	secrets := []struct {
		path  string
		value string
	}{
		{path: "client.token.hmac_secret_key", value: c.Client.Token.HMACSecretKey},
		{path: "client.token.hmac_previous_secret_key", value: c.Client.Token.HMACPreviousSecretKey},
		{path: "client.subscription_token.token.hmac_secret_key", value: c.Client.SubscriptionToken.Token.HMACSecretKey},
		{path: "client.subscription_token.token.hmac_previous_secret_key", value: c.Client.SubscriptionToken.Token.HMACPreviousSecretKey},
		{path: "shared_poll.hmac_secret_key", value: c.SharedPoll.HMACSecretKey},
		{path: "shared_poll.hmac_previous_secret_key", value: c.SharedPoll.HMACPreviousSecretKey},
		{path: "admin.secret", value: c.Admin.Secret},
	}
	for _, secret := range secrets {
		if secret.value != "" && secret.value == key {
			return fmt.Errorf("rpc.registry.identity.key: must differ from %s", secret.path)
		}
	}
	return nil
}

// CheckRPCRegistryIdentityReload refuses a reload whose rpc.registry.identity differs from the running one. The error
// names the changed fields, never their values.
func CheckRPCRegistryIdentityReload(oldCfg Config, newCfg Config) error {
	oldIdentity := oldCfg.RPC.Registry.Identity
	newIdentity := newCfg.RPC.Registry.Identity
	var changed []string
	if oldIdentity.Key != newIdentity.Key {
		changed = append(changed, "key")
	}
	if oldIdentity.Kid != newIdentity.Kid {
		changed = append(changed, "kid")
	}
	if oldIdentity.Issuer != newIdentity.Issuer {
		changed = append(changed, "issuer")
	}
	if oldIdentity.Audience != newIdentity.Audience {
		changed = append(changed, "audience")
	}
	if !slices.Equal(oldIdentity.Claims, newIdentity.Claims) {
		changed = append(changed, "claims")
	}
	if oldIdentity.DropBearerTokens != newIdentity.DropBearerTokens {
		changed = append(changed, "drop_bearer_tokens")
	}
	if len(changed) == 0 {
		return nil
	}
	return fmt.Errorf("rpc.registry.identity: can't change on reload, a restart applies it; changed: %s", strings.Join(changed, ", "))
}

// validateRPCRegistryCredentials checks the credential fields of a registry file against reg.Identity.
// It has the signature of the checks in validateRPCRegistryLimits and is added to that list.
func validateRPCRegistryCredentials(reg configtypes.RPCRegistry, file configtypes.RPCRegistryFile) error {
	identityKey := reg.Identity.Key
	err := validateRPCCredential("rpc registry: defaults: credential", file.Defaults.Credential, identityKey)
	if err != nil {
		return err
	}
	targets := rpcTargetsByName(file)
	for _, target := range file.Targets {
		err = validateRPCCredential(fmt.Sprintf("rpc registry target %q: credential", target.Name), target.Credential, identityKey)
		if err != nil {
			return err
		}
	}
	for _, method := range file.Methods {
		err = validateRPCCredential(fmt.Sprintf("rpc registry method %q: credential", method.Method), method.Credential, identityKey)
		if err != nil {
			return err
		}
	}
	if !reg.Identity.DropBearerTokens {
		return nil
	}
	for _, method := range file.Methods {
		authClass := method.AuthClass
		if authClass == "" {
			authClass = file.Defaults.AuthClass
		}
		if authClass == configtypes.RPCAuthClassAnonymous {
			continue
		}
		credential := configtypes.ResolveRPCMethodCredential(method, targets[method.Target], file.Defaults)
		if credential != configtypes.RPCCredentialIdentity {
			return fmt.Errorf("rpc registry method %q: credential: must resolve to identity, as rpc.registry.identity.drop_bearer_tokens keeps no token", method.Method)
		}
	}
	return nil
}

// validateRPCCredential checks one credential field, which is empty, bearer or identity. Identity needs the identity key.
func validateRPCCredential(label string, credential string, identityKey string) error {
	switch credential {
	case "", configtypes.RPCCredentialBearer:
		return nil
	case configtypes.RPCCredentialIdentity:
		if identityKey == "" {
			return fmt.Errorf("%s: identity needs rpc.registry.identity.key", label)
		}
		return nil
	}
	return fmt.Errorf("%s: unknown credential %q", label, credential)
}
