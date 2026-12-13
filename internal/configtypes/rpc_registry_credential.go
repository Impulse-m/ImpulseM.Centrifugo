package configtypes

import (
	"cmp"
)

// RPCIdentityReservedClaims are the claims the node sets itself in an identity. They can't be listed in claims.
var RPCIdentityReservedClaims = []string{"iss", "aud", "sub", "auth_class", "iat", "exp", "nbf"}

// ResolveRPCMethodCredential returns the credential of method: the first non-empty of method, target and defaults,
// else RPCCredentialBearer. It is the lookup order of ResolveRPCMethodLimits.
func ResolveRPCMethodCredential(method RPCMethod, target RPCTarget, defaults RPCMethodDefaults) string {
	return cmp.Or(
		method.Credential,
		target.Credential,
		defaults.Credential,
		RPCCredentialBearer,
	)
}
