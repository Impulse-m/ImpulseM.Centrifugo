package rpcregistry

import (
	"github.com/centrifugal/centrifugo/v6/internal/configtypes"
)

// Credential is what a call of a method forwards as its authorization. The zero value is CredentialBearer.
type Credential uint8

const (
	CredentialBearer Credential = iota
	CredentialIdentity
)

// resolveCredential returns the credential of a method from its config, the target of the method and the defaults.
// Validation has already refused unknown values, so every value other than identity is bearer.
func resolveCredential(def configtypes.RPCMethod, target configtypes.RPCTarget, defaults configtypes.RPCMethodDefaults) Credential {
	if configtypes.ResolveRPCMethodCredential(def, target, defaults) == configtypes.RPCCredentialIdentity {
		return CredentialIdentity
	}
	return CredentialBearer
}
