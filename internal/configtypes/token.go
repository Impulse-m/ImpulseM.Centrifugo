package configtypes

import (
	"encoding/json"
	"errors"
	"fmt"
)

// Ed25519PublicKey is a static Ed25519 public key used to validate EdDSA tokens.
type Ed25519PublicKey struct {
	// KID is a key ID. EdDSA token selects the key by its kid header. Required when more than one key is configured.
	KID string `mapstructure:"kid" json:"kid" envconfig:"kid" yaml:"kid" toml:"kid" expose:"full" doc:"A key ID. EdDSA token selects the key by its kid header. Required when more than one key is configured."`
	// PublicKey is a PEM encoded Ed25519 public key (PKIX "PUBLIC KEY").
	PublicKey string `mapstructure:"public_key" json:"public_key" envconfig:"public_key" yaml:"public_key" toml:"public_key" expose:"full" doc:"A PEM encoded Ed25519 public key (PKIX 'PUBLIC KEY')."`
}

type Ed25519PublicKeys []Ed25519PublicKey

// Decode to implement the envconfig.Decoder interface
func (d *Ed25519PublicKeys) Decode(value string) error {
	if value == "" {
		// If the value is empty, leave the slice as it is.
		return nil
	}
	if err := json.Unmarshal([]byte(value), d); err != nil {
		return fmt.Errorf("failed to unmarshal JSON array: %w", err)
	}
	return nil
}

// MLDSAPublicKey is a static ML-DSA public key used to validate tokens signed with ML-DSA (RFC 9964).
type MLDSAPublicKey struct {
	// KID is a key ID. ML-DSA token selects the key by its kid header. Required when more than one key is configured.
	KID string `mapstructure:"kid" json:"kid" envconfig:"kid" yaml:"kid" toml:"kid" expose:"full" doc:"A key ID. ML-DSA token selects the key by its kid header. Required when more than one key is configured."`
	// PublicKey is a PEM encoded ML-DSA-44, ML-DSA-65 or ML-DSA-87 public key (PKIX "PUBLIC KEY").
	PublicKey string `mapstructure:"public_key" json:"public_key" envconfig:"public_key" yaml:"public_key" toml:"public_key" expose:"full" doc:"A PEM encoded ML-DSA-44, ML-DSA-65 or ML-DSA-87 public key (PKIX 'PUBLIC KEY')."`
}

type MLDSAPublicKeys []MLDSAPublicKey

// Decode to implement the envconfig.Decoder interface. The error does not repeat the value: it is a key.
func (d *MLDSAPublicKeys) Decode(value string) error {
	if value == "" {
		// If the value is empty, leave the slice as it is.
		return nil
	}
	if err := json.Unmarshal([]byte(value), d); err != nil {
		return errors.New("failed to unmarshal JSON array of ML-DSA public keys")
	}
	return nil
}
