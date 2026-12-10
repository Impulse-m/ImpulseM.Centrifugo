package jwtutils

import (
	"crypto/mldsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
)

var errNotMLDSAPublicKey = errors.New("key is not a valid ML-DSA public key")

// ParseMLDSAPublicKeyFromPEM parses PEM encoded PKIX ML-DSA public key.
func ParseMLDSAPublicKeyFromPEM(key []byte) (*mldsa.PublicKey, error) {
	block, _ := pem.Decode(key)
	if block == nil {
		return nil, errKeyMustBePEMEncoded
	}
	parsedKey, err := x509.ParsePKIXPublicKey(block.Bytes)
	if err != nil {
		cert, certErr := x509.ParseCertificate(block.Bytes)
		if certErr != nil {
			return nil, err
		}
		parsedKey = cert.PublicKey
	}
	pkey, ok := parsedKey.(*mldsa.PublicKey)
	if !ok {
		return nil, errNotMLDSAPublicKey
	}
	return pkey, nil
}
