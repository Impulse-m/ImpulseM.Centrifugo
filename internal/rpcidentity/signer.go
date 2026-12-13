package rpcidentity

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"unicode/utf8"

	"github.com/centrifugal/centrifugo/v6/internal/configtypes"

	"github.com/cristalhq/jwt/v5"
)

// Signer signs the identity credential of connections. It is immutable and safe for concurrent use.
type Signer struct {
	// headerPart is the base64url form of the header. The header is the same for every identity of the node, so it is
	// computed once in NewSigner.
	headerPart string
	issuer     string
	audience   string
	signer     jwt.Signer
}

// NewSigner returns the signer of cfg, or nil and no error when cfg.Key is empty, which means the identity is off.
func NewSigner(cfg configtypes.RPCRegistryIdentity) (*Signer, error) {
	if cfg.Key == "" {
		return nil, nil
	}
	if cfg.Kid == "" || cfg.Issuer == "" || cfg.Audience == "" {
		return nil, errors.New("rpcidentity: kid, issuer and audience are required with key")
	}
	if !utf8.ValidString(cfg.Issuer) {
		return nil, errors.New("rpcidentity: issuer is not valid UTF-8")
	}
	if !utf8.ValidString(cfg.Audience) {
		return nil, errors.New("rpcidentity: audience is not valid UTF-8")
	}

	var header bytes.Buffer
	header.WriteString(`{"alg":"HS256","typ":"identity+jwt","kid":`)
	if err := appendJSONString(&header, "kid", cfg.Kid); err != nil {
		return nil, err
	}
	header.WriteByte('}')

	signer, err := jwt.NewSignerHS(jwt.HS256, []byte(cfg.Key))
	if err != nil {
		return nil, fmt.Errorf("rpcidentity: creating HS256 signer: %w", err)
	}

	s := &Signer{
		headerPart: base64.RawURLEncoding.EncodeToString(header.Bytes()),
		issuer:     cfg.Issuer,
		audience:   cfg.Audience,
		signer:     signer,
	}
	return s, nil
}

// Sign returns the authorization header value of an identity: "Bearer " followed by the compact HS256 JWS. user is the
// user ID of the connection, "" for none. authClass is the auth class name, "" when the class was not derived under an
// auth class claim. iat and exp are the token's iat and JWT exp, 0 for none. claims is the JSON fragment of the copied
// claims, without braces and without a leading comma, and empty for none. The fragment is written unchanged, so the
// caller must pass valid JSON.
func (s *Signer) Sign(user string, authClass string, iat int64, exp int64, claims []byte) (string, error) {
	var payload bytes.Buffer
	payload.WriteString(`{"iss":`)
	if err := appendJSONString(&payload, "issuer", s.issuer); err != nil {
		return "", err
	}
	payload.WriteString(`,"aud":`)
	if err := appendJSONString(&payload, "audience", s.audience); err != nil {
		return "", err
	}
	if user != "" {
		payload.WriteString(`,"sub":`)
		if err := appendJSONString(&payload, "user ID", user); err != nil {
			return "", err
		}
	}
	if authClass != "" {
		payload.WriteString(`,"auth_class":`)
		if err := appendJSONString(&payload, "auth class", authClass); err != nil {
			return "", err
		}
	}
	if iat != 0 {
		payload.WriteString(`,"iat":`)
		payload.WriteString(strconv.FormatInt(iat, 10))
	}
	if exp != 0 {
		payload.WriteString(`,"exp":`)
		payload.WriteString(strconv.FormatInt(exp, 10))
	}
	if len(claims) > 0 {
		payload.WriteByte(',')
		payload.Write(claims)
	}
	payload.WriteByte('}')

	signingInput := s.headerPart + "." + base64.RawURLEncoding.EncodeToString(payload.Bytes())
	signature, err := s.signer.Sign([]byte(signingInput))
	if err != nil {
		return "", fmt.Errorf("rpcidentity: signing: %w", err)
	}
	return "Bearer " + signingInput + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}

// appendJSONString writes value to buf as a JSON string. HTML escaping is off, so <, > and & stay as they are. A value
// which is not valid UTF-8 is an error, because the encoder would replace its bytes. The error names the field, never
// the value.
func appendJSONString(buf *bytes.Buffer, name string, value string) error {
	if !utf8.ValidString(value) {
		return fmt.Errorf("rpcidentity: %s is not valid UTF-8", name)
	}
	encoder := json.NewEncoder(buf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(value); err != nil {
		return fmt.Errorf("rpcidentity: encoding %s: %w", name, err)
	}
	// Encode always ends the value with a newline, which is not part of the JSON string.
	buf.Truncate(buf.Len() - 1)
	return nil
}
