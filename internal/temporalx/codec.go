package temporalx

import (
	"bufio"
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"regexp"
	"strings"

	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"
	"google.golang.org/protobuf/proto"

	"flightbooking/internal/config"
)

// Why: everything a workflow receives or sends (Update arguments, activity
// inputs and results, query results, workflow inputs) is stored in Temporal's
// history. Without encryption the payment code would sit there in plain text,
// readable in the Temporal UI, the CLI and the database. The codec encrypts
// every payload in the REST server and the worker before it leaves the process,
// so the Temporal server only ever stores and forwards ciphertext.
//
// Failure messages and stack traces are encrypted too, by the failure
// converter (NewFailureConverter), which every client and worker here uses.
//
// NOT encrypted: workflow IDs, Update IDs, activity and update names, and
// search attributes (Temporal reads them). None of them may hold a secret.

const (
	// EncodingEncrypted marks a payload produced by EncryptionCodec.
	EncodingEncrypted = "binary/encrypted"
	// MetadataKeyID names the key that encrypted the payload, so keys can be rotated.
	MetadataKeyID = "encryption-key-id"

	keySize = 32 // AES-256
)

var keyIDPattern = regexp.MustCompile(`^[A-Za-z0-9._-]{1,64}$`)

// Keyring holds the encryption keys. The active key encrypts; every key in
// the ring can decrypt, so history written before a rotation stays readable.
type Keyring struct {
	activeID string
	keys     map[string]cipher.AEAD
}

// NewKeyring builds a keyring from raw 32-byte AES keys.
func NewKeyring(activeID string, keys map[string][]byte) (*Keyring, error) {
	if _, ok := keys[activeID]; !ok {
		return nil, fmt.Errorf("active key %q is not in the keyring", activeID)
	}
	k := &Keyring{activeID: activeID, keys: make(map[string]cipher.AEAD, len(keys))}
	for id, raw := range keys {
		if !keyIDPattern.MatchString(id) {
			return nil, fmt.Errorf("invalid key id %q (use 1-64 of A-Z a-z 0-9 . _ -)", id)
		}
		if len(raw) != keySize {
			return nil, fmt.Errorf("key %q must be %d bytes, got %d", id, keySize, len(raw))
		}
		block, err := aes.NewCipher(raw)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", id, err)
		}
		aead, err := cipher.NewGCM(block)
		if err != nil {
			return nil, fmt.Errorf("key %q: %w", id, err)
		}
		k.keys[id] = aead
	}
	return k, nil
}

// ParseKeyring reads the key file format: one "keyID:base64key" per line,
// '#' starts a comment. The FIRST key is the active one; the others are kept
// only to decrypt older history (rotation: put the new key on top).
func ParseKeyring(data []byte) (*Keyring, error) {
	keys := map[string][]byte{}
	activeID := ""
	sc := bufio.NewScanner(bytes.NewReader(data))
	for n := 1; sc.Scan(); n++ {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		id, b64, ok := strings.Cut(line, ":")
		if !ok {
			return nil, fmt.Errorf("line %d: want keyID:base64key", n)
		}
		id = strings.TrimSpace(id)
		if _, dup := keys[id]; dup {
			return nil, fmt.Errorf("line %d: duplicate key id %q", n, id)
		}
		raw, err := base64.StdEncoding.DecodeString(strings.TrimSpace(b64))
		if err != nil {
			return nil, fmt.Errorf("line %d: key %q is not valid base64", n, id) // never echo key material
		}
		keys[id] = raw
		if activeID == "" {
			activeID = id
		}
	}
	if err := sc.Err(); err != nil {
		return nil, err
	}
	if activeID == "" {
		return nil, errors.New("no keys found")
	}
	return NewKeyring(activeID, keys)
}

// LoadKeyring reads a key file (see ParseKeyring).
func LoadKeyring(path string) (*Keyring, error) {
	data, err := config.ReadSecretFile(path)
	if err != nil {
		return nil, err
	}
	k, err := ParseKeyring(data)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	return k, nil
}

// ActiveKeyID is the ID of the key used for new payloads (safe to log).
func (k *Keyring) ActiveKeyID() string { return k.activeID }

// EncryptionCodec encrypts each payload with AES-256-GCM. The key ID is bound
// as additional authenticated data, so neither the ciphertext nor its key ID
// can be changed without decryption failing.
type EncryptionCodec struct {
	keys *Keyring
	// allowPlaintext: accept payloads that were never encrypted (migration only).
	allowPlaintext bool
}

var _ converter.PayloadCodec = (*EncryptionCodec)(nil)

// NewEncryptionCodec returns a codec that uses the given keyring. It refuses
// payloads that are not encrypted: see AllowPlaintext.
func NewEncryptionCodec(keys *Keyring) *EncryptionCodec { return &EncryptionCodec{keys: keys} }

// AllowPlaintext makes Decode accept unencrypted payloads as they are. Only for
// reading history written before encryption was turned on: otherwise anyone who
// can reach the Temporal frontend could inject unencrypted inputs (encryption
// alone gives confidentiality; refusing plaintext is what makes it authentic).
func (c *EncryptionCodec) AllowPlaintext() *EncryptionCodec {
	c.allowPlaintext = true
	return c
}

// Encode encrypts every payload (its data AND its metadata) with the active key.
func (c *EncryptionCodec) Encode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	id := c.keys.activeID
	aead := c.keys.keys[id]
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		plain, err := proto.Marshal(p)
		if err != nil {
			return nil, fmt.Errorf("encode payload: %w", err)
		}
		nonce := make([]byte, aead.NonceSize())
		if _, err := rand.Read(nonce); err != nil {
			return nil, fmt.Errorf("encode payload: %w", err)
		}
		out[i] = &commonpb.Payload{
			Metadata: map[string][]byte{
				converter.MetadataEncoding: []byte(EncodingEncrypted),
				MetadataKeyID:              []byte(id),
			},
			Data: aead.Seal(nonce, nonce, plain, []byte(id)), // nonce || ciphertext || tag
		}
	}
	return out, nil
}

// Decode decrypts payloads made by Encode. A payload that was never encrypted
// is refused, unless AllowPlaintext was set (to read history written before
// encryption was turned on).
//
// The additional data binds the key ID only, so an encrypted payload copied
// from one workflow into another still decrypts. That is accepted: the threat
// model is "Temporal's storage is untrusted", and copying requires write
// access to the Temporal frontend, which also lets an attacker cancel or
// terminate workflows outright.
func (c *EncryptionCodec) Decode(payloads []*commonpb.Payload) ([]*commonpb.Payload, error) {
	out := make([]*commonpb.Payload, len(payloads))
	for i, p := range payloads {
		if string(p.GetMetadata()[converter.MetadataEncoding]) != EncodingEncrypted {
			if !c.allowPlaintext {
				return nil, errors.New("decode payload: refusing an unencrypted payload (set ALLOW_PLAINTEXT_PAYLOADS=true only to migrate old history)")
			}
			out[i] = p
			continue
		}
		id := string(p.GetMetadata()[MetadataKeyID])
		aead, ok := c.keys.keys[id]
		if !ok {
			return nil, fmt.Errorf("decode payload: unknown encryption key id %q", id)
		}
		data := p.GetData()
		if len(data) < aead.NonceSize()+aead.Overhead() {
			return nil, errors.New("decode payload: ciphertext too short")
		}
		n := aead.NonceSize()
		plain, err := aead.Open(nil, data[:n], data[n:], []byte(id))
		if err != nil {
			return nil, errors.New("decode payload: authentication failed (wrong key or tampered data)")
		}
		var orig commonpb.Payload
		if err := proto.Unmarshal(plain, &orig); err != nil {
			return nil, fmt.Errorf("decode payload: %w", err)
		}
		out[i] = &orig
	}
	return out, nil
}

// NewDataConverter wraps Temporal's default JSON converter with encryption.
// allowPlaintext is for migrating old, unencrypted history only.
func NewDataConverter(keys *Keyring, allowPlaintext bool) converter.DataConverter {
	codec := NewEncryptionCodec(keys)
	if allowPlaintext {
		codec.AllowPlaintext()
	}
	return converter.NewCodecDataConverter(converter.GetDefaultDataConverter(), codec)
}

// NewFailureConverter also encrypts failure messages and stack traces: by
// default Temporal stores them in plain text in the history, next to the
// encrypted payloads. The API decodes them with the same converter, so the
// user-facing error messages are unchanged.
func NewFailureConverter(dc converter.DataConverter) converter.FailureConverter {
	return temporal.NewDefaultFailureConverter(temporal.DefaultFailureConverterOptions{
		DataConverter:          dc,
		EncodeCommonAttributes: true,
	})
}
