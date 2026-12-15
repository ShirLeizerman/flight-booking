package temporalx

import (
	"bytes"
	"encoding/base64"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/sdk/converter"
	"go.temporal.io/sdk/temporal"

	"flightbooking/internal/domain"
)

func testKey(b byte) []byte { return bytes.Repeat([]byte{b}, keySize) }

func testKeyring(t *testing.T, active string, keys map[string][]byte) *Keyring {
	t.Helper()
	k, err := NewKeyring(active, keys)
	require.NoError(t, err)
	return k
}

// The point of the codec: the payment code must not appear anywhere in what
// is sent to (and stored by) Temporal, and must come back intact.
func TestCodecHidesPaymentCode(t *testing.T) {
	dc := NewDataConverter(testKeyring(t, "k1", map[string][]byte{"k1": testKey(1)}), false)
	update := domain.SubmitPaymentRequest{Code: "48151"}
	activityInput := domain.ValidatePaymentRequest{OrderID: "o-1", Code: "48151", MaxAttempts: 3}

	payloads, err := dc.ToPayloads(update, activityInput)
	require.NoError(t, err)
	for _, p := range payloads.Payloads {
		require.Equal(t, EncodingEncrypted, string(p.Metadata[converter.MetadataEncoding]))
		require.Equal(t, "k1", string(p.Metadata[MetadataKeyID]))
		require.NotContains(t, string(p.Data), "48151")
		require.NotContains(t, string(p.Data), "code")
		for _, v := range p.Metadata {
			require.NotContains(t, string(v), "json") // the original encoding is encrypted too
		}
	}

	var gotUpdate domain.SubmitPaymentRequest
	var gotInput domain.ValidatePaymentRequest
	require.NoError(t, dc.FromPayloads(payloads, &gotUpdate, &gotInput))
	require.Equal(t, update, gotUpdate)
	require.Equal(t, activityInput, gotInput)
}

func TestCodecUsesFreshNonce(t *testing.T) {
	dc := NewDataConverter(testKeyring(t, "k1", map[string][]byte{"k1": testKey(1)}), false)
	a, err := dc.ToPayload("12345")
	require.NoError(t, err)
	b, err := dc.ToPayload("12345")
	require.NoError(t, err)
	require.NotEqual(t, a.Data, b.Data, "same input must not give the same ciphertext")
}

func encryptOne(t *testing.T, c *EncryptionCodec, v any) *commonpb.Payload {
	t.Helper()
	p, err := converter.GetDefaultDataConverter().ToPayload(v)
	require.NoError(t, err)
	out, err := c.Encode([]*commonpb.Payload{p})
	require.NoError(t, err)
	return out[0]
}

func TestCodecRejectsTamperingAndWrongKeys(t *testing.T) {
	ring := testKeyring(t, "k1", map[string][]byte{"k1": testKey(1), "k2": testKey(2)})
	c := NewEncryptionCodec(ring)

	t.Run("flipped ciphertext byte", func(t *testing.T) {
		p := encryptOne(t, c, "12345")
		p.Data[len(p.Data)-1] ^= 0xff
		_, err := c.Decode([]*commonpb.Payload{p})
		require.ErrorContains(t, err, "authentication failed")
	})
	t.Run("key id swapped to another valid key", func(t *testing.T) {
		p := encryptOne(t, c, "12345")
		p.Metadata[MetadataKeyID] = []byte("k2")
		_, err := c.Decode([]*commonpb.Payload{p})
		require.ErrorContains(t, err, "authentication failed")
	})
	t.Run("unknown key id", func(t *testing.T) {
		p := encryptOne(t, c, "12345")
		p.Metadata[MetadataKeyID] = []byte("gone")
		_, err := c.Decode([]*commonpb.Payload{p})
		require.ErrorContains(t, err, "unknown encryption key id")
	})
	t.Run("truncated", func(t *testing.T) {
		p := encryptOne(t, c, "12345")
		p.Data = p.Data[:5]
		_, err := c.Decode([]*commonpb.Payload{p})
		require.ErrorContains(t, err, "too short")
	})
	t.Run("wrong key material", func(t *testing.T) {
		p := encryptOne(t, c, "12345")
		other := NewEncryptionCodec(testKeyring(t, "k1", map[string][]byte{"k1": testKey(9)}))
		_, err := other.Decode([]*commonpb.Payload{p})
		require.ErrorContains(t, err, "authentication failed")
	})
}

// Rotation: put the new key first; history encrypted with the old key still decrypts.
func TestCodecKeyRotation(t *testing.T) {
	old := NewEncryptionCodec(testKeyring(t, "k1", map[string][]byte{"k1": testKey(1)}))
	before := encryptOne(t, old, "written before rotation")

	rotated := NewEncryptionCodec(testKeyring(t, "k2", map[string][]byte{"k1": testKey(1), "k2": testKey(2)}))
	after := encryptOne(t, rotated, "written after rotation")
	require.Equal(t, "k2", string(after.Metadata[MetadataKeyID]))

	got, err := rotated.Decode([]*commonpb.Payload{before, after})
	require.NoError(t, err)
	var s1, s2 string
	require.NoError(t, converter.GetDefaultDataConverter().FromPayload(got[0], &s1))
	require.NoError(t, converter.GetDefaultDataConverter().FromPayload(got[1], &s2))
	require.Equal(t, "written before rotation", s1)
	require.Equal(t, "written after rotation", s2)
}

// An unencrypted payload is refused by default: anyone who can reach the
// Temporal frontend could otherwise inject plaintext inputs or update
// arguments. AllowPlaintext accepts them, only to read old history.
func TestCodecRefusesUnencryptedPayloadsUnlessAllowed(t *testing.T) {
	ring := testKeyring(t, "k1", map[string][]byte{"k1": testKey(1)})
	plain, err := converter.GetDefaultDataConverter().ToPayload("injected")
	require.NoError(t, err)

	_, err = NewEncryptionCodec(ring).Decode([]*commonpb.Payload{plain})
	require.ErrorContains(t, err, "unencrypted")

	got, err := NewEncryptionCodec(ring).AllowPlaintext().Decode([]*commonpb.Payload{plain})
	require.NoError(t, err)
	require.Same(t, plain, got[0])
}

// Failure messages (and stack traces) are encrypted in history too, and come
// back intact through the same converter.
func TestFailureMessagesAreEncrypted(t *testing.T) {
	dc := NewDataConverter(testKeyring(t, "k1", map[string][]byte{"k1": testKey(1)}), false)
	fc := NewFailureConverter(dc)
	f := fc.ErrorToFailure(temporal.NewApplicationError("seat 1A is taken by order 42", "SeatUnavailable"))
	require.NotContains(t, f.String(), "seat 1A", "the message is not stored in plain text")

	var appErr *temporal.ApplicationError
	require.ErrorAs(t, fc.FailureToError(f), &appErr)
	require.Equal(t, "seat 1A is taken by order 42", appErr.Message())
	require.Equal(t, "SeatUnavailable", appErr.Type())
}

func TestParseKeyring(t *testing.T) {
	k1 := base64.StdEncoding.EncodeToString(testKey(1))
	k2 := base64.StdEncoding.EncodeToString(testKey(2))

	ring, err := ParseKeyring([]byte("# comment\n\nk2:" + k2 + "\n  k1 : " + k1 + "  \n"))
	require.NoError(t, err)
	require.Equal(t, "k2", ring.ActiveKeyID(), "the first key is the active one")
	require.Len(t, ring.keys, 2)

	secret := "c2VjcmV0LWJ1dC1ub3QtYmFzZTY0!!!"
	for name, tc := range map[string]struct{ in, want string }{
		"empty":        {"# nothing\n", "no keys found"},
		"no separator": {"k1" + k1, "want keyID:base64key"},
		"bad base64":   {"k1:" + secret, "not valid base64"},
		"short key":    {"k1:" + base64.StdEncoding.EncodeToString([]byte("short")), "must be 32 bytes"},
		"duplicate id": {"k1:" + k1 + "\nk1:" + k2, "duplicate key id"},
		"invalid id":   {"bad id!:" + k1, "invalid key id"},
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParseKeyring([]byte(tc.in))
			require.ErrorContains(t, err, tc.want)
			require.False(t, strings.Contains(err.Error(), secret), "errors must not echo key material")
		})
	}
}
