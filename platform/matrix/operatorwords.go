package matrix

// Signed operator words: with operator_sign_key and deployment, each message
// the operator types (with require_member, the homeserver-verified sender) is
// dispatched followed by an envelope the bridge signs:
//
//	<mirmic-operator-words sig="BASE64">{"v":1,"kind":"operator-direct",...}</mirmic-operator-words>
//
// The signature is ed25519 over "mirmic-operator-direct-v1\n" followed by the
// exact JSON bytes, so an external verifier holding the public key can tell
// the operator's words from anything an agent or a relay wrote. Go's JSON
// encoder escapes <, > and &, so the operator's text cannot close the tag.
// Engine commands ("/..."), bridge commands, relays and other senders get no
// envelope.

import (
	"crypto/ed25519"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"log/slog"
	"os"
	"strings"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

const (
	operatorWordsTag    = "mirmic-operator-words"
	operatorWordsDomain = "mirmic-operator-direct-v1\n"

	wordsKindDirect     = "operator-direct"
	wordsKindSuggestion = "suggestion_accepted"
)

// wordsEnvelope is the signed record of one operator message. Field order is
// the order of the JSON the signature covers.
type wordsEnvelope struct {
	V          int    `json:"v"`
	Kind       string `json:"kind"`
	From       string `json:"from"`
	To         string `json:"to"`
	Room       string `json:"room"`
	Event      string `json:"event"`
	TS         int64  `json:"ts"`
	EditOf     string `json:"edit_of"`
	Deployment string `json:"deployment"`
	Text       string `json:"text"`
}

// loadPrivateKey reads an ed25519 private key in PKCS#8 PEM ("PRIVATE KEY").
func loadPrivateKey(path string) (ed25519.PrivateKey, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read key: %w", err)
	}
	blk, _ := pem.Decode(b)
	if blk == nil {
		return nil, fmt.Errorf("key %s: no PEM block", path)
	}
	k, err := x509.ParsePKCS8PrivateKey(blk.Bytes)
	if err != nil {
		return nil, fmt.Errorf("key %s: %w", path, err)
	}
	pk, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("key %s: not an ed25519 key", path)
	}
	return pk, nil
}

// signsWords reports whether operator words are signed.
func (p *Platform) signsWords() bool {
	return p.wordsKey != nil && p.requireMember != ""
}

// wordsEnvelopeFor returns "\n<envelope>" for the operator's words, or "" when
// signing is off or the encoding fails.
func (p *Platform) wordsEnvelopeFor(w wordsEnvelope) string {
	if !p.signsWords() {
		return ""
	}
	w.V = 1
	w.Deployment = p.deployment
	b, err := json.Marshal(w)
	if err != nil {
		slog.Error("matrix: encode operator words", "error", err)
		return ""
	}
	sig := ed25519.Sign(p.wordsKey, append([]byte(operatorWordsDomain), b...))
	return fmt.Sprintf("\n<%s sig=%q>%s</%s>", operatorWordsTag, base64.StdEncoding.EncodeToString(sig), b, operatorWordsTag)
}

// withWords appends the envelope to visible, after neutralising any copy of
// the tag in visible, so the signed envelope is the only one in the message.
func withWords(visible, envelope string) string {
	if envelope == "" {
		return visible
	}
	visible = strings.ReplaceAll(visible, "</"+operatorWordsTag, "&lt;/"+operatorWordsTag)
	visible = strings.ReplaceAll(visible, "<"+operatorWordsTag, "&lt;"+operatorWordsTag)
	return visible + envelope
}

// directWords is the envelope for an m.room.message the operator typed, or ""
// when it gets none: another sender, an engine command, or a relay.
func (p *Platform) directWords(evt *event.Event, sender string, self id.UserID, body string, editOf id.EventID) string {
	if !p.signsWords() || !p.isOperator(sender) {
		return ""
	}
	if strings.HasPrefix(strings.TrimSpace(body), "/") {
		return ""
	}
	if _, relay := evt.Content.Raw[relayField]; relay {
		return ""
	}
	return p.wordsEnvelopeFor(wordsEnvelope{
		Kind: wordsKindDirect, From: sender, To: self.String(), Room: evt.RoomID.String(),
		Event: evt.ID.String(), TS: evt.Timestamp, EditOf: editOf.String(), Text: body,
	})
}
