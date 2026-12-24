package sqlgen

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"strings"
)

// Out is one column of an answer as SigNoz is given it.
type Out struct {
	Name string `json:"n"`
	// Nullable: a row without a value gives nil. Without it such a row gives the type's empty value, which is what
	// ClickHouse's columns hold.
	Nullable bool `json:"o,omitempty"`
	// As says how it is made of the answer's own columns: see the constants. Empty: it is the column as it is.
	As string `json:"a,omitempty"`
	// From is how many of the answer's columns it takes, one when 0.
	From int `json:"f,omitempty"`
	// Most, said of any column, is how many rows the answer may have, any number when 0. One that has more is refused.
	Most int `json:"m,omitempty"`
}

const (
	// AsNumbers: a map of whole numbers and a map of decimals made one map of decimals.
	AsNumbers = "numbers"
	// AsTexts: a set of attributes in its four maps (text, whole, decimal, boolean) made one map of texts.
	AsTexts = "texts"
	// AsTime: nanoseconds since 1970 made a moment.
	AsTime = "time"
	// AsEvents: a span's events made the JSON texts that SigNoz's traces table has of them, one each.
	AsEvents = "events"
	// AsLinks: a span's trace, its parent and its links made the one JSON text that SigNoz's table has, in which the
	// parent is the first of the links.
	AsLinks = "links"
	// AsScope: a scope's name, its version and its attributes in their four maps made one object.
	AsScope = "scope"
	// AsDocument: four maps made one value of SigNoz's JSON columns.
	AsDocument = "document"
	// AsNothing: a column that orders the answer and is not in it.
	AsNothing = "nothing"
	// AsScopeDocument is AsScope as a value of SigNoz's JSON columns.
	AsScopeDocument = "scope document"
)

// The key is made when the process starts, so a statement is known for one of ours only here and only until then.
var key = func() []byte {
	b := make([]byte, 32)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return b
}()

const opens, closes = "/*siglake:", "*/ "

func mac(sql, shape string) string {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(shape))
	h.Write([]byte{0})
	h.Write([]byte(sql))
	return hex.EncodeToString(h.Sum(nil)[:16])
}

// Seal marks SQL as written by this program for Siglake. The store sends nothing without the mark: text that was
// meant for ClickHouse, SigNoz's own or a user's, is refused instead of being read as something else.
func Seal(sql string, shape []Out) string {
	said := ""
	if len(shape) > 0 {
		raw, _ := json.Marshal(shape)
		said = base64.RawURLEncoding.EncodeToString(raw)
	}
	return opens + mac(sql, said) + ":" + said + closes + sql
}

// Open takes the mark off, false when the text does not bear one made here for just this text.
func Open(text string) (sql string, shape []Out, ok bool) {
	rest, found := strings.CutPrefix(text, opens)
	if !found {
		return "", nil, false
	}
	mark, sql, found := strings.Cut(rest, closes)
	if !found {
		return "", nil, false
	}
	given, said, found := strings.Cut(mark, ":")
	if !found || !hmac.Equal([]byte(given), []byte(mac(sql, said))) {
		return "", nil, false
	}
	if said != "" {
		raw, err := base64.RawURLEncoding.DecodeString(said)
		if err != nil || json.Unmarshal(raw, &shape) != nil {
			return "", nil, false
		}
	}
	return sql, shape, true
}

// Shown is a statement as someone is to read it: without the mark, where it has one.
func Shown(text string) string {
	if sql, _, ok := Open(text); ok {
		return sql
	}
	return text
}
