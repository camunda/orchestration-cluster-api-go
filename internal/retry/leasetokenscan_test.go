package retry

import (
	"encoding/json"
	"io"
	"runtime"
	"strings"
	"testing"
)

// unmarshalToken is the reference behaviour the scanner must match.
func unmarshalToken(in string) string {
	var v struct {
		JobLeaseToken *string `json:"jobLeaseToken"`
	}
	if err := json.Unmarshal([]byte(in), &v); err != nil || v.JobLeaseToken == nil {
		return ""
	}
	var probe map[string]json.RawMessage
	if json.Unmarshal([]byte(in), &probe) != nil {
		return ""
	}
	if _, exact := probe["jobLeaseToken"]; !exact {
		return "" // the scanner matches the key exactly
	}
	return *v.JobLeaseToken
}

func TestTopLevelLeaseTokenRejectsTrailingData(t *testing.T) {
	for _, in := range []string{
		`{"jobLeaseToken":"tok"}garbage`,
		`{"jobLeaseToken":"tok"}{"jobLeaseToken":"tok"}`,
		`{"jobLeaseToken":"tok"} x`,
		`{"jobLeaseToken":"tok"}}`,
	} {
		if got := topLevelLeaseToken(strings.NewReader(in)); got != "" {
			t.Errorf("%s: got %q, want \"\"", in, got)
		}
	}
	if got := topLevelLeaseToken(strings.NewReader("{\"jobLeaseToken\":\"tok\"} \n\t")); got != "tok" {
		t.Errorf("trailing whitespace: got %q", got)
	}
}

func TestTopLevelLeaseTokenMatchesUnmarshal(t *testing.T) {
	for _, in := range []string{
		`{"jobLeaseToken":"a\u0062\n"}`,
		`{"job\u004ceaseToken":"esc"}`,
		`{"x":-0.5e+10,"jobLeaseToken":"n"}`,
		`{"x":01,"jobLeaseToken":"n"}`,
		`{"x":1.,"jobLeaseToken":"n"}`,
		`{"x":"\q","jobLeaseToken":"n"}`,
		`{"x":"` + "\x01" + `","jobLeaseToken":"n"}`,
		`{"x":tru,"jobLeaseToken":"n"}`,
		`{"x":[1,],"jobLeaseToken":"n"}`,
		`{"x":{"a":1,},"jobLeaseToken":"n"}`,
		`{,"jobLeaseToken":"n"}`,
		`{"jobLeaseToken":"n",}`,
		`{}`,
		` {"jobLeaseToken" : "s" } `,
		`{"jobLeaseToken":"a","jobLeaseToken":null}`,
		`{"jobLeaseToken":true}`,
		`{"x":[[[]]],"y":{"z":{}},"jobLeaseToken":"deep"}`,
	} {
		if got, want := topLevelLeaseToken(strings.NewReader(in)), unmarshalToken(in); got != want {
			t.Errorf("%s: got %q, want %q", in, got, want)
		}
	}
}

// A body dominated by one large string must not be buffered.
func TestTopLevelLeaseTokenLargeStringBoundedAllocs(t *testing.T) {
	const size = 32 << 20
	body := func() io.Reader {
		return io.MultiReader(
			strings.NewReader(`{"variables":{"big":"`),
			io.LimitReader(repeatReader('a'), size),
			strings.NewReader(`"},"jobLeaseToken":"tok"}`),
		)
	}
	if got := topLevelLeaseToken(body()); got != "tok" {
		t.Fatalf("got %q", got)
	}
	var before, after runtimeMem
	before.read()
	_ = topLevelLeaseToken(body())
	after.read()
	if grew := after.total - before.total; grew > 1<<20 {
		t.Fatalf("allocated %d bytes scanning a %d-byte string", grew, size)
	}
}

type repeatReader byte

func (r repeatReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = byte(r)
	}
	return len(p), nil
}

type runtimeMem struct{ total uint64 }

func (m *runtimeMem) read() {
	var s runtime.MemStats
	runtime.ReadMemStats(&s)
	m.total = s.TotalAlloc
}
