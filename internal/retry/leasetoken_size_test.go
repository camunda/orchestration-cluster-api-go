package retry

import (
	"bytes"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
)

// A leased request body larger than maxBodySniff must still report its
// top-level jobLeaseToken, wherever it sits in the body.
func TestLeaseTokenOfBodyAcrossSniffBoundary(t *testing.T) {
	for _, size := range []int{maxBodySniff - 64, maxBodySniff, maxBodySniff + 1, 2 * maxBodySniff} {
		for _, tokenLast := range []bool{false, true} {
			pad := strings.Repeat("x", size)
			var body string
			if tokenLast {
				body = `{"variables":{"big":"` + pad + `","jobLeaseToken":"nested"},"jobLeaseToken":"tok"}`
			} else {
				body = `{"jobLeaseToken":"tok","variables":{"big":"` + pad + `"}}`
			}
			req, err := http.NewRequest(http.MethodPost, "http://localhost/v2/jobs/1/failure", bytes.NewReader([]byte(body)))
			if err != nil {
				t.Fatal(err)
			}
			if got := leaseTokenOf(req); got != "tok" {
				t.Fatalf("size %d tokenLast=%v: got %q, want tok", size, tokenLast, got)
			}
		}
	}
}

func TestTopLevelLeaseTokenEdgeCases(t *testing.T) {
	cases := map[string]string{
		`{"variables":{"jobLeaseToken":"nested"}}`:              "",
		`{"jobLeaseToken":"a","jobLeaseToken":"b"}`:             "b",
		`{"jobLeaseToken":null}`:                                "",
		`{"jobLeaseToken":5}`:                                   "",
		`{"jobLeaseToken":"a"`:                                  "",
		`["jobLeaseToken","a"]`:                                 "",
		`{"a":[1,{"b":[]}],"jobLeaseToken":"t","c":{"d":true}}`: "t",
	}
	for in, want := range cases {
		if got := topLevelLeaseToken(strings.NewReader(in)); got != want {
			t.Errorf("%s: got %q, want %q", in, got, want)
		}
	}
}

// The scanner's nesting limit must agree with json.Unmarshal's, counting the
// top-level object as one level.
func TestTopLevelLeaseTokenNestingLimitMatchesUnmarshal(t *testing.T) {
	for _, n := range []int{9998, 9999, 10000} {
		body := `{"jobLeaseToken":"tok","v":` + strings.Repeat("[", n) + strings.Repeat("]", n) + `}`
		var v map[string]any
		wantOK := json.Unmarshal([]byte(body), &v) == nil
		got := topLevelLeaseToken(strings.NewReader(body))
		if (got == "tok") != wantOK {
			t.Errorf("nested %d: scanner token %q, json.Unmarshal ok=%v", n, got, wantOK)
		}
	}
}
