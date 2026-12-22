package retry

import (
	"bufio"
	"encoding/json"
	"io"
)

// Bounds for the strings topLevelLeaseToken keeps; any other string is
// validated and skipped byte by byte without being buffered.
const (
	maxScanKey   = 256
	maxScanToken = 64 << 10
)

// topLevelLeaseToken scans a JSON object for its top-level jobLeaseToken
// string with a hand-written streaming scanner, so neither the body nor any
// skipped value (however large a single string) is held in memory. Like
// json.Unmarshal, the last occurrence wins, a nested key is ignored, and the
// body must be exactly one JSON object (only whitespace may follow it). It
// returns "" when the body is malformed, is not an object, or carries no
// string token.
func topLevelLeaseToken(r io.Reader) string {
	s := &jsonScan{r: bufio.NewReaderSize(r, 4096)}
	if c, ok := s.next(); !ok || c != '{' {
		return ""
	}
	var token *string
	c, ok := s.next()
	if !ok {
		return ""
	}
	if c != '}' {
		for {
			if c != '"' {
				return ""
			}
			raw, ok := s.str(maxScanKey)
			if !ok {
				return ""
			}
			if c, ok = s.next(); !ok || c != ':' {
				return ""
			}
			if key, ok := unquote(raw); ok && key == "jobLeaseToken" {
				if c, ok = s.next(); !ok {
					return ""
				}
				switch c {
				case '"':
					raw, ok := s.str(maxScanToken)
					if !ok || raw == nil {
						return "" // malformed, or too long to be a lease token
					}
					v, ok := unquote(raw)
					if !ok {
						return ""
					}
					token = &v
				case 'n':
					if !s.lit("ull") {
						return ""
					}
					token = nil
				default:
					return "" // json.Unmarshal would fail on a non-string token
				}
			} else {
				if c, ok = s.next(); !ok || !s.value(c, 1) {
					return ""
				}
			}
			if c, ok = s.next(); !ok {
				return ""
			}
			if c == '}' {
				break
			}
			if c != ',' {
				return ""
			}
			if c, ok = s.next(); !ok {
				return ""
			}
		}
	}
	if _, more := s.next(); more || s.err != io.EOF || token == nil {
		return "" // trailing data after the object, or a read error
	}
	return *token
}

// unquote decodes a raw JSON string literal (quotes included).
func unquote(raw []byte) (string, bool) {
	if raw == nil {
		return "", false
	}
	var v string
	return v, json.Unmarshal(raw, &v) == nil
}

type jsonScan struct {
	r   *bufio.Reader
	err error
}

// next returns the next non-whitespace byte.
func (s *jsonScan) next() (byte, bool) {
	for {
		c, err := s.r.ReadByte()
		if err != nil {
			s.err = err
			return 0, false
		}
		switch c {
		case ' ', '\t', '\n', '\r':
			continue
		}
		return c, true
	}
}

// str validates the rest of a string whose opening quote was consumed. It
// returns the raw literal (quotes included) when it fits in keep bytes, else
// nil with ok still true; nothing beyond keep bytes is ever buffered.
func (s *jsonScan) str(keep int) ([]byte, bool) {
	buf := []byte{'"'}
	add := func(c byte) {
		if buf != nil {
			if len(buf) >= keep {
				buf = nil
			} else {
				buf = append(buf, c)
			}
		}
	}
	for {
		c, err := s.r.ReadByte()
		if err != nil {
			s.err = err
			return nil, false
		}
		switch {
		case c == '"':
			add(c)
			return buf, true
		case c < 0x20:
			return nil, false
		case c == '\\':
			add(c)
			e, err := s.r.ReadByte()
			if err != nil {
				s.err = err
				return nil, false
			}
			add(e)
			switch e {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
			case 'u':
				for i := 0; i < 4; i++ {
					h, err := s.r.ReadByte()
					if err != nil || !isHex(h) {
						return nil, false
					}
					add(h)
				}
			default:
				return nil, false
			}
		default:
			add(c)
		}
	}
}

func isHex(c byte) bool {
	return c >= '0' && c <= '9' || c >= 'a' && c <= 'f' || c >= 'A' && c <= 'F'
}

// lit consumes the expected remainder of a literal.
func (s *jsonScan) lit(rest string) bool {
	for i := 0; i < len(rest); i++ {
		c, err := s.r.ReadByte()
		if err != nil || c != rest[i] {
			return false
		}
	}
	return true
}

// maxScanDepth matches encoding/json's nesting limit.
const maxScanDepth = 10000

// value validates and skips one JSON value whose first byte is c.
func (s *jsonScan) value(c byte, depth int) bool {
	switch {
	case c == '"':
		_, ok := s.str(0)
		return ok
	case c == 't':
		return s.lit("rue")
	case c == 'f':
		return s.lit("alse")
	case c == 'n':
		return s.lit("ull")
	case c == '-' || c >= '0' && c <= '9':
		return s.number(c)
	case c == '{' || c == '[':
		if depth >= maxScanDepth {
			return false
		}
		closer := byte('}')
		if c == '[' {
			closer = ']'
		}
		n, ok := s.next()
		if !ok {
			return false
		}
		if n == closer {
			return true
		}
		for {
			if c == '{' {
				if n != '"' {
					return false
				}
				if _, ok := s.str(0); !ok {
					return false
				}
				if n, ok = s.next(); !ok || n != ':' {
					return false
				}
				if n, ok = s.next(); !ok {
					return false
				}
			}
			if !s.value(n, depth+1) {
				return false
			}
			if n, ok = s.next(); !ok {
				return false
			}
			if n == closer {
				return true
			}
			if n != ',' {
				return false
			}
			if n, ok = s.next(); !ok {
				return false
			}
		}
	}
	return false
}

// number validates a JSON number whose first byte is c, leaving the byte
// after it unread. It is a grammar state machine, so nothing is buffered.
func (s *jsonScan) number(c byte) bool {
	digit := func(b byte) bool { return b >= '0' && b <= '9' }
	// states: 1 after '-', 2 after leading 0, 3 in int digits, 4 after '.',
	// 5 in frac digits, 6 after 'e', 7 after exp sign, 8 in exp digits.
	st := 0
	step := func(b byte) bool {
		switch st {
		case 0:
			switch {
			case b == '-':
				st = 1
			case b == '0':
				st = 2
			case digit(b):
				st = 3
			default:
				return false
			}
		case 1:
			switch {
			case b == '0':
				st = 2
			case digit(b):
				st = 3
			default:
				return false
			}
		case 2, 3:
			switch {
			case st == 3 && digit(b):
			case b == '.':
				st = 4
			case b == 'e' || b == 'E':
				st = 6
			default:
				return false
			}
		case 4, 5:
			switch {
			case digit(b):
				st = 5
			case st == 5 && (b == 'e' || b == 'E'):
				st = 6
			default:
				return false
			}
		case 6:
			switch {
			case b == '+' || b == '-':
				st = 7
			case digit(b):
				st = 8
			default:
				return false
			}
		case 7, 8:
			if !digit(b) {
				return false
			}
			st = 8
		}
		return true
	}
	if !step(c) {
		return false
	}
	for {
		b, err := s.r.ReadByte()
		if err != nil {
			if err != io.EOF {
				s.err = err
				return false
			}
			break
		}
		if !digit(b) && b != '-' && b != '+' && b != '.' && b != 'e' && b != 'E' {
			_ = s.r.UnreadByte()
			break
		}
		if !step(b) {
			return false
		}
	}
	return st == 2 || st == 3 || st == 5 || st == 8
}
