package retry

import "testing"

func TestRefusedByActivationIgnoresOtherToken(t *testing.T) {
	tr := &CommandTrace{Scope: 7}
	other := &refusedError{trace: tr, res: reservation{scope: 7, jobKey: "9", token: "B"}}
	if RefusedByActivation(other, tr, "9", "A") {
		t.Fatal("refusal of token B attributed to activation A")
	}
	if !RefusedByActivation(other, tr, "9", "B") {
		t.Fatal("own refusal not recognised")
	}
	unfenced := &refusedError{trace: tr, res: reservation{scope: 7, jobKey: "9"}}
	if !RefusedByActivation(unfenced, tr, "9", "A") {
		t.Fatal("unfenced refusal must count")
	}
	if RefusedByActivation(&refusedError{trace: tr, res: reservation{scope: 8, jobKey: "9", token: "A"}}, tr, "9", "A") {
		t.Fatal("other client's refusal attributed")
	}
	if RefusedByActivation(other, &CommandTrace{Scope: 7}, "9", "B") {
		t.Fatal("other trace's refusal attributed")
	}
}
