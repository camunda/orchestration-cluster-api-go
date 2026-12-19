package backpressure

import "testing"

func TestIsBackpressureResponseEscapedTitle(t *testing.T) {
	body := `{"title":"RESOURCE_\u0045XHAUSTED","status":503}`
	for _, status := range []int{500, 503, 502} {
		if !IsBackpressureResponse(status, body) {
			t.Errorf("status %d: escaped RESOURCE_EXHAUSTED title not classified as backpressure", status)
		}
	}
	if IsBackpressureResponse(503, `{"title":"OTHER"}`) {
		t.Error("503 with unrelated title must not be backpressure")
	}
}
