package camunda_test

import (
	"reflect"
	"testing"

	camunda "github.com/camunda/orchestration-cluster-api-go/v10"
)

// CamundaClient has been comparable since its first release, and losing that is
// a breaking API change: the stable-branch API compatibility gate (tools/apicompat,
// run by release.yml) rejects it with "CamundaClient: old is comparable, new is
// not" and blocks every release of the line. A non-comparable field (sync.Map, a
// map, a slice, a func) must be held behind a pointer.
func TestCamundaClientStaysComparable(t *testing.T) {
	if !reflect.TypeFor[camunda.CamundaClient]().Comparable() {
		t.Fatal("CamundaClient is not comparable; hold non-comparable fields behind a pointer")
	}
}
