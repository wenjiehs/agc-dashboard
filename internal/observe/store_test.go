package observe

import (
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/wenjiehs/agc-dashboard/internal/kube"
)

func TestHistoryFollowsCurrentReadableScope(t *testing.T) {
	pods := kube.Resource{Name: "pods", Version: "v1", Namespaced: true}
	a := tracked{Resource: pods, Namespace: "a"}
	b := tracked{Resource: pods, Namespace: "b"}
	store := &Store{
		scopes:  map[tracked]Scope{a: {State: "readable"}, b: {State: "readable"}},
		objects: map[tracked]map[string]*unstructured.Unstructured{a: {}, b: {}},
		history: []Change{{Resource: "pods", Namespace: "a", Name: "private-a"}, {Resource: "pods", Namespace: "b", Name: "public-b"}},
	}
	store.revoke(a, "forbidden")
	view := store.Snapshot()
	if len(view.Changes) != 1 || view.Changes[0].Namespace != "b" {
		t.Fatalf("history was not governed by current visibility: %#v", view.Changes)
	}
}
