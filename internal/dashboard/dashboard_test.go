package dashboard

import (
	"crypto/sha256"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/types"

	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

func TestSharedHandlerRequiresAuthentication(t *testing.T) {
	secret := sha256.Sum256([]byte("test-only"))
	handler := Handler(nil, nil, "in-cluster", true, &secret)
	request := httptest.NewRequest(http.MethodGet, "http://service/api/state", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusUnauthorized {
		t.Fatalf("anonymous API response status was %d", response.Code)
	}
}

func TestNotebookRejectsReboundHost(t *testing.T) {
	handler := Handler(nil, nil, "local", true, nil)
	request := httptest.NewRequest(http.MethodGet, "http://example.invalid/healthz", nil)
	response := httptest.NewRecorder()
	handler.ServeHTTP(response, request)
	if response.Code != http.StatusForbidden {
		t.Fatalf("external Host response status was %d", response.Code)
	}
}

func manifest(t *testing.T, name, kind string, spec any) *unstructured.Unstructured {
	t.Helper()
	cm := newConfigMap("workloads", name, kind, kind == "capability")
	body, err := json.Marshal(spec)
	if err != nil {
		t.Fatal(err)
	}
	if err := unstructured.SetNestedField(cm.Object, string(body), "data", specKey); err != nil {
		t.Fatal(err)
	}
	cm.SetUID(types.UID(name + "-uid"))
	cm.SetResourceVersion("100")
	return cm
}

func sandboxObjects(t *testing.T) (*unstructured.Unstructured, *unstructured.Unstructured) {
	t.Helper()
	decode := func(body string) *unstructured.Unstructured {
		t.Helper()
		obj := &unstructured.Unstructured{}
		if err := json.Unmarshal([]byte(body), obj); err != nil {
			t.Fatal(err)
		}
		return obj
	}
	snapshot := decode(`{
		"apiVersion":"agc.cloud.tencent.com/v1alpha1","kind":"PodSnapshot",
		"metadata":{"namespace":"workloads","name":"s1","uid":"snap-1"},
		"spec":{"sourcePodRef":{"name":"first","uid":"old-pod"},"mode":"Pause","snapshotType":"VM"},
		"status":{"phase":"Ready","source":{"nodeName":"n1","podUID":"old-pod"}}
	}`)
	restore := decode(`{
		"apiVersion":"agc.cloud.tencent.com/v1alpha1","kind":"PodRestore",
		"metadata":{"namespace":"workloads","name":"r1","uid":"restore-1"},
		"spec":{"snapshotRef":{"name":"s1","uid":"snap-1"},"targetPod":{"name":"second"}},
		"status":{"phase":"Ready","targetUID":"new-pod","targetName":"second","targetNode":"n2","snapshotUID":"snap-1"}
	}`)
	return snapshot, restore
}

func TestRecoveryKeepsSourceAndTargetUIDs(t *testing.T) {
	snapshot, restore := sandboxObjects(t)
	result := FromSnapshot(observe.Snapshot{Objects: map[string][]*unstructured.Unstructured{
		"podsnapshots.agc.cloud.tencent.com": {snapshot},
		"podrestores.agc.cloud.tencent.com":  {restore},
	}}, "test", "local", true)
	origin := result.Resources["podsnapshots.agc.cloud.tencent.com"][0]
	resumed := result.Resources["podrestores.agc.cloud.tencent.com"][0]
	if len(origin.References) != 1 || origin.References[0].UID != "old-pod" || origin.References[0].Name != "first" {
		t.Fatalf("lost the original Pod identity: %#v", origin.References)
	}
	if len(resumed.References) != 2 || resumed.References[0].UID != "snap-1" || resumed.References[1].UID != "new-pod" {
		t.Fatalf("lost the restore target or snapshot identity: %#v", resumed.References)
	}
}

func TestCatalogReportsUnresolvedIndirectDependency(t *testing.T) {
	skill := manifest(t, "review-skill", "capability", CapabilitySpec{
		Kind: "skill", Name: "secure-review", Version: "v1",
		Requires: []AssetRef{{Kind: "tool", Name: "run-linter", Version: "v1"}},
	})
	binding := manifest(t, "review-binding", "binding", BindingSpec{Agent: "reviewer", Revision: 1, Items: []BindingItem{
		{Alias: "review", Asset: AssetRef{Kind: "skill", Name: "secure-review", Version: "v1"}},
	}})
	result := buildCatalog([]*unstructured.Unstructured{skill, binding}, nil)
	if len(result.Bindings) != 1 || len(result.Bindings[0].Problems) != 1 ||
		result.Bindings[0].Problems[0].Asset.Name != "run-linter" {
		t.Fatalf("missing indirect dependency should be visible: %#v", result.Bindings)
	}
	tool := manifest(t, "linter-tool", "capability", CapabilitySpec{Kind: "tool", Name: "run-linter", Version: "v1"})
	result = buildCatalog([]*unstructured.Unstructured{skill, binding, tool}, nil)
	for _, asset := range result.Assets {
		if asset.Kind == "tool" && (len(asset.References) != 1 || asset.References[0].Direct || len(asset.References[0].Path) != 2) {
			t.Fatalf("indirect usage path was lost: %#v", asset.References)
		}
	}
}

func TestPilotOnlyAffectsSelectedBindingAndUsesResourceVersion(t *testing.T) {
	makeAsset := func(version string) *unstructured.Unstructured {
		return manifest(t, "mcp-repository-"+version, "capability",
			CapabilitySpec{Kind: "mcp", Name: "repository", Version: version, Tools: []string{"get_pull_request"}})
	}
	makeBinding := func(name, agent string) *unstructured.Unstructured {
		return manifest(t, name, "binding", BindingSpec{Agent: agent, Revision: 1, Items: []BindingItem{
			{Alias: "repository", Asset: AssetRef{Kind: "mcp", Name: "repository", Version: "v1"}, AllowedTools: []string{"get_pull_request"}},
		}})
	}
	reviewer, evaluator := makeBinding("review-binding", "reviewer"), makeBinding("eval-binding", "evaluator")
	items := []*unstructured.Unstructured{makeAsset("v1"), makeAsset("v2"), reviewer, evaluator}
	makeCurrent := func() currentCatalog {
		return currentCatalog{lookup: map[string]*unstructured.Unstructured{"workloads/review-binding": reviewer}, catalog: buildCatalog(items, nil)}
	}
	request := ChangeRequest{
		Action: "pilot", Namespace: "workloads", Name: "review-binding", Alias: "repository", Version: "v2",
		SourceUID: string(reviewer.GetUID()), Expected: &AssetRef{Kind: "mcp", Name: "repository", Version: "v1"},
	}
	wrong := request
	wrong.Expected = &AssetRef{Kind: "mcp", Name: "different-server", Version: "v1"}
	if _, err := prepare(wrong, makeCurrent(), nil); err == nil {
		t.Fatal("the preview accepted a stale capability identity")
	}
	proposal, err := prepare(request, makeCurrent(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(proposal.proposal.Impact) != 1 || proposal.proposal.Impact[0].Agent != "reviewer" {
		t.Fatalf("pilot changed the wrong consumers: %#v", proposal.proposal.Impact)
	}
	var updated BindingSpec
	if !decode(value(proposal.object, "data", specKey), &updated) || updated.Items[0].Asset.Version != "v2" ||
		updated.Previous[0].Asset.Version != "v1" || len(updated.Items[0].AllowedTools) != 1 {
		t.Fatalf("pilot lost its version, rollback pointer or grants: %#v", updated)
	}
	reviewer.SetResourceVersion("101")
	changed, err := prepare(request, makeCurrent(), nil)
	if err != nil || proposal.proposal.Token == changed.proposal.Token {
		t.Fatalf("a changed source resource version must invalidate the preview: %v", err)
	}
}

func TestOldLiveReportLimitsRetirement(t *testing.T) {
	binding := manifest(t, "review-binding", "binding", BindingSpec{Agent: "reviewer", Revision: 3})
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
	pod.SetName("review-pod")
	pod.SetNamespace("workloads")
	pod.SetUID("live-pod")
	pod.SetLabels(map[string]string{prefix + "agent": "reviewer"})
	inventory := map[string]indexed{"live-pod": {key: "pods", obj: pod}}
	old := manifest(t, "old-replica-report", "runtime-status", RuntimeReport{
		Agent: "reviewer", Replica: "review-pod", ReplicaUID: "live-pod", BindingUID: string(binding.GetUID()),
		Revision: 1, Loaded: map[string]string{"model": "v1"},
	})
	records := []*unstructured.Unstructured{binding, old}
	present := currentCatalog{catalog: buildCatalog(records, inventory)}
	unverifiedRuntimeReferences(&present, records, inventory)
	if !present.limited {
		t.Fatal("retirement cannot assume the current alias identity for an old live report")
	}
}

func TestAdmissionCannotRewriteCapabilityPayload(t *testing.T) {
	object := manifest(t, "new-repository", "capability", CapabilitySpec{
		Kind: "mcp", Name: "repository", Version: "v2",
	})
	probe := mutation{object: object, resource: configMaps, create: true}
	actual := object.DeepCopy()
	if err := unstructured.SetNestedField(actual.Object, "{}", "data", specKey); err != nil {
		t.Fatal(err)
	}
	if err := probe.checkAdmission(actual); err == nil {
		t.Fatal("preflight accepted a rewritten capability payload")
	}
}

func TestLoadedReportMustMatchLiveReplicaAndBinding(t *testing.T) {
	binding := manifest(t, "review-binding", "binding", BindingSpec{Agent: "reviewer", Revision: 2})
	pod := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "Pod"}}
	pod.SetName("review-pod")
	pod.SetNamespace("workloads")
	pod.SetUID("live-pod")
	pod.SetLabels(map[string]string{prefix + "agent": "reviewer"})
	inventory := map[string]indexed{"live-pod": {key: "pods", obj: pod}}
	report := RuntimeReport{Agent: "reviewer", Replica: "review-pod", ReplicaUID: "live-pod", BindingUID: string(binding.GetUID()), Revision: 2}
	valid := manifest(t, "valid-report", "runtime-status", report)
	report.ReplicaUID = "previous-pod"
	old := manifest(t, "stale-report", "runtime-status", report)
	report.ReplicaUID, report.BindingUID = "live-pod", "other-binding"
	wrong := manifest(t, "wrong-report", "runtime-status", report)
	result := buildCatalog([]*unstructured.Unstructured{binding, valid, old, wrong}, inventory)
	if len(result.Bindings[0].Reported) != 1 || result.Bindings[0].Reported[0].Source.Name != "valid-report" {
		t.Fatalf("old or unrelated runtime report was accepted: %#v", result.Bindings[0].Reported)
	}
}
