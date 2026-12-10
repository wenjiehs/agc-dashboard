package dashboard

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"

	"github.com/wenjiehs/agc-dashboard/internal/kube"
)

const probeLabel = prefix + "probe"

var (
	pods      = kube.Resource{Version: "v1", Name: "pods", Kind: "Pod", Namespaced: true}
	snapshots = kube.Resource{Group: "agc.cloud.tencent.com", Version: "v1alpha1", Name: "podsnapshots", Kind: "PodSnapshot", Namespaced: true}
	restores  = kube.Resource{Group: snapshots.Group, Version: snapshots.Version, Name: "podrestores", Kind: "PodRestore", Namespaced: true}
)

func probeAction(action string) bool {
	return action == "probe" || action == "snapshot-probe" || action == "restore-probe"
}

func prepareProbe(ctx context.Context, client *kube.Client, request ChangeRequest, namespaces []string) (mutation, error) {
	if !identifier(request.Namespace) || len(validation.IsDNS1123Label(request.Name)) != 0 {
		return mutation{}, errors.New("a valid namespace and probe name are required")
	}
	allowed := len(namespaces) == 0
	for _, namespace := range namespaces {
		allowed = allowed || namespace == request.Namespace
	}
	if !allowed {
		return mutation{}, errors.New("the probe namespace is outside the configured scope")
	}
	labels := map[string]string{probeLabel: "true", prefix + "agent": "agc-acceptance-probe", prefix + "session": request.Name}
	var (
		resource kube.Resource
		spec     map[string]any
		revision string
	)
	switch request.Action {
	case "probe":
		resource = pods
		spec = map[string]any{
			"runtimeClassName": "cube", "restartPolicy": "Never", "automountServiceAccountToken": false,
			"containers": []any{map[string]any{
				"name": "probe", "image": "mirror.ccs.tencentyun.com/library/busybox:1.36.1",
				"command":        []any{"sh", "-ec", "n=0; while :; do n=$((n+1)); printf '%s\\n' \"$n\" > /tmp/agc-probe; sleep 1; done"},
				"readinessProbe": map[string]any{"exec": map[string]any{"command": []any{"test", "-s", "/tmp/agc-probe"}}},
				"securityContext": map[string]any{"runAsUser": int64(1000), "runAsNonRoot": true,
					"allowPrivilegeEscalation": false, "capabilities": map[string]any{"drop": []any{"ALL"}}},
				"resources": map[string]any{"requests": map[string]any{"cpu": "100m", "memory": "96Mi"},
					"limits": map[string]any{"cpu": "500m", "memory": "256Mi"}},
			}},
		}
	case "snapshot-probe":
		source, err := readProbe(ctx, client, pods, request)
		if err != nil {
			return mutation{}, err
		}
		resource, revision, labels = snapshots, source.GetResourceVersion(), source.GetLabels()
		spec = map[string]any{
			"sourcePodRef": map[string]any{"name": source.GetName(), "uid": string(source.GetUID())},
			"snapshotType": "VM", "mode": "Pause",
		}
	case "restore-probe":
		source, err := readProbe(ctx, client, snapshots, request)
		if err != nil {
			return mutation{}, err
		}
		restorable, _, _ := unstructured.NestedBool(source.Object, "status", "restorable")
		if !restorable {
			return mutation{}, errors.New("the probe snapshot is not restorable")
		}
		resource, revision, labels = restores, source.GetResourceVersion(), source.GetLabels()
		spec = map[string]any{
			"snapshotRef": map[string]any{"name": source.GetName(), "uid": string(source.GetUID())},
			"targetPod":   map[string]any{"name": request.Name, "placement": map[string]any{"policy": "SameNode"}},
		}
	default:
		return mutation{}, errors.New("unsupported probe action")
	}
	obj := &unstructured.Unstructured{Object: map[string]any{"kind": resource.Kind, "spec": spec}}
	obj.SetAPIVersion(resource.GVR().GroupVersion().String())
	obj.SetName(request.Name)
	obj.SetNamespace(request.Namespace)
	obj.SetLabels(labels)
	encoded, err := json.MarshalIndent(obj.Object, "", "  ")
	if err != nil {
		return mutation{}, err
	}
	proposal := Proposal{Action: request.Action, Target: ref(resource.Key(), obj), After: string(encoded), Impact: []Impact{}}
	proposal.Token = proposalToken(proposal, revision, "")
	return mutation{object: obj, resource: resource, create: true, proposal: proposal}, nil
}

func readProbe(ctx context.Context, client *kube.Client, resource kube.Resource, request ChangeRequest) (*unstructured.Unstructured, error) {
	if !identifier(request.Source) || request.SourceUID == "" {
		return nil, errors.New("the source probe name and UID are required")
	}
	obj, err := client.For(resource, request.Namespace).Get(ctx, request.Source, metav1.GetOptions{})
	if err != nil {
		return nil, fmt.Errorf("read source probe: %w", err)
	}
	if obj.GetLabels()[probeLabel] != "true" || string(obj.GetUID()) != request.SourceUID {
		return nil, errors.New("the source object is not the selected acceptance probe")
	}
	return obj, nil
}
