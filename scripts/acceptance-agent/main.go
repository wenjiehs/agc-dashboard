// A test runtime for checking that a deployed process consumes ConfigMap
// bindings and reports the revision it actually activated.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"maps"
	"os"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/wenjiehs/agc-dashboard/internal/dashboard"
	"github.com/wenjiehs/agc-dashboard/internal/kube"
	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

const config = "spec.json"
const record = "dashboard.agc.cloud.tencent.com/record"

var cm = kube.Resource{Version: "v1", Name: "configmaps", Namespaced: true}

func main() {
	client, err := kube.Connect(kube.Options{InCluster: true})
	if err != nil {
		log.Fatal(err)
	}
	namespace, pod, uid := os.Getenv("POD_NAMESPACE"), os.Getenv("POD_NAME"), os.Getenv("POD_UID")
	bindingName, reportName := os.Getenv("BINDING_NAME"), os.Getenv("REPORT_NAME")
	if namespace == "" || pod == "" || uid == "" || bindingName == "" || reportName == "" {
		log.Fatal("fixture requires Pod identity, binding and report object names")
	}
	var active dashboard.RuntimeReport
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		next, err := load(ctx, client, namespace, bindingName)
		if err == nil && !same(active, next) {
			next.Replica, next.ReplicaUID = pod, uid
			next.Time = time.Now().UTC().Format(time.RFC3339Nano)
			err = publish(ctx, client, namespace, reportName, next)
			if err == nil {
				active = next
				log.Printf("activated revision %d", active.Revision)
			}
		}
		cancel()
		if err != nil {
			log.Printf("configuration waiting: %v", err)
		}
		time.Sleep(3 * time.Second)
	}
}

func load(ctx context.Context, client *kube.Client, namespace, name string) (dashboard.RuntimeReport, error) {
	binding, err := client.For(cm, namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return dashboard.RuntimeReport{}, err
	}
	var spec dashboard.BindingSpec
	if err := read(binding, &spec); err != nil {
		return dashboard.RuntimeReport{}, err
	}
	assets, _, err := client.List(ctx, cm, namespace, observe.ManifestLabel+"=true")
	if err != nil {
		return dashboard.RuntimeReport{}, err
	}
	capabilities := make(map[dashboard.AssetRef]dashboard.CapabilitySpec)
	channels := make(map[dashboard.AssetRef]string)
	for _, obj := range assets {
		switch obj.GetLabels()[record] {
		case "capability":
			var capability dashboard.CapabilitySpec
			if err := read(&obj, &capability); err != nil {
				return dashboard.RuntimeReport{}, err
			}
			capabilities[dashboard.AssetRef{Kind: capability.Kind, Namespace: namespace, Name: capability.Name, Version: capability.Version}] = capability
		case "channel":
			var channel dashboard.ChannelSpec
			if err := read(&obj, &channel); err != nil {
				return dashboard.RuntimeReport{}, err
			}
			channels[dashboard.AssetRef{Kind: channel.Kind, Namespace: namespace, Name: channel.Name, Channel: channel.Channel}] = channel.Version
		}
	}
	report := dashboard.RuntimeReport{
		Agent: spec.Agent, BindingUID: string(binding.GetUID()), Revision: spec.Revision, Loaded: make(map[string]string),
	}
	for _, item := range spec.Items {
		ref := item.Asset
		if ref.Namespace == "" {
			ref.Namespace = namespace
		}
		if ref.Channel != "" {
			ref.Version, ref.Channel = channels[ref], ""
		}
		asset, ok := capabilities[ref]
		if !ok {
			return dashboard.RuntimeReport{}, fmt.Errorf("missing pinned asset %s/%s", ref.Name, ref.Version)
		}
		allowed := make(map[string]bool)
		for _, tool := range asset.Tools {
			allowed[tool] = true
		}
		for _, tool := range item.AllowedTools {
			if !allowed[tool] {
				return dashboard.RuntimeReport{}, fmt.Errorf("undeclared tool %q", tool)
			}
		}
		report.Loaded[item.Alias] = asset.Version
	}
	return report, nil
}

func read(obj *unstructured.Unstructured, into any) error {
	raw, _, _ := unstructured.NestedString(obj.Object, "data", config)
	return json.Unmarshal([]byte(raw), into)
}

func same(active, candidate dashboard.RuntimeReport) bool {
	return active.BindingUID == candidate.BindingUID && active.Revision == candidate.Revision && maps.Equal(active.Loaded, candidate.Loaded)
}

func publish(ctx context.Context, client *kube.Client, namespace, name string, report dashboard.RuntimeReport) error {
	resource := client.For(cm, namespace)
	obj, err := resource.Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return err
	}
	if obj.GetLabels()[record] != "runtime-status" {
		return errors.New("report ConfigMap is not a runtime-status record")
	}
	payload, err := json.Marshal(report)
	if err != nil {
		return err
	}
	if err := unstructured.SetNestedField(obj.Object, string(payload), "data", config); err != nil {
		return err
	}
	_, err = resource.Update(ctx, obj, metav1.UpdateOptions{FieldManager: "agc-dashboard-acceptance-runtime"})
	return err
}
