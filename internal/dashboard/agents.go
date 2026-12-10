package dashboard

import (
	"sort"
	"strconv"
	"strings"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

const prefix = "dashboard.agc.cloud.tencent.com/"

type Ref struct {
	Resource  string `json:"resource"`
	Kind      string `json:"kind"`
	Namespace string `json:"namespace,omitempty"`
	Name      string `json:"name"`
	UID       string `json:"uid,omitempty"`
}

type Resource struct {
	Ref
	Phase      string            `json:"phase,omitempty"`
	Reason     string            `json:"reason,omitempty"`
	Conditions []Condition       `json:"conditions,omitempty"`
	Attributes map[string]string `json:"attributes,omitempty"`
	Created    string            `json:"created,omitempty"`
	References []Ref             `json:"references,omitempty"`
}

type Condition struct {
	Type    string `json:"type"`
	Status  string `json:"status"`
	Reason  string `json:"reason,omitempty"`
	Message string `json:"message,omitempty"`
	Time    string `json:"time,omitempty"`
}

type Agent struct {
	ID        string     `json:"id"`
	Name      string     `json:"name"`
	Namespace string     `json:"namespace"`
	Versions  []string   `json:"versions"`
	Workloads []Resource `json:"workloads"`
	Instances []Resource `json:"instances"`
}

type Event struct {
	Ref
	Object  Ref    `json:"object"`
	Type    string `json:"type"`
	Reason  string `json:"reason"`
	Message string `json:"message"`
	Time    string `json:"time"`
	Count   int64  `json:"count"`
}

type View struct {
	Context       string                `json:"context"`
	Mode          string                `json:"mode"`
	ReadOnly      bool                  `json:"readOnly"`
	Discovery     string                `json:"discovery"`
	APIAvailable  bool                  `json:"apiAvailable"`
	Started       string                `json:"started"`
	NamespaceOnly []string              `json:"namespaceOnly"`
	Scopes        []observe.Scope       `json:"scopes"`
	Agents        []Agent               `json:"agents"`
	Resources     map[string][]Resource `json:"resources"`
	Events        []Event               `json:"events"`
	Changes       []observe.Change      `json:"changes"`
	Catalog       Catalog               `json:"catalog"`
}

type indexed struct {
	key string
	obj *unstructured.Unstructured
}

func FromSnapshot(snapshot observe.Snapshot, context, mode string, readOnly bool) View {
	view := View{
		Context: context, Mode: mode, ReadOnly: readOnly, Discovery: snapshot.Discovery,
		APIAvailable: snapshot.APIAvailable, NamespaceOnly: snapshot.NamespaceOnly, Scopes: snapshot.Scopes,
		Started: snapshot.Started.Format("2006-01-02T15:04:05Z07:00"), Changes: snapshot.Changes,
		Resources: make(map[string][]Resource), Agents: []Agent{}, Events: []Event{},
	}
	objects := make(map[string]indexed)
	agents := make(map[string]*Agent)
	versions := make(map[string]map[string]struct{})
	for key, items := range snapshot.Objects {
		for _, obj := range items {
			if obj.GetUID() != "" {
				objects[string(obj.GetUID())] = indexed{key: key, obj: obj}
			}
		}
	}
	view.Catalog = buildCatalog(snapshot.Objects["configmaps"], objects)
	for key, items := range snapshot.Objects {
		for _, obj := range items {
			switch key {
			case "events":
				view.Events = append(view.Events, projectEvent(obj))
				continue
			case "configmaps":
				continue
			}
			res := project(key, obj, objects)
			if id, version := agentIdentity(key, obj, objects); id != "" && obj.GetNamespace() != "" {
				index := obj.GetNamespace() + "/" + id
				agent, found := agents[index]
				if !found {
					agent = &Agent{ID: id, Name: id, Namespace: obj.GetNamespace(), Workloads: []Resource{}, Instances: []Resource{}, Versions: []string{}}
					agents[index] = agent
					versions[index] = make(map[string]struct{})
				}
				if version != "" {
					versions[index][version] = struct{}{}
					res.Attributes["agentVersion"] = version
				}
				res.Attributes["agent"] = index
				switch obj.GetKind() {
				case "Pod", "Sandbox":
					agent.Instances = append(agent.Instances, res)
				default:
					agent.Workloads = append(agent.Workloads, res)
				}
			}
			view.Resources[key] = append(view.Resources[key], res)
		}
	}
	for index, agent := range agents {
		for version := range versions[index] {
			agent.Versions = append(agent.Versions, version)
		}
		sort.Strings(agent.Versions)
		sortResources(agent.Workloads)
		sortResources(agent.Instances)
		view.Agents = append(view.Agents, *agent)
	}
	for _, binding := range view.Catalog.Bindings {
		key := binding.Source.Namespace + "/" + binding.Agent
		if _, exists := agents[key]; exists {
			continue
		}
		agent := Agent{
			ID: binding.Agent, Name: binding.Agent, Namespace: binding.Source.Namespace,
			Workloads: []Resource{}, Instances: []Resource{}, Versions: []string{},
		}
		agents[key] = &agent
		view.Agents = append(view.Agents, agent)
	}
	sort.Slice(view.Agents, func(i, j int) bool {
		return view.Agents[i].Namespace+"/"+view.Agents[i].ID < view.Agents[j].Namespace+"/"+view.Agents[j].ID
	})
	sort.Slice(view.Events, func(i, j int) bool { return view.Events[i].Time > view.Events[j].Time })
	return view
}

func agentIdentity(key string, obj *unstructured.Unstructured, objects map[string]indexed) (string, string) {
	version := obj.GetLabels()["app.kubernetes.io/version"]
	for depth := 0; depth < 8; depth++ {
		if version == "" {
			version = obj.GetLabels()["app.kubernetes.io/version"]
		}
		if id := obj.GetLabels()[prefix+"agent"]; id != "" {
			return id, version
		}
		if key == "agents.agc.cloud.tencent.com" && obj.GetKind() == "Agent" {
			return obj.GetName(), version
		}
		var owner indexed
		for _, ref := range obj.GetOwnerReferences() {
			if ref.Controller != nil && *ref.Controller {
				owner = objects[string(ref.UID)]
				break
			}
		}
		if owner.obj == nil || owner.obj.GetNamespace() != obj.GetNamespace() {
			break
		}
		obj, key = owner.obj, owner.key
	}
	return "", version
}

func sortResources(items []Resource) {
	sort.Slice(items, func(i, j int) bool {
		a, b := items[i], items[j]
		return a.Kind+"/"+a.Namespace+"/"+a.Name < b.Kind+"/"+b.Namespace+"/"+b.Name
	})
}

func project(key string, obj *unstructured.Unstructured, objects map[string]indexed) Resource {
	resource := Resource{
		Ref: ref(key, obj), Phase: value(obj, "status", "phase"), Reason: value(obj, "status", "reason"),
		Attributes: make(map[string]string), Created: value(obj, "metadata", "creationTimestamp"),
		Conditions: conditions(obj),
	}
	for _, owner := range obj.GetOwnerReferences() {
		if known := objects[string(owner.UID)]; known.obj != nil {
			resource.References = append(resource.References, ref(known.key, known.obj))
		} else {
			resource.References = append(resource.References, Ref{Kind: owner.Kind, Namespace: obj.GetNamespace(), Name: owner.Name, UID: string(owner.UID)})
		}
	}
	for _, field := range []string{"session", "run", "config-revision"} {
		if v := obj.GetLabels()[prefix+field]; v != "" {
			resource.Attributes[field] = v
		}
	}
	if obj.GetLabels()[probeLabel] == "true" {
		resource.add("acceptanceProbe", "true")
	}
	switch obj.GetKind() {
	case "Pod":
		podDetails(&resource, obj)
	case "PodSnapshot":
		resource.add("mode", value(obj, "spec", "mode"))
		resource.add("snapshotType", value(obj, "spec", "snapshotType"))
		resource.add("sourceNode", first(value(obj, "status", "source", "nodeName"), value(obj, "status", "sourceNode")))
		resource.link("pods", "Pod", value(obj, "spec", "sourcePodRef", "name"),
			first(value(obj, "status", "source", "podUID"), value(obj, "spec", "sourcePodRef", "uid")))
	case "PodRestore":
		resource.add("targetNode", value(obj, "status", "targetNode"))
		resource.link("podsnapshots.agc.cloud.tencent.com", "PodSnapshot",
			value(obj, "spec", "snapshotRef", "name"), first(value(obj, "status", "snapshotUID"), value(obj, "spec", "snapshotRef", "uid")))
		resource.link("pods", "Pod", first(value(obj, "status", "targetName"), value(obj, "spec", "targetPod", "name")),
			value(obj, "status", "targetUID"))
	case "Sandbox", "SandboxClaim":
		resource.link("pods", "Pod", first(value(obj, "status", "podName"), value(obj, "status", "podRef", "name")),
			value(obj, "status", "podUID"))
	case "PersistentVolumeClaim":
		resource.add("storageClass", value(obj, "spec", "storageClassName"))
		resource.link("persistentvolumes", "PersistentVolume", value(obj, "spec", "volumeName"), "")
	case "Deployment", "DaemonSet", "StatefulSet", "ReplicaSet":
		resource.add("readyReplicas", value(obj, "status", "readyReplicas"))
		resource.add("replicas", value(obj, "status", "replicas"))
	case "Node":
		resource.add("pool", first(obj.GetLabels()["tke.cloud.tencent.com/nodepool-id"], obj.GetLabels()["cloud.tencent.com/nodepool-id"]))
		resource.add("allocatableCPU", value(obj, "status", "allocatable", "cpu"))
		resource.add("allocatableMemory", value(obj, "status", "allocatable", "memory"))
		resource.add("unschedulable", value(obj, "spec", "unschedulable"))
		resource.add("architecture", value(obj, "status", "nodeInfo", "architecture"))
		resource.add("kubeletVersion", value(obj, "status", "nodeInfo", "kubeletVersion"))
		if taints, _, _ := unstructured.NestedSlice(obj.Object, "spec", "taints"); len(taints) > 0 {
			resource.Attributes["taintCount"] = strconv.Itoa(len(taints))
		}
	case "NodeMetrics", "PodMetrics":
		resource.add("cpuUsed", value(obj, "usage", "cpu"))
		resource.add("memoryUsed", value(obj, "usage", "memory"))
		resource.add("sampleTime", value(obj, "timestamp"))
		resource.add("sampleWindow", value(obj, "window"))
	case "RuntimeClass":
		resource.add("handler", value(obj, "handler"))
	case "SandboxSet", "SandboxWarmPool":
		resource.add("replicas", value(obj, "spec", "replicas"))
		resource.add("readyReplicas", value(obj, "status", "readyReplicas"))
		resource.add("availableReplicas", value(obj, "status", "availableReplicas"))
	case "Service":
		resource.add("serviceType", value(obj, "spec", "type"))
		selector, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "selector")
		var selectors []string
		for key, value := range selector {
			selectors = append(selectors, key+"="+value)
		}
		sort.Strings(selectors)
		resource.add("selector", strings.Join(selectors, ", "))
	case "EndpointSlice":
		resource.link("services", "Service", obj.GetLabels()["kubernetes.io/service-name"], "")
		endpoints, _, _ := unstructured.NestedSlice(obj.Object, "endpoints")
		ready := 0
		for _, endpoint := range endpoints {
			if fields, ok := endpoint.(map[string]any); ok {
				if value, present, _ := unstructured.NestedBool(fields, "conditions", "ready"); present && value {
					ready++
				}
			}
		}
		resource.Attributes["endpoints"] = strconv.Itoa(len(endpoints))
		resource.Attributes["reportedReady"] = strconv.Itoa(ready)
	case "NetworkPolicy":
		policyTypes, _, _ := unstructured.NestedStringSlice(obj.Object, "spec", "policyTypes")
		resource.add("policyTypes", strings.Join(policyTypes, ", "))
		selector, _, _ := unstructured.NestedStringMap(obj.Object, "spec", "podSelector", "matchLabels")
		var selectors []string
		for key, value := range selector {
			selectors = append(selectors, key+"="+value)
		}
		sort.Strings(selectors)
		resource.add("matchLabels", strings.Join(selectors, ", "))
	}
	return resource
}

func podDetails(r *Resource, obj *unstructured.Unstructured) {
	r.add("runtimeClass", value(obj, "spec", "runtimeClassName"))
	r.add("node", value(obj, "spec", "nodeName"))
	r.add("serviceAccount", value(obj, "spec", "serviceAccountName"))
	r.link("serviceaccounts", "ServiceAccount", value(obj, "spec", "serviceAccountName"), "")
	for _, condition := range r.Conditions {
		if condition.Status == "True" && (condition.Type == "PodScheduled" || condition.Type == "Ready") {
			r.add(condition.Type+"At", condition.Time)
		}
	}
	if node := value(obj, "spec", "nodeName"); node != "" {
		r.References = append(r.References, Ref{Resource: "nodes", Kind: "Node", Name: node})
	}
	volumes, _, _ := unstructured.NestedSlice(obj.Object, "spec", "volumes")
	for _, volume := range volumes {
		if item, ok := volume.(map[string]any); ok {
			claim, _, _ := unstructured.NestedString(item, "persistentVolumeClaim", "claimName")
			r.link("persistentvolumeclaims", "PersistentVolumeClaim", claim, "")
		}
	}
	for _, field := range []string{"initContainers", "containers"} {
		containers, _, _ := unstructured.NestedSlice(obj.Object, "spec", field)
		cpu, memory := resource.Quantity{}, resource.Quantity{}
		for _, container := range containers {
			if item, ok := container.(map[string]any); ok {
				name, _, _ := unstructured.NestedString(item, "name")
				image, _, _ := unstructured.NestedString(item, "image")
				if name != "" {
					r.add("image/"+name, image)
				}
				if field == "containers" {
					quantity(item, "cpu", &cpu)
					quantity(item, "memory", &memory)
				}
			}
		}
		if field == "containers" {
			r.add("applicationCPURequested", cpu.String())
			r.add("applicationMemoryRequested", memory.String())
		}
	}
}

func quantity(container map[string]any, name string, total *resource.Quantity) {
	raw, _, _ := unstructured.NestedString(container, "resources", "requests", name)
	if parsed, err := resource.ParseQuantity(raw); err == nil {
		total.Add(parsed)
	}
}

func (r *Resource) add(name, value string) {
	if value != "" {
		r.Attributes[name] = value
	}
}

func (r *Resource) link(resource, kind, name, uid string) {
	if name != "" || uid != "" {
		r.References = append(r.References, Ref{Resource: resource, Kind: kind, Namespace: r.Namespace, Name: name, UID: uid})
	}
}

func conditions(obj *unstructured.Unstructured) []Condition {
	raw, _, _ := unstructured.NestedSlice(obj.Object, "status", "conditions")
	var result []Condition
	for _, entry := range raw {
		if item, ok := entry.(map[string]any); ok {
			condition := &unstructured.Unstructured{Object: item}
			result = append(result, Condition{
				Type: value(condition, "type"), Status: value(condition, "status"),
				Reason: value(condition, "reason"), Message: limit(value(condition, "message"), 1500),
				Time: value(condition, "lastTransitionTime"),
			})
		}
	}
	return result
}

func projectEvent(obj *unstructured.Unstructured) Event {
	return Event{
		Ref: ref("events", obj),
		Object: Ref{
			Kind: value(obj, "involvedObject", "kind"), Namespace: value(obj, "involvedObject", "namespace"),
			Name: value(obj, "involvedObject", "name"), UID: value(obj, "involvedObject", "uid"),
		},
		Type: value(obj, "type"), Reason: value(obj, "reason"), Message: limit(value(obj, "message"), 2000),
		Time:  first(value(obj, "lastTimestamp"), value(obj, "eventTime"), value(obj, "metadata", "creationTimestamp")),
		Count: eventCount(obj),
	}
}

func eventCount(obj *unstructured.Unstructured) int64 {
	if count, ok, _ := unstructured.NestedInt64(obj.Object, "count"); ok && count > 0 {
		return count
	}
	return 1
}

func ref(key string, obj *unstructured.Unstructured) Ref {
	return Ref{Resource: key, Kind: obj.GetKind(), Namespace: obj.GetNamespace(), Name: obj.GetName(), UID: string(obj.GetUID())}
}

func value(obj *unstructured.Unstructured, path ...string) string {
	v, _, _ := unstructured.NestedFieldNoCopy(obj.Object, path...)
	switch val := v.(type) {
	case string:
		return val
	case int64:
		return strconv.FormatInt(val, 10)
	case bool:
		if val {
			return "true"
		}
		return "false"
	default:
		return ""
	}
}

func first(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

func limit(s string, count int) string {
	runes := []rune(s)
	if len(runes) > count {
		return string(runes[:count]) + "…"
	}
	return s
}
