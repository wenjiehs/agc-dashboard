package dashboard

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"

	"github.com/wenjiehs/agc-dashboard/internal/kube"
	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

var configMaps = kube.Resource{Version: "v1", Name: "configmaps", Kind: "ConfigMap", Namespaced: true}

type ChangeRequest struct {
	Action    string          `json:"action"`
	Namespace string          `json:"namespace"`
	Name      string          `json:"name,omitempty"`
	Kind      string          `json:"kind,omitempty"`
	Alias     string          `json:"alias,omitempty"`
	Version   string          `json:"version,omitempty"`
	Source    string          `json:"source,omitempty"`
	SourceUID string          `json:"sourceUID,omitempty"`
	Expected  *AssetRef       `json:"expected,omitempty"`
	Items     []BindingItem   `json:"items,omitempty"`
	Asset     *CapabilitySpec `json:"asset,omitempty"`
	Token     string          `json:"token,omitempty"`
}

type Impact struct {
	Namespace string   `json:"namespace"`
	Agent     string   `json:"agent"`
	Before    []string `json:"before"`
	After     []string `json:"after"`
}

type Proposal struct {
	Action          string   `json:"action"`
	Target          Ref      `json:"target"`
	Before          string   `json:"before,omitempty"`
	After           string   `json:"after"`
	Impact          []Impact `json:"impact"`
	LimitedCoverage bool     `json:"limitedCoverage"`
	Preflight       string   `json:"preflight"`
	Token           string   `json:"token"`
}

type mutation struct {
	proposal Proposal
	object   *unstructured.Unstructured
	create   bool
	resource kube.Resource
}

type currentCatalog struct {
	catalog  Catalog
	lookup   map[string]*unstructured.Unstructured
	limited  bool
	revision string
}

func freshCatalog(ctx context.Context, client *kube.Client, namespaces []string, verifyRuntime bool) (currentCatalog, error) {
	result := currentCatalog{lookup: make(map[string]*unstructured.Unstructured), limited: len(namespaces) > 0}
	scopes := namespaces
	if len(scopes) == 0 {
		scopes = []string{""}
	}
	var latest []*unstructured.Unstructured
	var firstError error
	reads := 0
	for _, namespace := range scopes {
		items, _, err := client.List(ctx, configMaps, namespace, observe.ManifestLabel+"=true")
		if err != nil {
			result.limited = true
			if firstError == nil {
				firstError = err
			}
			continue
		}
		reads++
		for i := range items {
			obj := &items[i]
			latest = append(latest, obj)
			result.lookup[obj.GetNamespace()+"/"+obj.GetName()] = obj
		}
	}
	if reads == 0 && firstError != nil {
		return result, firstError
	}
	sort.Slice(latest, func(i, j int) bool {
		return latest[i].GetNamespace()+"/"+latest[i].GetName() < latest[j].GetNamespace()+"/"+latest[j].GetName()
	})
	hash := sha256.New()
	for _, entry := range latest {
		if entry.GetLabels()[recordLabel] != "runtime-status" {
			fmt.Fprintln(hash, entry.GetNamespace(), entry.GetName(), entry.GetUID(), entry.GetResourceVersion())
		}
	}
	result.revision = hex.EncodeToString(hash.Sum(nil))
	var inventory map[string]indexed
	if verifyRuntime && !result.limited {
		inventory = make(map[string]indexed)
		podList, _, err := client.List(ctx, pods, "", "")
		if err != nil {
			return result, fmt.Errorf("read running replicas for version retirement: %w", err)
		}
		for i := range podList {
			obj := &podList[i]
			inventory[string(obj.GetUID())] = indexed{key: "pods", obj: obj}
		}
	}
	result.catalog = buildCatalog(latest, inventory)
	if verifyRuntime {
		unverifiedRuntimeReferences(&result, latest, inventory)
	}
	return result, nil
}

func unverifiedRuntimeReferences(result *currentCatalog, records []*unstructured.Unstructured, inventory map[string]indexed) {
	verified := make(map[string]bool)
	for _, binding := range result.catalog.Bindings {
		for _, report := range binding.Reported {
			if report.Revision != binding.Revision {
				result.limited = true
			}
			verified[report.Source.UID] = true
		}
	}
	for _, obj := range records {
		if obj.GetLabels()[recordLabel] != "runtime-status" || verified[string(obj.GetUID())] {
			continue
		}
		var report RuntimeReport
		if decode(value(obj, "data", specKey), &report) && inventory[report.ReplicaUID].obj != nil {
			result.limited = true
			return
		}
	}
}

func prepare(change ChangeRequest, current currentCatalog, namespaces []string) (mutation, error) {
	if !identifier(change.Namespace) {
		return mutation{}, errors.New("a valid target namespace is required")
	}
	if len(namespaces) != 0 {
		withinScope := false
		for _, namespace := range namespaces {
			withinScope = withinScope || namespace == change.Namespace
		}
		if !withinScope {
			return mutation{}, errors.New("the target namespace is outside the Dashboard's configured scope")
		}
	}
	next := current.catalog
	next.Assets = append([]Capability(nil), next.Assets...)
	next.Bindings = append([]Binding(nil), next.Bindings...)
	next.Channels = append([]Channel(nil), next.Channels...)
	m := mutation{resource: configMaps, proposal: Proposal{Action: change.Action, LimitedCoverage: current.limited, Impact: []Impact{}}}
	var original *unstructured.Unstructured
	var previous any
	var desired any
	var retire bool
	switch change.Action {
	case "publish":
		if change.Asset == nil {
			return m, errors.New("an immutable capability version is required")
		}
		spec := *change.Asset
		asset := Capability{CapabilitySpec: spec, Namespace: change.Namespace}
		if !validCapability(spec, change.Namespace) {
			return m, errors.New("capability kind, name and version must be valid")
		}
		for _, existing := range next.Assets {
			if existing.assetRef() == asset.assetRef() {
				return m, errors.New("this capability version already exists")
			}
		}
		name := "cap-" + spec.Kind + "-" + spec.Name + "-" + spec.Version
		if !identifier(name) {
			return m, errors.New("the generated capability object name is invalid")
		}
		m.create = true
		m.object = newConfigMap(change.Namespace, name, "capability", true)
		next.Assets = append(next.Assets, asset)
		if err := verifyDependencies(next.index(), asset.assetRef(), change.Namespace, map[string]bool{}, map[string]bool{}); err != nil {
			return m, err
		}
		desired = spec
	case "pilot", "update-binding", "rollback":
		pos := bindingPosition(next.Bindings, change.Namespace, change.Name)
		if pos < 0 {
			return m, errors.New("the Agent binding was not found in the readable scope")
		}
		binding := &next.Bindings[pos]
		if change.SourceUID == "" || change.SourceUID != binding.Source.UID {
			return m, errors.New("the Agent binding UID is missing or was replaced; reload the source object")
		}
		original = current.lookup[binding.Source.Namespace+"/"+binding.Source.Name]
		previous = binding.BindingSpec
		items := append([]BindingItem(nil), binding.Items...)
		switch change.Action {
		case "pilot":
			found := false
			for i := range items {
				if items[i].Alias == change.Alias {
					if change.Expected == nil || canonicalRef(*change.Expected, change.Namespace) != canonicalRef(items[i].Asset, change.Namespace) {
						return m, errors.New("the Agent alias no longer refers to the selected capability binding")
					}
					items[i].Asset.Version = change.Version
					items[i].Asset.Channel = ""
					found = true
				}
			}
			if !found {
				return m, errors.New("the selected Agent binding alias was not found")
			}
		case "update-binding":
			if change.Items == nil {
				return m, errors.New("the updated binding list is required")
			}
			items = change.Items
		case "rollback":
			if binding.Previous == nil {
				return m, errors.New("the binding does not have a previous revision")
			}
			items = binding.Previous
		}
		history, err := pinBindingVersions(next.index(), binding.Items, change.Namespace)
		if err != nil {
			return m, err
		}
		spec := BindingSpec{Agent: binding.Agent, Revision: binding.Revision + 1, Items: items, Previous: history}
		if !validBinding(spec) {
			return m, errors.New("the proposed Agent binding is invalid")
		}
		if err := verifyBindingAssets(next.index(), items, change.Namespace); err != nil {
			return m, err
		}
		binding.BindingSpec = spec
		desired = spec
	case "promote":
		if !validAsset(AssetRef{Kind: change.Kind, Namespace: change.Namespace, Name: change.Name, Version: change.Version}) {
			return m, errors.New("a valid capability and target version are required")
		}
		target := AssetRef{Kind: change.Kind, Namespace: change.Namespace, Name: change.Name, Version: change.Version}
		if err := verifyDependencies(next.index(), target, change.Namespace, map[string]bool{}, map[string]bool{}); err != nil {
			return m, err
		}
		channel := ChannelSpec{Kind: change.Kind, Name: change.Name, Channel: "stable", Version: change.Version}
		name := "channel-" + change.Kind + "-" + change.Name + "-stable"
		channelCount := 0
		for i := range next.Channels {
			entry := &next.Channels[i]
			if entry.Source.Namespace == change.Namespace && entry.Kind == change.Kind && entry.Name == change.Name && entry.Channel == "stable" {
				channelCount++
				original = current.lookup[entry.Source.Namespace+"/"+entry.Source.Name]
				previous = entry.ChannelSpec
				entry.ChannelSpec = channel
			}
		}
		if channelCount > 1 {
			return m, errors.New("stable channel has duplicate declarations")
		}
		if original == nil {
			if !identifier(name) {
				return m, errors.New("the generated stable channel object name is invalid")
			}
			m.create = true
			m.object = newConfigMap(change.Namespace, name, "channel", false)
			next.Channels = append(next.Channels, Channel{ChannelSpec: channel, Source: ref("configmaps", m.object)})
		}
		desired = channel
	case "retire":
		if current.limited {
			return m, errors.New("retirement requires complete ConfigMap visibility across namespaces")
		}
		if len(current.catalog.Invalid) != 0 {
			return m, errors.New("some catalog records are invalid; resolve them before retiring a version")
		}
		target := AssetRef{Kind: change.Kind, Namespace: change.Namespace, Name: change.Name, Version: change.Version}
		if !validAsset(target) {
			return m, errors.New("a valid capability version is required")
		}
		asset := current.catalog.index().assets[target.versionKey()]
		if asset == nil || asset.Lifecycle == "retired" {
			return m, errors.New("the capability version is missing, ambiguous or already retired")
		}
		if len(asset.References) != 0 {
			return m, fmt.Errorf("version has %d known reference paths", len(asset.References))
		}
		for _, binding := range current.catalog.Bindings {
			if len(binding.Problems) != 0 {
				return m, errors.New("dependency coverage is incomplete; inspect unresolved bindings before retiring a version")
			}
			for _, item := range binding.Resolved {
				if item.State != "resolved" {
					return m, errors.New("some bindings remain unresolved; verify configuration before retiring a version")
				}
			}
			for _, item := range binding.Previous {
				if canonicalRef(item.Asset, binding.Source.Namespace) == target {
					return m, errors.New("the version is kept by an Agent rollback reference")
				}
			}
		}
		for _, item := range current.catalog.Assets {
			for _, dependency := range item.Requires {
				if canonicalRef(dependency, item.Namespace) == target {
					return m, errors.New("the version is required by another capability")
				}
			}
		}
		for _, channel := range current.catalog.Channels {
			if channel.Source.Namespace == target.Namespace && channel.Kind == target.Kind && channel.Name == target.Name && channel.Version == target.Version {
				return m, errors.New("move the channel before retiring its current version")
			}
		}
		original = current.lookup[asset.Source.Namespace+"/"+asset.Source.Name]
		previous = map[string]any{"name": asset.Name, "version": asset.Version, "lifecycle": "available"}
		desired = map[string]any{"name": asset.Name, "version": asset.Version, "lifecycle": "retired"}
		retire = true
	default:
		return m, errors.New("unsupported configuration operation")
	}
	if original != nil {
		m.object = original.DeepCopy()
		before, err := json.MarshalIndent(previous, "", "  ")
		if err != nil {
			return m, err
		}
		m.proposal.Before = string(before)
	}
	if m.object == nil {
		return m, errors.New("the Kubernetes source object is unavailable")
	}
	m.proposal.Target = ref("configmaps", m.object)
	var after []byte
	after, err := json.MarshalIndent(desired, "", "  ")
	if err != nil {
		return m, err
	}
	m.proposal.After = string(after)
	if retire {
		annotations := m.object.GetAnnotations()
		if annotations == nil {
			annotations = make(map[string]string)
		}
		annotations[prefix+"lifecycle"] = "retired"
		m.object.SetAnnotations(annotations)
	} else {
		if err := unstructured.SetNestedField(m.object.Object, m.proposal.After, "data", specKey); err != nil {
			return m, err
		}
	}
	m.proposal.Impact = calculateImpact(current.catalog, next)
	if change.Action == "promote" {
		if err := validatePromotion(next, m.proposal.Impact); err != nil {
			return m, err
		}
	}
	m.proposal.Token = proposalToken(m.proposal, m.object.GetResourceVersion(), current.revision)
	return m, nil
}

func pinBindingVersions(index catalogIndex, items []BindingItem, namespace string) ([]BindingItem, error) {
	result := append([]BindingItem{}, items...)
	for i, item := range result {
		if item.Asset.Channel == "" {
			continue
		}
		asset, _ := index.resolve(item.Asset, namespace)
		if asset == nil {
			return nil, errors.New("the current channel version could not be captured for rollback")
		}
		result[i].Asset = asset.assetRef()
	}
	return result, nil
}

func canonicalRef(ref AssetRef, namespace string) AssetRef {
	if ref.Namespace == "" {
		ref.Namespace = namespace
	}
	return ref
}

func verifyBindingAssets(index catalogIndex, items []BindingItem, namespace string) error {
	grants := make(map[AssetRef][]BindingItem)
	for _, item := range items {
		if err := verifyDependencies(index, item.Asset, namespace, map[string]bool{}, map[string]bool{}); err != nil {
			return err
		}
		asset, _ := index.resolve(item.Asset, namespace)
		if err := validateTools(item, asset); err != nil {
			return err
		}
		grants[asset.assetRef()] = append(grants[asset.assetRef()], item)
	}
	for ref := range grants {
		asset := index.assets[ref.versionKey()]
		for _, dependency := range asset.Requires {
			required := canonicalRef(dependency, asset.Namespace)
			if required.Kind != "tool" && required.Kind != "mcp" {
				continue
			}
			grant, exists := grants[required]
			if !exists {
				return fmt.Errorf("%s requires a binding for %s %s", asset.Name, required.Kind, required.Name)
			}
			if required.Kind == "mcp" && asset.RemoteTool != "" {
				permitted := false
				for _, item := range grant {
					for _, tool := range item.AllowedTools {
						permitted = permitted || tool == asset.RemoteTool
					}
				}
				if !permitted {
					return fmt.Errorf("MCP binding %s must allow %s for %s", required.Name, asset.RemoteTool, asset.Name)
				}
			}
		}
	}
	return nil
}

func newConfigMap(namespace, name, kind string, immutable bool) *unstructured.Unstructured {
	object := &unstructured.Unstructured{Object: map[string]any{"apiVersion": "v1", "kind": "ConfigMap", "immutable": immutable}}
	object.SetNamespace(namespace)
	object.SetName(name)
	object.SetLabels(map[string]string{observe.ManifestLabel: "true", recordLabel: kind})
	return object
}

func bindingPosition(bindings []Binding, namespace, name string) int {
	for i, binding := range bindings {
		if binding.Source.Namespace == namespace && binding.Source.Name == name {
			return i
		}
	}
	return -1
}

func verifyDependencies(index catalogIndex, ref AssetRef, consumer string, visiting, visited map[string]bool) error {
	asset, state := index.resolve(ref, consumer)
	if asset == nil {
		return fmt.Errorf("%s has a %s capability reference", ref.Name, state)
	}
	if asset.Lifecycle == "retired" {
		return fmt.Errorf("%s %s is retired", asset.Name, asset.Version)
	}
	key := asset.assetRef().versionKey()
	if visiting[key] {
		return errors.New("the proposed capability graph contains a dependency cycle")
	}
	if visited[key] {
		return nil
	}
	if len(visiting)+len(visited) >= 200 {
		return errors.New("the proposed dependency graph exceeds the preview limit")
	}
	visiting[key] = true
	for _, item := range asset.Requires {
		if item.Namespace == "" {
			item.Namespace = asset.Namespace
		}
		if err := verifyDependencies(index, item, consumer, visiting, visited); err != nil {
			return err
		}
	}
	delete(visiting, key)
	visited[key] = true
	return nil
}

func validateTools(binding BindingItem, asset *Capability) error {
	if asset == nil {
		return errors.New("the selected capability cannot be resolved")
	}
	tools := make(map[string]bool, len(asset.Tools))
	for _, item := range asset.Tools {
		tools[item] = true
	}
	for _, tool := range binding.AllowedTools {
		if !tools[tool] {
			return fmt.Errorf("tool %q is not declared by %s %s", tool, asset.Name, asset.Version)
		}
	}
	return nil
}

func validatePromotion(next Catalog, impacts []Impact) error {
	index := next.index()
	for _, effect := range impacts {
		for _, binding := range next.Bindings {
			if binding.Source.Namespace != effect.Namespace || binding.Agent != effect.Agent {
				continue
			}
			if err := verifyBindingAssets(index, binding.Items, effect.Namespace); err != nil {
				return fmt.Errorf("%s/%s: %w", effect.Namespace, effect.Agent, err)
			}
		}
	}
	return nil
}

func calculateImpact(before, after Catalog) []Impact {
	base, desired := versionsByAgent(before), versionsByAgent(after)
	list := []Impact{}
	for key, target := range desired {
		previous := base[key]
		if strings.Join(previous, "\n") == strings.Join(target, "\n") {
			continue
		}
		namespace, agent, _ := strings.Cut(key, "/")
		list = append(list, Impact{Namespace: namespace, Agent: agent, Before: previous, After: target})
	}
	sort.Slice(list, func(i, j int) bool {
		return list[i].Namespace+"/"+list[i].Agent < list[j].Namespace+"/"+list[j].Agent
	})
	return list
}

func versionsByAgent(catalog Catalog) map[string][]string {
	index := catalog.index()
	result := make(map[string][]string)
	for _, binding := range catalog.Bindings {
		key := binding.Source.Namespace + "/" + binding.Agent
		if _, exists := result[key]; !exists {
			result[key] = []string{}
		}
		for _, item := range binding.Items {
			collected := make(map[string]bool)
			collectVersions(index, item.Asset, binding.Source.Namespace, collected)
			tools := append([]string(nil), item.AllowedTools...)
			sort.Strings(tools)
			if item.Asset.Channel != "" {
				result[key] = append(result[key], item.Alias+" follows "+item.Asset.Channel)
			}
			for version := range collected {
				result[key] = append(result[key], item.Alias+"="+version+"["+strings.Join(tools, ",")+"]")
			}
		}
		sort.Strings(result[key])
	}
	return result
}

func collectVersions(index catalogIndex, ref AssetRef, consumer string, collected map[string]bool) {
	if len(collected) >= 200 {
		return
	}
	asset, state := index.resolve(ref, consumer)
	if asset == nil {
		collected[ref.identity()+"/"+first(ref.Version, ref.Channel)+":"+state] = true
		return
	}
	key := asset.assetRef().versionKey()
	if collected[key] {
		return
	}
	collected[key] = true
	for _, item := range asset.Requires {
		if item.Namespace == "" {
			item.Namespace = asset.Namespace
		}
		collectVersions(index, item, consumer, collected)
	}
}

func proposalToken(proposal Proposal, version, catalogRevision string) string {
	body, _ := json.Marshal(proposal)
	hash := sha256.New()
	hash.Write(body)
	fmt.Fprintln(hash, version, catalogRevision)
	return hex.EncodeToString(hash.Sum(nil))
}

func (m mutation) send(ctx context.Context, client *kube.Client, dryRun bool) (*unstructured.Unstructured, error) {
	api := client.For(m.resource, m.object.GetNamespace())
	var flags []string
	if dryRun {
		flags = []string{metav1.DryRunAll}
	}
	if m.create {
		return api.Create(ctx, m.object, metav1.CreateOptions{DryRun: flags, FieldManager: "agc-dashboard"})
	}
	return api.Update(ctx, m.object, metav1.UpdateOptions{DryRun: flags, FieldManager: "agc-dashboard"})
}

func (m mutation) checkAdmission(actual *unstructured.Unstructured) error {
	if m.object.GetName() != actual.GetName() || m.object.GetNamespace() != actual.GetNamespace() ||
		(!m.create && m.object.GetUID() != actual.GetUID()) {
		return errors.New("admission returned a different resource identity")
	}
	for key, value := range m.object.GetLabels() {
		if actual.GetLabels()[key] != value {
			return fmt.Errorf("admission changed label %s", key)
		}
	}
	if m.resource.Key() == "configmaps" {
		if value(m.object, "data", specKey) != value(actual, "data", specKey) ||
			m.object.GetAnnotations()[prefix+"lifecycle"] != actual.GetAnnotations()[prefix+"lifecycle"] ||
			value(m.object, "immutable") == "true" && value(actual, "immutable") != "true" {
			return errors.New("admission changed the catalog payload")
		}
		return nil
	}
	if !preserved(m.object.Object["spec"], actual.Object["spec"]) {
		return errors.New("admission changed a field in the requested probe spec")
	}
	return nil
}

func preserved(expected, actual any) bool {
	switch want := expected.(type) {
	case map[string]any:
		have, ok := actual.(map[string]any)
		if !ok {
			return false
		}
		for key, value := range want {
			if !preserved(value, have[key]) {
				return false
			}
		}
		return true
	case []any:
		have, ok := actual.([]any)
		if !ok || len(want) != len(have) {
			return false
		}
		for i, value := range want {
			if !preserved(value, have[i]) {
				return false
			}
		}
		return true
	default:
		wantJSON, _ := json.Marshal(want)
		haveJSON, _ := json.Marshal(actual)
		return string(wantJSON) == string(haveJSON)
	}
}
