package dashboard

import (
	"encoding/json"
	"sort"
	"strings"

	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/util/validation"
)

const (
	recordLabel = prefix + "record"
	specKey     = "spec.json"
)

type AssetRef struct {
	Kind      string `json:"kind"`
	Namespace string `json:"namespace"`
	Name      string `json:"name"`
	Version   string `json:"version,omitempty"`
	Channel   string `json:"channel,omitempty"`
}

func (a AssetRef) identity() string {
	return a.Kind + "/" + a.Namespace + "/" + a.Name
}

func (a AssetRef) versionKey() string {
	return a.identity() + "/" + a.Version
}

type CapabilitySpec struct {
	Kind              string     `json:"kind"`
	Name              string     `json:"name"`
	Version           string     `json:"version"`
	Description       string     `json:"description,omitempty"`
	Model             string     `json:"model,omitempty"`
	Fallback          string     `json:"fallback,omitempty"`
	ServiceRef        string     `json:"serviceRef,omitempty"`
	CredentialRef     string     `json:"credentialRef,omitempty"`
	Digest            string     `json:"digest,omitempty"`
	Entry             string     `json:"entry,omitempty"`
	Transport         string     `json:"transport,omitempty"`
	RemoteTool        string     `json:"remoteTool,omitempty"`
	Tools             []string   `json:"tools,omitempty"`
	Requires          []AssetRef `json:"requires,omitempty"`
	AllowedNamespaces []string   `json:"allowedNamespaces,omitempty"`
}

type Capability struct {
	CapabilitySpec
	Namespace       string  `json:"namespace"`
	Source          Ref     `json:"source"`
	ResourceVersion string  `json:"resourceVersion"`
	References      []Usage `json:"references"`
	Lifecycle       string  `json:"lifecycle,omitempty"`
}

type Usage struct {
	Agent     string   `json:"agent"`
	Namespace string   `json:"namespace"`
	Alias     string   `json:"alias"`
	Binding   Ref      `json:"binding"`
	Direct    bool     `json:"direct"`
	Version   string   `json:"version"`
	Channel   string   `json:"channel,omitempty"`
	Loaded    string   `json:"loaded,omitempty"`
	Path      []string `json:"path"`
	Observed  bool     `json:"observed,omitempty"`
}

type BindingItem struct {
	Alias        string   `json:"alias"`
	Asset        AssetRef `json:"asset"`
	AllowedTools []string `json:"allowedTools,omitempty"`
}

type BindingSpec struct {
	Agent    string        `json:"agent"`
	Revision int64         `json:"revision"`
	Items    []BindingItem `json:"items"`
	Previous []BindingItem `json:"previous"`
}

type Binding struct {
	BindingSpec
	Source          Ref               `json:"source"`
	ResourceVersion string            `json:"resourceVersion"`
	Resolved        []ResolvedBinding `json:"resolved"`
	Reported        []RuntimeReport   `json:"reported"`
	Problems        []DependencyIssue `json:"problems,omitempty"`
}

type ChannelSpec struct {
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	Channel string `json:"channel"`
	Version string `json:"version"`
}

type Channel struct {
	ChannelSpec
	Source          Ref    `json:"source"`
	ResourceVersion string `json:"resourceVersion"`
}

type ResolvedBinding struct {
	Alias   string   `json:"alias"`
	Asset   AssetRef `json:"asset"`
	State   string   `json:"state"`
	Version string   `json:"version,omitempty"`
}

type RuntimeReport struct {
	Agent      string            `json:"agent"`
	Replica    string            `json:"replica"`
	ReplicaUID string            `json:"replicaUID"`
	BindingUID string            `json:"bindingUID"`
	Revision   int64             `json:"revision"`
	Loaded     map[string]string `json:"loaded,omitempty"`
	Time       string            `json:"time,omitempty"`
	Source     Ref               `json:"source"`
}

type DependencyIssue struct {
	Alias string   `json:"alias"`
	Asset AssetRef `json:"asset"`
	State string   `json:"state"`
}

type Catalog struct {
	Assets   []Capability `json:"assets"`
	Bindings []Binding    `json:"bindings"`
	Channels []Channel    `json:"channels"`
	Invalid  []Ref        `json:"invalid"`
}

type catalogIndex struct {
	assets   map[string]*Capability
	channels map[string]string
}

func buildCatalog(objects []*unstructured.Unstructured, inventory map[string]indexed) Catalog {
	result := Catalog{Assets: []Capability{}, Bindings: []Binding{}, Channels: []Channel{}, Invalid: []Ref{}}
	reports := make(map[string][]RuntimeReport)
	for _, obj := range objects {
		source := ref("configmaps", obj)
		if obj.GetLabels()[prefix+"managed"] != "true" {
			continue
		}
		rv := obj.GetResourceVersion()
		raw := value(obj, "data", specKey)
		ok := true
		switch obj.GetLabels()[recordLabel] {
		case "capability":
			var spec CapabilitySpec
			ok = decode(raw, &spec) && validCapability(spec, obj.GetNamespace())
			if ok {
				result.Assets = append(result.Assets, Capability{
					CapabilitySpec: spec, Source: source, Namespace: obj.GetNamespace(), ResourceVersion: rv, References: []Usage{},
					Lifecycle: obj.GetAnnotations()[prefix+"lifecycle"],
				})
			}
		case "binding":
			var spec BindingSpec
			ok = decode(raw, &spec) && validBinding(spec)
			if ok {
				result.Bindings = append(result.Bindings, Binding{BindingSpec: spec, Source: source, ResourceVersion: rv, Resolved: []ResolvedBinding{}})
			}
		case "channel":
			var spec ChannelSpec
			ok = decode(raw, &spec) && identifier(spec.Channel) &&
				validAsset(AssetRef{Kind: spec.Kind, Namespace: obj.GetNamespace(), Name: spec.Name, Version: spec.Version})
			if ok {
				result.Channels = append(result.Channels, Channel{ChannelSpec: spec, Source: source, ResourceVersion: rv})
			}
		case "runtime-status":
			var report RuntimeReport
			ok = decode(raw, &report) && identifier(report.Agent) && identifier(report.Replica) &&
				report.BindingUID != "" && report.ReplicaUID != "" && report.Revision > 0
			if ok {
				replica := inventory[report.ReplicaUID]
				if replica.obj == nil || replica.obj.GetKind() != "Pod" || replica.obj.GetNamespace() != obj.GetNamespace() ||
					replica.obj.GetName() != report.Replica {
					continue
				}
				agent, _ := agentIdentity(replica.key, replica.obj, inventory)
				if agent != report.Agent {
					continue
				}
				report.Source = source
				key := obj.GetNamespace() + "/" + report.Agent
				reports[key] = append(reports[key], report)
			}
		default:
			continue
		}
		if !ok {
			result.Invalid = append(result.Invalid, source)
		}
	}
	sort.Slice(result.Assets, func(i, j int) bool {
		return result.Assets[i].assetRef().versionKey() < result.Assets[j].assetRef().versionKey()
	})
	index := result.index()
	for i := range result.Bindings {
		binding := &result.Bindings[i]
		binding.Reported = confirmedReports(reports[binding.Source.Namespace+"/"+binding.Agent], binding.Source.UID, binding.Revision)
		for _, item := range binding.Items {
			asset, state := index.resolve(item.Asset, binding.Source.Namespace)
			entry := ResolvedBinding{Alias: item.Alias, Asset: item.Asset, State: state}
			if asset != nil {
				entry.Version = asset.Version
				index.link(binding, item, asset, nil, make(map[string]bool), make(map[string]bool))
			}
			index.linkObservedVersions(binding, item, entry.Version)
			binding.Resolved = append(binding.Resolved, entry)
		}
	}
	return result
}

func (c Catalog) index() catalogIndex {
	index := catalogIndex{assets: make(map[string]*Capability), channels: make(map[string]string)}
	for i := range c.Assets {
		asset := &c.Assets[i]
		key := asset.assetRef().versionKey()
		if _, exists := index.assets[key]; exists {
			// Duplicate declarations cannot be resolved unambiguously.
			index.assets[key] = nil
		} else {
			index.assets[key] = asset
		}
	}
	for _, channel := range c.Channels {
		key := AssetRef{Kind: channel.Kind, Namespace: channel.Source.Namespace, Name: channel.Name}.identity() + "/" + channel.Channel
		if _, exists := index.channels[key]; exists {
			index.channels[key] = ""
		} else {
			index.channels[key] = channel.Version
		}
	}
	return index
}

func (a Capability) assetRef() AssetRef {
	return AssetRef{Kind: a.Kind, Namespace: a.Namespace, Name: a.Name, Version: a.Version}
}

func (i catalogIndex) resolve(ref AssetRef, consumerNamespace string) (*Capability, string) {
	if ref.Namespace == "" {
		ref.Namespace = consumerNamespace
	}
	if ref.Channel != "" {
		ref.Version = i.channels[ref.identity()+"/"+ref.Channel]
	}
	if ref.Version == "" {
		return nil, "unresolved"
	}
	asset, exists := i.assets[ref.versionKey()]
	if !exists {
		return nil, "unresolved"
	}
	if asset == nil {
		return nil, "ambiguous"
	}
	if consumerNamespace != asset.Namespace {
		for _, namespace := range asset.AllowedNamespaces {
			if namespace == consumerNamespace {
				return asset, "resolved"
			}
		}
		return nil, "not-shared"
	}
	return asset, "resolved"
}

func (i catalogIndex) linkObservedVersions(binding *Binding, item BindingItem, desired string) {
	seen := make(map[string]bool)
	for _, report := range binding.Reported {
		version := report.Loaded[item.Alias]
		if version == "" {
			continue
		}
		ref, known := reportedAsset(binding, item, report)
		if !known {
			continue
		}
		if ref.Namespace == "" {
			ref.Namespace = binding.Source.Namespace
		}
		ref.Version, ref.Channel = version, ""
		if seen[ref.versionKey()] || (report.Revision == binding.Revision && version == desired) {
			continue
		}
		seen[ref.versionKey()] = true
		if asset := i.assets[ref.versionKey()]; asset != nil {
			asset.References = append(asset.References, Usage{
				Agent: binding.Agent, Namespace: binding.Source.Namespace, Alias: item.Alias, Binding: binding.Source,
				Direct: true, Version: version, Loaded: version, Path: []string{ref.versionKey()}, Observed: true,
			})
		}
	}
}

func reportedAsset(binding *Binding, item BindingItem, report RuntimeReport) (AssetRef, bool) {
	if report.Revision == binding.Revision {
		return item.Asset, true
	}
	if report.Revision == binding.Revision-1 {
		for _, previous := range binding.Previous {
			if previous.Alias == item.Alias && previous.Asset.Version != "" {
				return previous.Asset, true
			}
		}
	}
	return AssetRef{}, false
}

func (i catalogIndex) link(binding *Binding, item BindingItem, asset *Capability, path []string, chain, visited map[string]bool) {
	key := asset.assetRef().versionKey()
	if chain[key] {
		binding.Problems = append(binding.Problems, DependencyIssue{Alias: item.Alias, Asset: asset.assetRef(), State: "cycle"})
		return
	}
	if visited[key] {
		return
	}
	if len(visited) >= 200 {
		if len(visited) == 200 {
			binding.Problems = append(binding.Problems, DependencyIssue{Alias: item.Alias, Asset: asset.assetRef(), State: "depth-limit"})
			visited[key] = true
		}
		return
	}
	visited[key] = true
	chain[key] = true
	defer delete(chain, key)
	current := append(append([]string(nil), path...), key)
	use := Usage{
		Agent: binding.Agent, Namespace: binding.Source.Namespace, Alias: item.Alias, Binding: binding.Source,
		Direct: len(path) == 0, Version: asset.Version, Path: current,
	}
	if use.Direct {
		use.Channel = item.Asset.Channel
		use.Loaded = loadedVersion(binding.Reported, binding.Revision, item.Alias)
	}
	asset.References = append(asset.References, use)
	for _, dependency := range asset.Requires {
		if dependency.Namespace == "" {
			dependency.Namespace = asset.Namespace
		}
		if next, state := i.resolve(dependency, binding.Source.Namespace); next != nil {
			i.link(binding, item, next, current, chain, visited)
		} else if len(binding.Problems) < 100 {
			binding.Problems = append(binding.Problems, DependencyIssue{Alias: item.Alias, Asset: dependency, State: state})
		}
	}
}

func confirmedReports(reports []RuntimeReport, bindingUID string, desired int64) []RuntimeReport {
	latest := make(map[string]RuntimeReport)
	for _, report := range reports {
		if report.BindingUID != bindingUID || report.Revision > desired {
			continue
		}
		old, exists := latest[report.ReplicaUID]
		if !exists || old.Revision < report.Revision || (old.Revision == report.Revision && old.Time < report.Time) {
			latest[report.ReplicaUID] = report
		}
	}
	var result []RuntimeReport
	for _, report := range latest {
		result = append(result, report)
	}
	sort.Slice(result, func(i, j int) bool { return result[i].Replica < result[j].Replica })
	return result
}

func loadedVersion(reports []RuntimeReport, revision int64, alias string) string {
	if len(reports) == 0 {
		return ""
	}
	version := reports[0].Loaded[alias]
	for _, report := range reports {
		if report.Revision != revision || report.Loaded[alias] != version {
			return ""
		}
	}
	return version
}

func decode(raw string, into any) bool {
	return raw != "" && len(raw) <= 262144 && json.Unmarshal([]byte(raw), into) == nil
}

func validAsset(ref AssetRef) bool {
	return validKind(ref.Kind) && identifier(ref.Namespace) && identifier(ref.Name) && identifier(ref.Version)
}

func validCapability(spec CapabilitySpec, namespace string) bool {
	if !validAsset(AssetRef{Kind: spec.Kind, Namespace: namespace, Name: spec.Name, Version: spec.Version}) || len(spec.Requires) > 50 {
		return false
	}
	for _, dependency := range spec.Requires {
		if dependency.Namespace == "" {
			dependency.Namespace = namespace
		}
		if dependency.Channel != "" || !validAsset(dependency) {
			return false
		}
	}
	return true
}

func validKind(kind string) bool {
	switch kind {
	case "model", "tool", "skill", "mcp":
		return true
	default:
		return false
	}
}

func validBinding(spec BindingSpec) bool {
	if !identifier(spec.Agent) || spec.Revision < 1 || len(spec.Items) > 100 {
		return false
	}
	seen := make(map[string]bool, len(spec.Items))
	for _, item := range spec.Items {
		ref := item.Asset
		if !identifier(item.Alias) || seen[item.Alias] || !validKind(ref.Kind) || !identifier(ref.Name) ||
			(ref.Namespace != "" && !identifier(ref.Namespace)) || ((ref.Version == "") == (ref.Channel == "")) ||
			!identifier(first(ref.Version, ref.Channel)) {
			return false
		}
		seen[item.Alias] = true
	}
	return true
}

func identifier(raw string) bool {
	return raw != "" && strings.TrimSpace(raw) == raw && len(validation.IsDNS1123Subdomain(raw)) == 0
}
