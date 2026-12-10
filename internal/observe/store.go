package observe

import (
	"context"
	"errors"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/watch"

	"github.com/wenjiehs/agc-dashboard/internal/kube"
)

const ManifestLabel = "dashboard.agc.cloud.tencent.com/managed"

const historyLimit = 600

type Scope struct {
	Resource  kube.Resource `json:"resource"`
	Namespace string        `json:"namespace,omitempty"`
	State     string        `json:"state"`
	Updated   time.Time     `json:"updated"`
	Watching  bool          `json:"watching"`
}

type Change struct {
	Time      time.Time `json:"time"`
	Resource  string    `json:"resource"`
	Namespace string    `json:"namespace,omitempty"`
	Name      string    `json:"name,omitempty"`
	UID       string    `json:"uid,omitempty"`
	Action    string    `json:"action"`
	Before    string    `json:"before,omitempty"`
	After     string    `json:"after,omitempty"`
}

// Snapshot holds an immutable read view of the last observed object set.
// Only approved projections of these objects should be passed to the browser.
type Snapshot struct {
	Objects       map[string][]*unstructured.Unstructured
	Scopes        []Scope
	Changes       []Change
	Started       time.Time
	Discovery     string
	APIAvailable  bool
	NamespaceOnly []string
}

type tracked struct {
	Resource  kube.Resource
	Namespace string
}

type Store struct {
	client     *kube.Client
	namespaces []string

	mu           sync.RWMutex
	started      time.Time
	discovery    string
	apiAvailable bool
	scopes       map[tracked]Scope
	objects      map[tracked]map[string]*unstructured.Unstructured
	history      []Change
	journal      string
	log          *slog.Logger
}

func New(client *kube.Client, namespaces []string, journal string, log *slog.Logger) *Store {
	store := &Store{
		client: client, namespaces: append([]string(nil), namespaces...), log: log,
		started: time.Now().UTC(), discovery: "connecting",
		scopes: make(map[tracked]Scope), objects: make(map[tracked]map[string]*unstructured.Unstructured),
		journal: journal,
	}
	store.restoreJournal()
	return store
}

var allowed = map[string]map[string]bool{
	"": {
		"configmaps": true, "events": true, "namespaces": true, "nodes": true, "persistentvolumeclaims": true,
		"persistentvolumes": true, "pods": true, "resourcequotas": true, "serviceaccounts": true, "services": true,
	},
	"apps":                       {"daemonsets": true, "deployments": true, "replicasets": true, "statefulsets": true},
	"batch":                      {"jobs": true},
	"node.k8s.io":                {"runtimeclasses": true},
	"discovery.k8s.io":           {"endpointslices": true},
	"networking.k8s.io":          {"networkpolicies": true, "ingresses": true},
	"storage.k8s.io":             {"storageclasses": true, "volumeattachments": true},
	"metrics.k8s.io":             {"nodes": true, "pods": true},
	"agc.cloud.tencent.com":      {"podsnapshots": true, "podrestores": true, "agents": true},
	"agents.kruise.io":           {"sandboxes": true, "sandboxsets": true, "sandboxtemplates": true, "sandboxclaims": true},
	"agents.x-k8s.io":            {"sandboxes": true, "sandboxtemplates": true, "sandboxclaims": true, "sandboxwarmpools": true},
	"extensions.agents.x-k8s.io": {"sandboxtemplates": true, "sandboxclaims": true, "sandboxwarmpools": true},
}

func (s *Store) Run(ctx context.Context) {
	if s.journal != "" {
		go s.writeJournal(ctx)
	}
	active := make(map[tracked]context.CancelFunc)
	defer func() {
		for _, stop := range active {
			stop()
		}
	}()
	for {
		resources, err := s.client.Discover()
		s.mu.Lock()
		s.discovery = "ready"
		s.apiAvailable = err == nil || len(resources) != 0
		if err != nil {
			s.discovery = "partial"
			if !s.apiAvailable {
				s.discovery = "unreachable"
			}
		}
		discoveryDenied := apierrors.IsUnauthorized(err) || apierrors.IsForbidden(err)
		if discoveryDenied {
			for target, stop := range active {
				stop()
				delete(active, target)
				s.revoke(target, kube.Status(err))
			}
		}
		desired := make(map[tracked]bool)
		for _, resource := range resources {
			if discoveryDenied || !allowed[resource.Group][resource.Name] {
				continue
			}
			scopes := []string{""}
			if resource.Namespaced && len(s.namespaces) != 0 {
				scopes = s.namespaces
			}
			for _, namespace := range scopes {
				target := tracked{Resource: resource, Namespace: namespace}
				desired[target] = true
				if _, exists := active[target]; exists {
					continue
				}
				s.scopes[target] = Scope{Resource: resource, Namespace: namespace, State: "connecting"}
				watchCtx, stop := context.WithCancel(ctx)
				active[target] = stop
				go s.observe(watchCtx, target)
			}
		}
		if err == nil {
			for target, stop := range active {
				if desired[target] {
					continue
				}
				stop()
				delete(active, target)
				s.revoke(target, "unavailable")
				delete(s.scopes, target)
			}
		}
		s.mu.Unlock()
		if !wait(ctx, 45*time.Second) {
			return
		}
	}
}

func (s *Store) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	result := Snapshot{
		Objects: make(map[string][]*unstructured.Unstructured), Scopes: make([]Scope, 0, len(s.scopes)),
		Changes: s.visibleChanges(), Started: s.started,
		Discovery: s.discovery, APIAvailable: s.apiAvailable, NamespaceOnly: append([]string(nil), s.namespaces...),
	}
	for _, scope := range s.scopes {
		result.Scopes = append(result.Scopes, scope)
	}
	sort.Slice(result.Scopes, func(i, j int) bool {
		a, b := result.Scopes[i], result.Scopes[j]
		return a.Resource.Key()+"/"+a.Namespace < b.Resource.Key()+"/"+b.Namespace
	})
	for target, objects := range s.objects {
		key := target.Resource.Key()
		for _, obj := range objects {
			result.Objects[key] = append(result.Objects[key], obj)
		}
	}
	for _, objects := range result.Objects {
		sort.Slice(objects, func(i, j int) bool { return objectKey(objects[i]) < objectKey(objects[j]) })
	}
	return result
}

func (s *Store) visibleChanges() []Change {
	known := make(map[string]bool, len(s.scopes))
	for target, scope := range s.scopes {
		if _, listed := s.objects[target]; listed && scope.State != "forbidden" && scope.State != "unauthorized" {
			known[target.Resource.Key()+"/"+target.Namespace] = true
		}
	}
	result := make([]Change, 0, len(s.history))
	for _, change := range s.history {
		if (change.Resource == "" && s.apiAvailable) || known[change.Resource+"/"+change.Namespace] || known[change.Resource+"/"] {
			result = append(result, change)
		}
	}
	return result
}

func objectKey(obj *unstructured.Unstructured) string {
	return obj.GetNamespace() + "/" + obj.GetName()
}

func (s *Store) observe(ctx context.Context, target tracked) {
	selector := ""
	if target.Resource.Key() == "configmaps" {
		selector = ManifestLabel + "=true"
	}
	for ctx.Err() == nil {
		listCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
		list, version, err := s.client.List(listCtx, target.Resource, target.Namespace, selector)
		cancel()
		if err != nil {
			s.storeFailure(ctx, target, kube.Status(err))
			if !wait(ctx, 18*time.Second) {
				return
			}
			continue
		}
		s.replace(ctx, target, list)
		if !target.Resource.CanWatch {
			if !wait(ctx, 30*time.Second) {
				return
			}
			continue
		}
		for ctx.Err() == nil {
			watchCtx, stop := context.WithTimeout(ctx, 300*time.Second)
			stream, err := s.client.Watch(watchCtx, target.Resource, target.Namespace, selector, version)
			if err != nil {
				stop()
				s.disconnected(ctx, target, err)
				break
			}
			s.markWatch(ctx, target)
			err = s.consume(watchCtx, target, stream, &version)
			stream.Stop()
			stop()
			if err != nil {
				s.disconnected(ctx, target, err)
				break
			}
			if !wait(ctx, time.Second) {
				return
			}
		}
		if !wait(ctx, 5*time.Second) {
			return
		}
	}
}

func (s *Store) consume(ctx context.Context, target tracked, stream watch.Interface, version *string) error {
	for event := range stream.ResultChan() {
		if event.Type == watch.Error {
			return apierrors.FromObject(event.Object)
		}
		obj, ok := event.Object.(*unstructured.Unstructured)
		if !ok {
			return errors.New("Kubernetes watch delivered an unknown object representation")
		}
		if obj.GetResourceVersion() != "" {
			*version = obj.GetResourceVersion()
		}
		if event.Type != watch.Bookmark {
			s.change(ctx, target, event.Type, obj)
		}
	}
	return ctx.Err()
}

func (s *Store) replace(ctx context.Context, target tracked, list []unstructured.Unstructured) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	index := make(map[string]*unstructured.Unstructured, len(list))
	for i := range list {
		index[objectKey(&list[i])] = &list[i]
	}
	s.objects[target] = index
	s.scopes[target] = Scope{Resource: target.Resource, Namespace: target.Namespace, State: "readable", Updated: time.Now().UTC()}
}

func (s *Store) storeFailure(ctx context.Context, target tracked, state string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	scope := s.scopes[target]
	scope.State, scope.Watching = state, false
	s.scopes[target] = scope
	switch state {
	case "forbidden", "unauthorized", "unavailable":
		s.revoke(target, state)
	}
}

func (s *Store) revoke(target tracked, state string) {
	scope := s.scopes[target]
	scope.State, scope.Watching = state, false
	s.scopes[target] = scope
	delete(s.objects, target)
	keep := s.history[:0]
	for _, change := range s.history {
		if change.Resource != target.Resource.Key() ||
			(target.Namespace != "" && change.Namespace != target.Namespace) {
			keep = append(keep, change)
		}
	}
	s.history = keep
}

func (s *Store) markWatch(ctx context.Context, target tracked) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	scope := s.scopes[target]
	scope.Watching = true
	s.scopes[target] = scope
}

func (s *Store) disconnected(ctx context.Context, target tracked, err error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	scope := s.scopes[target]
	if apierrors.IsUnauthorized(err) {
		s.revoke(target, kube.Status(err))
		return
	}
	scope.Watching = false
	scope.State = "watch-" + kube.Status(err)
	s.scopes[target] = scope
	s.append(Change{Time: time.Now().UTC(), Resource: target.Resource.Key(), Namespace: target.Namespace, Action: "gap"})
	s.log.Debug("watch interrupted", "resource", target.Resource.Key(), "namespace", target.Namespace, "state", scope.State)
}

func (s *Store) change(ctx context.Context, target tracked, event watch.EventType, obj *unstructured.Unstructured) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if ctx.Err() != nil {
		return
	}
	key := objectKey(obj)
	objects := s.objects[target]
	if objects == nil {
		return
	}
	previous := objects[key]
	var before, after string
	if previous != nil {
		before = outline(previous)
	}
	switch event {
	case watch.Added, watch.Modified:
		objects[key] = obj
		after = outline(obj)
	case watch.Deleted:
		// A late deletion must not remove a newer object with the same name.
		if previous != nil && previous.GetUID() == obj.GetUID() {
			delete(objects, key)
		}
	default:
		return
	}
	now := time.Now().UTC()
	scope := s.scopes[target]
	scope.Updated = now
	s.scopes[target] = scope
	if before != after || event != watch.Modified {
		s.append(Change{
			Time: now, Resource: target.Resource.Key(), Namespace: obj.GetNamespace(),
			Name: obj.GetName(), UID: string(obj.GetUID()), Action: strings.ToLower(string(event)), Before: before, After: after,
		})
	}
}

func outline(obj *unstructured.Unstructured) string {
	phase, _, _ := unstructured.NestedString(obj.Object, "status", "phase")
	if phase != "" {
		return phase
	}
	return obj.GetResourceVersion()
}

func (s *Store) append(change Change) {
	if len(s.history) == historyLimit {
		copy(s.history, s.history[1:])
		s.history = s.history[:historyLimit-1]
	}
	s.history = append(s.history, change)
}

func wait(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-t.C:
		return true
	case <-ctx.Done():
		return false
	}
}
