package kube

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/discovery"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

// Options refer to one Kubernetes API server. The selected kubeconfig must
// contain a directly usable credential, such as a token or client certificate.
type Options struct {
	Path      string
	Context   string
	InCluster bool
}

type Resource struct {
	Group      string `json:"group"`
	Version    string `json:"version"`
	Name       string `json:"name"`
	Kind       string `json:"kind"`
	Namespaced bool   `json:"namespaced"`
	CanWatch   bool   `json:"canWatch"`
}

func (r Resource) GVR() schema.GroupVersionResource {
	return schema.GroupVersionResource{Group: r.Group, Version: r.Version, Resource: r.Name}
}

func (r Resource) Key() string {
	if r.Group == "" {
		return r.Name
	}
	return r.Name + "." + r.Group
}

type Client struct {
	dynamic   dynamic.Interface
	discovery discovery.DiscoveryInterface
	http      *http.Client
	server    *url.URL
	Context   string
	Namespace string
	Identity  string
}

func Connect(opts Options) (*Client, error) {
	cfg, name, namespace, err := loadConfig(opts)
	if err != nil {
		return nil, err
	}
	server, err := url.Parse(cfg.Host)
	if err != nil || server.Scheme != "https" || server.Hostname() == "" || server.User != nil ||
		server.RawQuery != "" || server.Fragment != "" {
		return nil, errors.New("Kubernetes API server must be an HTTPS URL")
	}
	cfg.UserAgent = "agc-dashboard"
	cfg.QPS = 12
	cfg.Burst = 24
	// Kubernetes requests must never leave via environment-controlled proxies
	// or redirects, which can also forward cluster credentials.
	cfg.Proxy = func(*http.Request) (*url.URL, error) { return nil, nil }
	httpClient, err := rest.HTTPClientFor(cfg)
	if err != nil {
		return nil, err
	}
	httpClient.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	// Discovery calls have a short deadline. Watches use their own context and
	// API timeout, so the shared HTTP transport has no global request timeout.
	discoveryCfg := rest.CopyConfig(cfg)
	discoveryCfg.Timeout = 10 * time.Second
	discoveryHTTP := *httpClient
	discoveryHTTP.Timeout = discoveryCfg.Timeout
	disc, err := discovery.NewDiscoveryClientForConfigAndClient(discoveryCfg, &discoveryHTTP)
	if err != nil {
		return nil, err
	}
	dyn, err := dynamic.NewForConfigAndClient(cfg, httpClient)
	if err != nil {
		return nil, err
	}
	identity := sha256.Sum256(append([]byte(server.String()+"\n"+name+"\n"+cfg.CAFile+"\n"), cfg.CAData...))
	return &Client{
		dynamic: dyn, discovery: disc, http: httpClient, server: server,
		Context: name, Namespace: namespace, Identity: hex.EncodeToString(identity[:]),
	}, nil
}

func loadConfig(opts Options) (*rest.Config, string, string, error) {
	if opts.InCluster {
		cfg, err := rest.InClusterConfig()
		return cfg, "in-cluster", "", err
	}
	raw, err := clientcmd.LoadFromFile(opts.Path)
	if err != nil {
		return nil, "", "", err
	}
	name := opts.Context
	if name == "" {
		name = raw.CurrentContext
	}
	selected, ok := raw.Contexts[name]
	if !ok || selected == nil {
		return nil, "", "", fmt.Errorf("kubeconfig context %q was not found", name)
	}
	user := raw.AuthInfos[selected.AuthInfo]
	if user != nil && (user.Exec != nil || user.AuthProvider != nil) {
		return nil, "", "", errors.New("this context requires an external credential plugin; use a kubeconfig with a directly usable token or certificate")
	}
	cluster := raw.Clusters[selected.Cluster]
	if cluster != nil && cluster.ProxyURL != "" {
		return nil, "", "", errors.New("this context uses a proxy URL; a direct Kubernetes API endpoint is required")
	}
	if cluster != nil && cluster.InsecureSkipTLSVerify {
		return nil, "", "", errors.New("this context skips TLS verification; add the Kubernetes API CA to kubeconfig")
	}
	if err := clientcmd.ResolveLocalPaths(raw); err != nil {
		return nil, "", "", err
	}
	cfg, err := clientcmd.NewNonInteractiveClientConfig(*raw, name, &clientcmd.ConfigOverrides{}, nil).ClientConfig()
	return cfg, name, selected.Namespace, err
}

// Discover returns searchable, listable API resources, including installed
// CRDs, and any group-specific discovery failures.
func (c *Client) Discover() ([]Resource, error) {
	lists, err := c.discovery.ServerPreferredResources()
	var resources []Resource
	for _, list := range lists {
		gv, parseErr := schema.ParseGroupVersion(list.GroupVersion)
		if parseErr != nil {
			continue
		}
		for _, item := range list.APIResources {
			if strings.Contains(item.Name, "/") || !hasVerb(item.Verbs, "list") {
				continue
			}
			resources = append(resources, Resource{
				Group: gv.Group, Version: gv.Version, Name: item.Name, Kind: item.Kind,
				Namespaced: item.Namespaced, CanWatch: hasVerb(item.Verbs, "watch"),
			})
		}
	}
	return resources, err
}

func hasVerb(verbs []string, verb string) bool {
	for _, item := range verbs {
		if item == verb {
			return true
		}
	}
	return false
}

func (c *Client) For(resource Resource, namespace string) dynamic.ResourceInterface {
	client := c.dynamic.Resource(resource.GVR())
	if resource.Namespaced && namespace != "" {
		return client.Namespace(namespace)
	}
	return client
}

// List assembles a consistent initial snapshot across paginated responses.
func (c *Client) List(ctx context.Context, resource Resource, namespace, labelSelector string) ([]unstructured.Unstructured, string, error) {
	scoped := c.For(resource, namespace)
	opts := metav1.ListOptions{Limit: 500, LabelSelector: labelSelector}
	var objects []unstructured.Unstructured
	var resourceVersion string
	for {
		list, err := scoped.List(ctx, opts)
		if err != nil {
			return nil, "", err
		}
		if resourceVersion == "" {
			resourceVersion = list.GetResourceVersion()
		}
		objects = append(objects, list.Items...)
		opts.Continue = list.GetContinue()
		if opts.Continue == "" {
			return objects, resourceVersion, nil
		}
	}
}

func (c *Client) Watch(ctx context.Context, resource Resource, namespace, labelSelector, rv string) (watch.Interface, error) {
	timeout := int64(280)
	return c.For(resource, namespace).Watch(ctx, metav1.ListOptions{
		ResourceVersion: rv, LabelSelector: labelSelector, AllowWatchBookmarks: true, TimeoutSeconds: &timeout,
	})
}

func Status(err error) string {
	switch {
	case err == nil:
		return "readable"
	case apierrors.IsForbidden(err):
		return "forbidden"
	case apierrors.IsUnauthorized(err):
		return "unauthorized"
	case apierrors.IsNotFound(err):
		return "unavailable"
	default:
		return "error"
	}
}

func (c *Client) PodUID(ctx context.Context, namespace, name string) (string, error) {
	obj, err := c.For(Resource{Version: "v1", Name: "pods", Namespaced: true}, namespace).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return "", err
	}
	return string(obj.GetUID()), nil
}

// Logs only reads the Pod log subresource. Request paths cannot refer to any
// other API server or act as a generic proxy.
func (c *Client) Logs(ctx context.Context, namespace, pod, container string, previous bool) ([]byte, error) {
	for _, part := range []string{namespace, pod, container} {
		if part == "." || part == ".." || strings.ContainsAny(part, "/\\?#%") {
			return nil, errors.New("invalid Pod log target")
		}
	}
	if namespace == "" || pod == "" {
		return nil, errors.New("namespace and Pod name are required")
	}
	u := *c.server
	u.Path = strings.TrimRight(u.Path, "/") + "/api/v1/namespaces/" + namespace + "/pods/" + pod + "/log"
	query := url.Values{"tailLines": {"150"}, "timestamps": {"true"}, "limitBytes": {"65536"}}
	if container != "" {
		query.Set("container", container)
	}
	if previous {
		query.Set("previous", "true")
	}
	u.RawQuery = query.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	res, err := c.http.Do(req)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Pod logs returned HTTP %d", res.StatusCode)
	}
	return io.ReadAll(io.LimitReader(res.Body, 65536))
}
