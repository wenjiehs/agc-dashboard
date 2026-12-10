package dashboard

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"io/fs"
	"mime"
	"net"
	"net/http"
	"net/url"
	"time"

	"github.com/wenjiehs/agc-dashboard/internal/kube"
	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

//go:embed web/*
var site embed.FS

func Handler(store *observe.Store, client *kube.Client, mode string, readOnly bool, webAuth *[sha256.Size]byte) http.Handler {
	mux := http.NewServeMux()
	commitGate := make(chan struct{}, 1)
	static, _ := fs.Sub(site, "web")
	mux.Handle("/", http.FileServerFS(static))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !store.Snapshot().APIAvailable {
			http.Error(w, "Kubernetes API discovery is not ready", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /api/state", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, FromSnapshot(store.Snapshot(), client.Context, mode, readOnly))
	})
	mux.HandleFunc("POST /api/changes/preview", func(w http.ResponseWriter, r *http.Request) {
		handleChange(w, r, store, client, readOnly, false, commitGate)
	})
	mux.HandleFunc("POST /api/changes/apply", func(w http.ResponseWriter, r *http.Request) {
		handleChange(w, r, store, client, readOnly, true, commitGate)
	})
	mux.HandleFunc("GET /api/logs", func(w http.ResponseWriter, r *http.Request) {
		query := r.URL.Query()
		ns, name, uid := query.Get("namespace"), query.Get("pod"), query.Get("uid")
		var observed bool
		for _, obj := range store.Snapshot().Objects["pods"] {
			if obj.GetNamespace() == ns && obj.GetName() == name && string(obj.GetUID()) == uid && uid != "" {
				observed = true
				break
			}
		}
		if !observed {
			http.Error(w, "the requested Pod is outside the observed resource set or has been replaced", http.StatusNotFound)
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
		defer cancel()
		if !hasPodUID(ctx, client, ns, name, uid) {
			http.Error(w, "the Pod could not be verified or was replaced", http.StatusConflict)
			return
		}
		logs, err := client.Logs(ctx, ns, name, query.Get("container"), query.Get("previous") == "true")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		if !hasPodUID(ctx, client, ns, name, uid) {
			http.Error(w, "the Pod could not be verified after reading logs", http.StatusConflict)
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		_, _ = w.Write(logs)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if mode == "local" && !isLocalHost(r.Host) {
			http.Error(w, "local Dashboard requires a loopback Host", http.StatusForbidden)
			return
		}
		w.Header().Set("Content-Security-Policy", "default-src 'self'; object-src 'none'; frame-ancestors 'none'; base-uri 'none'; form-action 'self'")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.Header().Set("Referrer-Policy", "no-referrer")
		w.Header().Set("Cache-Control", "no-store")
		if webAuth != nil && r.URL.Path != "/healthz" && r.URL.Path != "/readyz" {
			user, password, ok := r.BasicAuth()
			hash := sha256.Sum256([]byte(password))
			if !ok || user != "dashboard" || subtle.ConstantTimeCompare(hash[:], webAuth[:]) != 1 {
				w.Header().Set("WWW-Authenticate", `Basic realm="AGC Dashboard", charset="UTF-8"`)
				http.Error(w, "Dashboard login required", http.StatusUnauthorized)
				return
			}
		}
		mux.ServeHTTP(w, r)
	})
}

func hasPodUID(ctx context.Context, client *kube.Client, namespace, name, uid string) bool {
	liveUID, err := client.PodUID(ctx, namespace, name)
	return err == nil && uid != "" && liveUID == uid
}

func handleChange(w http.ResponseWriter, r *http.Request, store *observe.Store, client *kube.Client, readOnly, commit bool, commits chan struct{}) {
	if readOnly && commit {
		http.Error(w, "this Dashboard is read only", http.StatusForbidden)
		return
	}
	contentType, _, err := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if err != nil || contentType != "application/json" {
		http.Error(w, "application/json is required", http.StatusUnsupportedMediaType)
		return
	}
	origin, err := url.Parse(r.Header.Get("Origin"))
	if err != nil || origin.Host != r.Host || origin.User != nil || (origin.Scheme != "http" && origin.Scheme != "https") {
		http.Error(w, "a same-origin request is required", http.StatusForbidden)
		return
	}
	var request ChangeRequest
	decoder := json.NewDecoder(http.MaxBytesReader(w, r.Body, 131072))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(&request); err != nil || !errors.Is(decoder.Decode(new(any)), io.EOF) {
		http.Error(w, "invalid change request", http.StatusBadRequest)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 12*time.Second)
	defer cancel()
	if commit {
		select {
		case commits <- struct{}{}:
			defer func() { <-commits }()
		case <-ctx.Done():
			http.Error(w, "the previous change is still in progress", http.StatusServiceUnavailable)
			return
		}
	}
	namespaces := store.Snapshot().NamespaceOnly
	var operation mutation
	if probeAction(request.Action) {
		operation, err = prepareProbe(ctx, client, request, namespaces)
	} else {
		var current currentCatalog
		current, err = freshCatalog(ctx, client, namespaces, request.Action == "retire")
		if err != nil {
			http.Error(w, "could not read the source configuration: "+err.Error(), http.StatusBadGateway)
			return
		}
		operation, err = prepare(request, current, namespaces)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusUnprocessableEntity)
		return
	}
	operation.proposal.Preflight = "logical"
	if commit && request.Token != operation.proposal.Token {
		http.Error(w, "the configuration or impact changed; preview the change again", http.StatusConflict)
		return
	}
	if !readOnly {
		admitted, err := operation.send(ctx, client, true)
		if err != nil {
			http.Error(w, "Kubernetes preflight rejected the change: "+err.Error(), http.StatusUnprocessableEntity)
			return
		}
		if err := operation.checkAdmission(admitted); err != nil {
			http.Error(w, err.Error(), http.StatusUnprocessableEntity)
			return
		}
		operation.proposal.Preflight = "server-dry-run"
	}
	if !commit {
		writeJSON(w, operation.proposal)
		return
	}
	result, err := operation.send(ctx, client, false)
	if err != nil {
		http.Error(w, "Kubernetes did not accept the change: "+err.Error(), http.StatusConflict)
		return
	}
	state := "submitted"
	if operation.checkAdmission(result) != nil {
		state = "submitted-with-admission-changes"
	}
	writeJSON(w, struct {
		State           string `json:"state"`
		Target          Ref    `json:"target"`
		ResourceVersion string `json:"resourceVersion"`
	}{State: state, Target: ref(operation.resource.Key(), result), ResourceVersion: result.GetResourceVersion()})
}

func isLocalHost(host string) bool {
	if name, _, err := net.SplitHostPort(host); err == nil {
		host = name
	}
	if host == "localhost" || host == "[::1]" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func writeJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	_ = json.NewEncoder(w).Encode(value)
}
