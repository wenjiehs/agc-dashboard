package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/wenjiehs/agc-dashboard/internal/dashboard"
	"github.com/wenjiehs/agc-dashboard/internal/kube"
	"github.com/wenjiehs/agc-dashboard/internal/observe"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run() error {
	userHome, _ := os.UserHomeDir()
	opts := kube.Options{}
	flag.StringVar(&opts.Path, "kubeconfig", filepath.Join(userHome, ".kube", "config"), "path to a kubeconfig with a direct API credential")
	flag.StringVar(&opts.Context, "context", "", "kubeconfig context; defaults to its current context")
	flag.BoolVar(&opts.InCluster, "in-cluster", false, "use the Pod ServiceAccount to connect to Kubernetes")
	address := flag.String("listen", "", "HTTP listen address")
	namespace := flag.String("namespace", "", "comma-separated namespaces to observe")
	readOnly := flag.Bool("read-only", true, "disable configuration and workload writes")
	webAuthFile := flag.String("web-auth-file", "", "file containing the shared Dashboard password (required in cluster mode)")
	historyDir := flag.String("history-dir", "", "directory for local observation history, optionally mounted on a PVC")
	flag.Parse()
	if *address == "" {
		*address = "127.0.0.1:7842"
		if opts.InCluster {
			*address = "0.0.0.0:7842"
		}
	}
	if !opts.InCluster {
		host, _, err := net.SplitHostPort(*address)
		if err != nil || (host != "localhost" && (net.ParseIP(host) == nil || !net.ParseIP(host).IsLoopback())) {
			return errors.New("notebook mode requires a loopback listen address")
		}
	}
	client, err := kube.Connect(opts)
	if err != nil {
		return fmt.Errorf("connect Kubernetes: %w", err)
	}
	scopes := namespaceList(*namespace, client.Namespace)
	logger := slog.New(slog.NewTextHandler(os.Stderr, nil))
	journal := ""
	if *historyDir != "" {
		if err := os.MkdirAll(*historyDir, 0700); err != nil {
			return fmt.Errorf("prepare observation history: %w", err)
		}
		journal = filepath.Join(*historyDir, client.Identity+".json")
	}
	store := observe.New(client, scopes, journal, logger)
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go store.Run(ctx)
	mode := "local"
	var webAuth *[sha256.Size]byte
	if opts.InCluster {
		mode = "in-cluster"
		hash, err := webPassword(*webAuthFile)
		if err != nil {
			return err
		}
		webAuth = &hash
	}
	listener, err := net.Listen("tcp", *address)
	if err != nil {
		return err
	}
	server := &http.Server{
		Handler:           dashboard.Handler(store, client, mode, *readOnly, webAuth),
		ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 15 * time.Second,
		WriteTimeout: 15 * time.Second, IdleTimeout: 60 * time.Second,
	}
	logger.Info("AGC Dashboard", "address", "http://"+listener.Addr().String(), "context", client.Context, "mode", mode)
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func webPassword(path string) ([sha256.Size]byte, error) {
	if path == "" {
		return [sha256.Size]byte{}, errors.New("--web-auth-file is required in cluster mode")
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return [sha256.Size]byte{}, fmt.Errorf("read Dashboard web credential: %w", err)
	}
	password := strings.TrimRight(string(raw), "\r\n")
	if password == "" {
		return [sha256.Size]byte{}, errors.New("Dashboard web credential must be non-empty")
	}
	return sha256.Sum256([]byte(password)), nil
}

func namespaceList(raw, fallback string) []string {
	if raw == "" {
		raw = fallback
	}
	var result []string
	seen := make(map[string]bool)
	for _, item := range strings.Split(raw, ",") {
		item = strings.TrimSpace(item)
		if item != "" && !seen[item] {
			result = append(result, item)
			seen[item] = true
		}
	}
	return result
}
