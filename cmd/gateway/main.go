package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/gateway"
	"llmgateway/internal/store"
)

func main() {
	cfgPath := flag.String("config", "config.json", "config file")
	healthcheck := flag.Bool("healthcheck", false, "probe /health on the inference addr from -config and exit 0/1")
	flag.Parse()
	cfg, err := config.Load(*cfgPath)
	if err != nil { log.Fatal(err) }
	if *healthcheck {
		addr := cfg.InferenceAddr
		if strings.HasPrefix(addr, "0.0.0.0:") { addr = "127.0.0.1:" + strings.TrimPrefix(addr, "0.0.0.0:") }
		client := &http.Client{Timeout: 5 * time.Second}
		resp, err := client.Get("http://" + addr + "/health")
		if err != nil || resp.StatusCode != 200 { os.Exit(1) }
		resp.Body.Close()
		return
	}
	st, err := store.Open(cfg.DBPath)
	if err != nil { log.Fatal(err) }
	srv := gateway.New(cfg, st)
	srv.SetConfigPath(*cfgPath)
	go func() { for { srv.ProbeAll(); time.Sleep(15 * time.Second) } }()
	go func() { // idle unload (long grace: big models take ~15s+ to load) + daily retention prune
		lastPrune := time.Time{}
		for { time.Sleep(30 * time.Second); srv.IdleUnload(); srv.IdleFallback()
			if time.Since(lastPrune) > 24*time.Hour { lastPrune = time.Now()
				if n1, n2, err := st.Prune(time.Now().AddDate(0, 0, -cfg.RetentionDays)); err == nil && (n1+n2) > 0 { log.Printf("pruned %d requests, %d gpu samples", n1, n2) } }
		}
	}()
	inference := &http.Server{Addr: cfg.InferenceAddr, Handler: srv.InferenceHandler()}
	management := &http.Server{Addr: cfg.ManagementAddr, Handler: srv.ManagementHandler()}
	go func() { log.Println("inference", cfg.InferenceAddr); if err := inference.ListenAndServe(); err != nil && err != http.ErrServerClosed { log.Fatal(err) } }()
	go func() { log.Println("management", cfg.ManagementAddr); if err := management.ListenAndServe(); err != nil && err != http.ErrServerClosed { log.Fatal(err) } }()
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	for s := range sig {
		if s == syscall.SIGHUP { if err := srv.Reload(); err != nil { log.Printf("reload: %v", err) } else { log.Println("config reloaded") }; continue }
		// Graceful drain: stop accepting new connections, let in-flight
		// (streaming) requests finish. Swarm's stop_grace_period bounds this.
		log.Println("shutting down: draining in-flight requests")
		srv.Shutdown()
		ctx, cancel := context.WithTimeout(context.Background(), 55*time.Second)
		defer cancel()
		_ = inference.Shutdown(ctx)
		_ = management.Shutdown(ctx)
		log.Println("drained; exiting")
		return
	}
}
