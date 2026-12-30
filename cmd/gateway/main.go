package main

import (
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"llmgateway/internal/config"
	"llmgateway/internal/gateway"
	"llmgateway/internal/store"
)

func main() {
	cfgPath := flag.String("config", "config.json", "config file")
	flag.Parse()
	cfg, err := config.Load(*cfgPath)
	if err != nil { log.Fatal(err) }
	st, err := store.Open(cfg.DBPath)
	if err != nil { log.Fatal(err) }
	srv := gateway.New(cfg, st)
	srv.SetConfigPath(*cfgPath)
	go func() { for { srv.ProbeAll(); time.Sleep(15 * time.Second) } }()
	go func() { // idle unload (long grace: big models take ~15s+ to load) + daily retention prune
		lastPrune := time.Time{}
		for { time.Sleep(30 * time.Second); srv.IdleUnload()
			if time.Since(lastPrune) > 24*time.Hour { lastPrune = time.Now()
				if n1, n2, err := st.Prune(time.Now().AddDate(0, 0, -cfg.RetentionDays)); err == nil && (n1+n2) > 0 { log.Printf("pruned %d requests, %d gpu samples", n1, n2) } }
		}
	}()
	go func() { log.Println("inference", cfg.InferenceAddr); log.Fatal(http.ListenAndServe(cfg.InferenceAddr, srv.InferenceHandler())) }()
	log.Println("management", cfg.ManagementAddr)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM, syscall.SIGHUP)
	go func() { for s := range sig {
		if s == syscall.SIGHUP { if err := srv.Reload(); err != nil { log.Printf("reload: %v", err) } else { log.Println("config reloaded") }; continue }
		log.Println("shutting down"); os.Exit(0) } }()
	log.Fatal(http.ListenAndServe(cfg.ManagementAddr, srv.ManagementHandler()))
}
