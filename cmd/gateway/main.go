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
	go func() { for { srv.ProbeAll(); time.Sleep(15 * time.Second) } }()
	go func() { log.Println("inference", cfg.InferenceAddr); log.Fatal(http.ListenAndServe(cfg.InferenceAddr, srv.InferenceHandler())) }()
	log.Println("management", cfg.ManagementAddr)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, syscall.SIGINT, syscall.SIGTERM)
	go func() { <-sig; log.Println("shutting down"); os.Exit(0) }()
	log.Fatal(http.ListenAndServe(cfg.ManagementAddr, srv.ManagementHandler()))
}
