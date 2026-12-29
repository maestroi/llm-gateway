package main

import (
	"encoding/json"
	"flag"
	"log"
	"net/http"
	"os"

	"llmgateway/internal/agent"
)

func main() {
	cfgPath := flag.String("config", "agent.json", "agent config")
	flag.Parse()
	data, err := os.ReadFile(*cfgPath)
	if err != nil { log.Fatal(err) }
	var cfg agent.Config
	if err := json.Unmarshal(data, &cfg); err != nil { log.Fatal(err) }
	log.Println("agent", cfg.Machine, cfg.Addr)
	log.Fatal(http.ListenAndServe(cfg.Addr, agent.New(cfg).Handler()))
}
