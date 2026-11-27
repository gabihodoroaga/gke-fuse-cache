package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/gabihodoroaga/gke-fuse-cache/internal/config"
)

func main() {
	cfgPath := flag.String("config", "", "Path to YAML configuration file")
	flag.Parse()

	cfg, err := config.LoadClientConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		log.Fatalf("load client config: %v", err)
	}
	fmt.Printf("fuse-client configured (server=%s, mounts=%d, cache_size=%s, max_file_size=%s)\n",
		cfg.ServerAddr, len(cfg.Mounts), cfg.CacheSize, cfg.MaxFileSize)
}
