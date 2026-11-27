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

	cfg, err := config.LoadServerConfig(*cfgPath, os.LookupEnv)
	if err != nil {
		log.Fatalf("load server config: %v", err)
	}
	fmt.Printf("cache-server configured (listen=%s, data_dir=%s, exports=%v, max_file_size=%s)\n",
		cfg.ListenAddr, cfg.DataDir, cfg.Exports, cfg.MaxFileSize)
}
