package main

import (
	"encoding/json"
	"fmt"
	"os"
)

type Config struct {
	NumberOfNodes   int   `json:"number_of_nodes"`
	Mode            int   `json:"mode"`
	ByzantineNodes  []int `json:"byzantine_nodes"`
	F               int   `json:"f"`
	NumberOfMessages int  `json:"number_of_messages"`
}

func loadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config: %w", err)
	}

	var cfg Config
	if err := json.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("parsing config: %w", err)
	}

	if len(cfg.ByzantineNodes) > cfg.F {
		return nil, fmt.Errorf("Number of byzantine_nodes (%d) exceeds f (%d)", len(cfg.ByzantineNodes), cfg.F)
	}

	if cfg.NumberOfNodes < 3*cfg.F+1 {
		return nil, fmt.Errorf("Number of nodes is smaller than 3f+1 (%d < %d)", cfg.NumberOfNodes, 3*cfg.F+1)
	}

	if cfg.NumberOfMessages == 0 {
		cfg.NumberOfMessages = 1
	}

	return &cfg, nil
}
