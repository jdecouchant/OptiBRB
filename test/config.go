package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
)

type NetworkConfig struct {
	DelayMs  int `json:"delay_ms"`
	JitterMs int `json:"jitter_ms"`
}

type Config struct {
	NumberOfNodes    int              `json:"number_of_nodes"`
	Mode             int              `json:"mode"`
	ByzantineNodes   []int            `json:"byzantine_nodes"`
	F                int              `json:"f"`
	NumberOfMessages int              `json:"number_of_messages"`
	Committee        []int            `json:"committee"`
	Network          []*NetworkConfig `json:"network"`
	RunConsensus     bool             `json:"run_consensus"`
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

	if cfg.Committee != nil {
		if len(cfg.Committee) != cfg.NumberOfNodes {
			return nil, fmt.Errorf("committee length (%d) must equal number_of_nodes (%d)", len(cfg.Committee), cfg.NumberOfNodes)
		}
		sum := 0
		for i, v := range cfg.Committee {
			if v != 0 && v != 1 {
				return nil, fmt.Errorf("committee[%d] must be 0 or 1, got %d", i, v)
			}
			sum += v
		}
		minCommittee := int(math.Ceil(float64(cfg.NumberOfNodes+cfg.F+1) / 2.0))
		if sum < minCommittee {
			return nil, fmt.Errorf("committee has %d members, need at least ceil((n+f+1)/2) = %d", sum, minCommittee)
		}
	}

	if cfg.Network != nil {
		if len(cfg.Network) != cfg.NumberOfNodes {
			return nil, fmt.Errorf("network length (%d) must equal number_of_nodes (%d)", len(cfg.Network), cfg.NumberOfNodes)
		}
		for i, nc := range cfg.Network {
			if nc == nil {
				continue
			}
			if nc.DelayMs < 0 {
				return nil, fmt.Errorf("network[%d].delay_ms must be non-negative, got %d", i, nc.DelayMs)
			}
			if nc.JitterMs < 0 {
				return nil, fmt.Errorf("network[%d].jitter_ms must be non-negative, got %d", i, nc.JitterMs)
			}
			if nc.JitterMs > 0 && nc.DelayMs == 0 {
				return nil, fmt.Errorf("network[%d].jitter_ms requires delay_ms > 0", i)
			}
		}
	}

	return &cfg, nil
}
