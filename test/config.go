package main

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strconv"
	"strings"
)

type NetworkConfig struct {
	DelayMs  int `json:"delay_ms"`
	JitterMs int `json:"jitter_ms"`
}

type Config struct {
	NumberOfNodes    int              `json:"number_of_nodes"`
	Mode             int              `json:"mode"`
	ByzantineNodes   map[int]string   `json:"-"`
	F                int              `json:"f"`
	NumberOfMessages int              `json:"number_of_messages"`
	Committee        []int            `json:"committee"`
	Network          []*NetworkConfig `json:"network"`
	RunConsensus     bool             `json:"run_consensus"`
	TargetThroughput int              `json:"target_throughput"`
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

	// Parse byzantine_nodes as map[string]string: {"1": "silent", "3": "slow"}.
	var raw struct {
		ByzantineNodes map[string]string `json:"byzantine_nodes"`
	}
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("parsing byzantine_nodes: %w", err)
	}

	cfg.ByzantineNodes = make(map[int]string)
	validTypes := map[string]bool{"none": true, "equivocate": true, "silent": true}
	for k, v := range raw.ByzantineNodes {
		idx, err := strconv.Atoi(k)
		if err != nil {
			return nil, fmt.Errorf("byzantine_nodes key %q is not a valid node index", k)
		}
		if !validTypes[v] && !isSlowType(v) {
			return nil, fmt.Errorf("byzantine_nodes[%d] has invalid type %q (valid: none, equivocate, silent, slow:NNN)", idx, v)
		}
		cfg.ByzantineNodes[idx] = v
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

	if cfg.TargetThroughput == 0 {
		cfg.TargetThroughput = cfg.NumberOfNodes
	}
	if cfg.TargetThroughput < 1 {
		return nil, fmt.Errorf("target_throughput must be >= 1, got %d", cfg.TargetThroughput)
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

	// For slow:NNN byzantine nodes, merge the delay into the Network config.
	for idx, v := range cfg.ByzantineNodes {
		delayMs, ok := parseSlowDelay(v)
		if !ok {
			continue
		}
		if cfg.Network == nil {
			cfg.Network = make([]*NetworkConfig, cfg.NumberOfNodes)
		}
		cfg.Network[idx] = &NetworkConfig{DelayMs: delayMs, JitterMs: 0}
	}

	return &cfg, nil
}

func isSlowType(s string) bool {
	_, ok := parseSlowDelay(s)
	return ok
}

func parseSlowDelay(s string) (int, bool) {
	if !strings.HasPrefix(s, "slow:") {
		return 0, false
	}
	ms, err := strconv.Atoi(s[5:])
	if err != nil || ms <= 0 {
		return 0, false
	}
	return ms, true
}
