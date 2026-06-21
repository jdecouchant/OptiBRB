package main

import (
	"fmt"
)

type Node struct {
	Name          string
	IP            string
	Port          int
	FullAddr      string
	ByzantineType string
	// DelayMs/JitterMs are the netem egress shaping for this node, applied by
	// the container entrypoint at startup (0 => unshaped). Clients are always 0.
	DelayMs  int
	JitterMs int
}

func createNodes(config Config, testID int) []Node {
	subnetPrefix := 20 + testID
	nodes := make([]Node, config.NumberOfNodes)

	basePort := 50000 + testID*100

	for i := range nodes {
		ip := fmt.Sprintf("172.%d.0.%d", subnetPrefix, 10+i)
		port := basePort + i

		byzantineType := "none"
		if bt, ok := config.ByzantineNodes[i]; ok {
			byzantineType = bt
		}

		// Per-node netem shaping (incl. slow:NNN, which is merged into
		// config.Network upstream). Entries may be nil for unshaped nodes.
		delayMs, jitterMs := 0, 0
		if i < len(config.Network) && config.Network[i] != nil {
			delayMs = config.Network[i].DelayMs
			jitterMs = config.Network[i].JitterMs
		}

		nodes[i] = Node{
			Name:          fmt.Sprintf("t%d-node-%d", testID, i),
			IP:            ip,
			Port:          port,
			FullAddr:      fmt.Sprintf("%s:%d", ip, port),
			ByzantineType: byzantineType,
			DelayMs:       delayMs,
			JitterMs:      jitterMs,
		}
	}
	return nodes
}

func createClients(config Config, testID int) []Node {
	subnetPrefix := 20 + testID
	basePort := 50000 + testID*100
	nodes := make([]Node, config.NumberOfNodes)

	for i := range nodes {
		ip := fmt.Sprintf("172.%d.0.%d", subnetPrefix, 110+i)
		port := basePort + i

		nodes[i] = Node{
			Name:          fmt.Sprintf("t%d-client-%d", testID, i),
			IP:            ip,
			Port:          port,
			FullAddr:      fmt.Sprintf("%s:%d", ip, port),
			ByzantineType: "none",
		}
	}
	return nodes
}
