package main

import (
	"fmt"
	"slices"
)

type Node struct {
	Name        string
	IP          string
	Port        int
	FullAddr    string
	IsByzantine int
}

func createNodes(config Config, testID int) []Node {
	subnetPrefix := 20 + testID
	nodes := make([]Node, config.NumberOfNodes)

	basePort := 50000 + testID*100

	for i := range nodes {
		ip := fmt.Sprintf("172.%d.0.%d", subnetPrefix, 10+i)
		port := basePort + i

		isByzantine := 0
		if slices.Contains(config.ByzantineNodes, i) {
			isByzantine = 1
		}

		nodes[i] = Node{
			Name:        fmt.Sprintf("t%d-node-%d", testID, i),
			IP:          ip,
			Port:        port,
			FullAddr:    fmt.Sprintf("%s:%d", ip, port),
			IsByzantine: isByzantine,
		}
	}
	return nodes
}
