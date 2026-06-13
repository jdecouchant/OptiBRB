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

		nodes[i] = Node{
			Name:          fmt.Sprintf("t%d-node-%d", testID, i),
			IP:            ip,
			Port:          port,
			FullAddr:      fmt.Sprintf("%s:%d", ip, port),
			ByzantineType: byzantineType,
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
