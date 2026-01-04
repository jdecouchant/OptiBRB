package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"strings"
	"time"
)

type Config struct {
	NumberOfNodes  int   `json:"number_of_nodes"`
	F              int   `json:"f"`
	Mode           int   `json:"mode"`
	ByzantineNodes []int `json:"byzantine_nodes"`
}

type Node struct {
	Name     string
	IP       string
	Port     int
	FullAddr string
}

func main() {
	configFile, err := os.ReadFile("../config.json")
	if err != nil {
		panic(fmt.Sprintf("Failed to read config.json: %v", err))
	}

	var config Config
	if err := json.Unmarshal(configFile, &config); err != nil {
		panic(fmt.Sprintf("Failed to parse JSON: %v", err))
	}

	if config.NumberOfNodes < (3*config.F + 1) {
		panic(fmt.Sprintf("Configuration error: The number of nodes, which is %d, must be at least 3f+1=%d",
			config.NumberOfNodes, 3*config.F+1))
	}

	uniqueByzantine := make(map[int]bool)
	for _, nodeIdx := range config.ByzantineNodes {
		uniqueByzantine[nodeIdx] = true
	}

	if len(uniqueByzantine) != config.F {
		panic(fmt.Sprintf("Configuration Error: number of unique byzantine nodes (%d) does not match f (%d)",
			len(uniqueByzantine), config.F))
	}

	nodes := make([]Node, config.NumberOfNodes)
	rand.Seed(time.Now().UnixNano())

	for i := 0; i < config.NumberOfNodes; i++ {
		ip := fmt.Sprintf("172.20.0.%d", 10+i)
		port := 49152 + rand.Intn(16383)
		nodes[i] = Node{
			Name:     fmt.Sprintf("node-%d", i),
			IP:       ip,
			Port:     port,
			FullAddr: fmt.Sprintf("%s:%d", ip, port),
		}
	}

	composeFileName := "docker-compose.generated.yml"
	generateDockerCompose(nodes, config.Mode, composeFileName)

	fmt.Printf("Starting cluster using %s...\n", composeFileName)
	cmd := exec.Command("docker-compose", "-f", composeFileName, "up", "--build")
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Run(); err != nil {
		fmt.Printf("Error running docker-compose: %v\n", err)
	}
}

func generateDockerCompose(nodes []Node, mode int, fileName string) {
	var sb strings.Builder

	sb.WriteString("version: '3.8'\n")
	sb.WriteString("services:\n")

	for i, node := range nodes {
		sb.WriteString(fmt.Sprintf("  %s:\n", node.Name))
		sb.WriteString("    build: ..\n")

		commandStr := fmt.Sprintf("    command: ./main %d %s %s", mode, node.Name, node.FullAddr)
		for j, other := range nodes {
			if i == j {
				continue
			}
			commandStr += " " + other.FullAddr
		}
		sb.WriteString(commandStr + "\n")

		sb.WriteString("    networks:\n")
		sb.WriteString("      salt_net:\n")
		sb.WriteString(fmt.Sprintf("        ipv4_address: %s\n", node.IP))
	}

	sb.WriteString("\nnetworks:\n")
	sb.WriteString("  salt_net:\n")
	sb.WriteString("    driver: bridge\n")
	sb.WriteString("    ipam:\n")
	sb.WriteString("      config:\n")
	sb.WriteString("        - subnet: 172.20.0.0/16\n")

	err := os.WriteFile(fileName, []byte(sb.String()), 0644)
	if err != nil {
		panic(fmt.Sprintf("Failed to write %s: %v", fileName, err))
	}
}
