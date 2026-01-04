package main

import (
	"encoding/json"
	"fmt"
	"math/rand"
	"os"
	"os/exec"
	"slices"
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
	Name        string
	IP          string
	Port        int
	FullAddr    string
	IsByzantine int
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

	nodes := make([]Node, config.NumberOfNodes)

	for i := 0; i < config.NumberOfNodes; i++ {
		ip := fmt.Sprintf("172.20.0.%d", 10+i)
		port := 49152 + rand.Intn(16383)
		isByzantine := 0
		if slices.Contains(config.ByzantineNodes, i) {
			isByzantine = 1
		}
		nodes[i] = Node{
			Name:        fmt.Sprintf("node-%d", i),
			IP:          ip,
			Port:        port,
			FullAddr:    fmt.Sprintf("%s:%d", ip, port),
			IsByzantine: isByzantine,
		}
	}

	composeFileName := "docker-compose.generated.yml"
	generateDockerCompose(nodes, config.Mode, composeFileName)

	fmt.Printf("Starting the protocol using %s...\n", composeFileName)
	cmd := exec.Command("docker-compose", "-f", composeFileName, "up", "--build")

	showLogs := true
	if showLogs {
		cmd.Stdout = os.Stdout
		cmd.Stderr = os.Stderr
	} else {
		cmd.Stdout = nil
		cmd.Stderr = nil
	}

	if err := cmd.Start(); err != nil {
		panic(fmt.Sprintf("Failed to start docker-compose: %v", err))
	}

	const timer = 30
	fmt.Printf("⏳ Timer started: Waiting %d seconds for nodes to process messages...\n", timer)
	time.Sleep(timer * time.Second)

	fmt.Println("\n🛑 Time's up. Stopping containers to verify logs...")
	stopCmd := exec.Command("docker-compose", "-f", composeFileName, "stop")
	stopCmd.Run()

	fmt.Println("🔍 Verifying logs...")
	success := verifyLogs(nodes)

	if success {
		fmt.Println("\n✅ TEST PASSED: All nodes delivered the message.")
	} else {
		fmt.Println("\n❌ TEST FAILED: One or more nodes failed to deliver the message.")
	}

	fmt.Println("🧹 Cleaning up containers...")
	exec.Command("docker-compose", "-f", composeFileName, "down").Run()

	if !success {
		os.Exit(1)
	}
}

func verifyLogs(nodes []Node) bool {
	allPassed := true
	expectedLog := "Message <node-0, My message.> was delivered."

	fmt.Println("\n--- Verification Details ---")
	for _, node := range nodes {
		containerFilter := fmt.Sprintf("label=com.docker.compose.service=%s", node.Name)
		cmdId := exec.Command("docker", "ps", "-aqf", containerFilter)
		idOut, _ := cmdId.Output()
		containerID := strings.TrimSpace(string(idOut))

		if containerID == "" {
			fmt.Printf("[✘] %s: Container not found.\n", node.Name)
			allPassed = false
			continue
		}

		out, err := exec.Command("docker", "logs", containerID).CombinedOutput()
		logContent := string(out)

		if err != nil {
			fmt.Printf("[✘] %s: Error fetching logs: %v\n", node.Name, err)
			allPassed = false
			continue
		}

		if strings.Contains(logContent, expectedLog) {
			fmt.Printf("[✔] %s: Delivered the message.\n", node.Name)
		} else {
			fmt.Printf("[✘] %s: Expected message not found in logs.\n", node.Name)
			if len(logContent) > 50 {
				fmt.Printf("    Last part of log: ...%s\n", logContent[len(logContent)-50:])
			} else {
				fmt.Printf("    Raw log: %s\n", logContent)
			}
			allPassed = false
		}
	}
	return allPassed
}

func generateDockerCompose(nodes []Node, mode int, fileName string) {
	var sb strings.Builder
	sb.WriteString("version: '3.8'\nservices:\n")

	for i, node := range nodes {
		sb.WriteString(fmt.Sprintf("  %s:\n", node.Name))
		sb.WriteString("    build: ..\n")
		sb.WriteString(fmt.Sprintf("    container_name: %s-1\n", node.Name))

		commandStr := fmt.Sprintf("    command: ./main %s %d %d %s", node.Name, mode, node.IsByzantine, node.FullAddr)
		for j, other := range nodes {
			if i == j {
				continue
			}
			commandStr += " " + other.FullAddr
		}
		sb.WriteString(commandStr + "\n")
		sb.WriteString("    networks:\n      salt_net:\n")
		sb.WriteString(fmt.Sprintf("        ipv4_address: %s\n", node.IP))
	}

	sb.WriteString("\nnetworks:\n  salt_net:\n    driver: bridge\n    ipam:\n      config:\n        - subnet: 172.20.0.0/16\n")
	_ = os.WriteFile(fileName, []byte(sb.String()), 0644)
}
