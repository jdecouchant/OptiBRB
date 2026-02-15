package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	messageWaitTimeout = 50 * time.Second
	pollInterval       = 2 * time.Second
)

type Config struct {
	NumberOfNodes  int   `json:"number_of_nodes"`
	Mode           int   `json:"mode"`
	ByzantineNodes []int `json:"byzantine_nodes"`
	F              int   `json:"f"`
}

type Node struct {
	Name        string
	IP          string
	Port        int
	FullAddr    string
	IsByzantine int
}

func main() {
	numRuns := flag.Int("runs", 3, "Number of parallel test runs")
	configPath := flag.String("config", "configs/config.json", "Path to config file")
	outputDir := flag.String("out", "runs", "Directory to store logs")
	flag.Parse()

	if *numRuns < 1 {
		fmt.Println("❌ runs must be >= 1")
		os.Exit(1)
	}

	config, err := loadConfig(*configPath)
	if err != nil {
		fmt.Printf("❌ %v\n", err)
		os.Exit(1)
	}

	timestamp := time.Now().Format("2006-01-02_15-04-05")
	var wg sync.WaitGroup

	fmt.Printf("🚀 Starting %d test runs\n", *numRuns)

	for i := 0; i < *numRuns; i++ {
		wg.Add(1)
		go func(testID int) {
			defer wg.Done()
			runTest(testID, config, *outputDir, timestamp)
		}(i)
	}

	wg.Wait()
	fmt.Println("🏁 All tests completed")
}

func runTest(testID int, config *Config, outputDir, timestamp string) {
	prefix := fmt.Sprintf("[Test %d]", testID)
	fmt.Printf("%s Initializing\n", prefix)

	nodes := createNodes(*config, testID)

	composeFile := fmt.Sprintf("docker-compose.t%d.yml", testID)
	projectName := fmt.Sprintf("test-run-%d", testID)
	subnet := fmt.Sprintf("172.%d.0.0/16", 20+testID)

	if err := generateDockerCompose(nodes, config.Mode, composeFile, subnet, testID, config); err != nil {
		fmt.Printf("%s ❌ %v\n", prefix, err)
		return
	}
	defer os.Remove(composeFile)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if err := dockerComposeUp(ctx, projectName, composeFile); err != nil {
		fmt.Printf("%s ❌ %v\n", prefix, err)
		return
	}
	defer dockerComposeDown(projectName, composeFile)

	if reason, err := waitForMessages(ctx, nodes, config); err != nil {
		fmt.Printf("%s ❌ FAILED: %v\n", prefix, err)
	} else {
		fmt.Printf("%s ✅ PASSED: %s\n", prefix, reason)
	}

	if err := saveLogs(nodes, outputDir, timestamp, testID); err != nil {
		fmt.Printf("%s ⚠️ Failed to save logs: %v\n", prefix, err)
	}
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

	return &cfg, nil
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

func dockerComposeUp(ctx context.Context, project, file string) error {
	cmd := exec.CommandContext(ctx, "docker-compose", "-p", project, "-f", file, "up", "--build", "-d")
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("docker-compose up failed: %w\n%s", err, out)
	}
	return nil
}

func dockerComposeDown(project, file string) {
	_ = exec.Command("docker-compose", "-p", project, "-f", file, "down").Run()
}

func waitForMessages(ctx context.Context, nodes []Node, config *Config) (string, error) {
	timeout := time.After(messageWaitTimeout)

	for {
		select {
		case <-timeout:
			success, reason := verifyLogs(nodes, config)
			if !success {
				return "", errors.New(reason)
			}
			return reason, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}

// TODO: Improve the assertions. This function should be able to detect the following scenarios:
// 1. If at least one node delivered a message that was not initially broadcast.
// 2. If the sender is malicious, either all nodes commit or none do.
// 3. If only a subset of nodes delivered the message (i.e. all nodes should deliver the message or none do).
// 4. TBC

const attack_ = "ATTACK!"
const my_message_ = "My message."

func verifyLogs(nodes []Node, config *Config) (bool, string) {
	required := []string{
		"Message",
		"was delivered",
		"node-0",
	}

	m := make(map[string][]string)
	allNodesDelivered := true
	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()
		if err != nil {
			return false, fmt.Sprintf("Logs for %s could not be read. Error: %v\n", node.Name, err)
		}

		logs := string(out)
		lines := strings.Split(logs, "\n")
		matchedString := ""
		for _, line := range lines {
			foundAll := true
			for _, marker := range required {
				if !strings.Contains(line, marker) {
					foundAll = false
					break
				}
			}
			if foundAll {
				if strings.Contains(line, attack_) {
					matchedString = attack_
				} else if strings.Contains(line, my_message_) {
					matchedString = my_message_
				}
				m[node.Name] = append(m[node.Name], matchedString)
			}
		}
		if len(m[node.Name]) == 0 {
			allNodesDelivered = false
		}
	}

	// Check if any node delivered more than once
	var nodesThatDeliveredMoreThanOnce []string
	for k, v := range m {
		if len(v) > 1 {
			nodesThatDeliveredMoreThanOnce = append(nodesThatDeliveredMoreThanOnce, k)
		}
	}
	if len(nodesThatDeliveredMoreThanOnce) > 0 {
		return false, fmt.Sprintf("A subset of nodes delivered multiple times. The list: %v. This should be investigated.", nodesThatDeliveredMoreThanOnce)
	}

	// If not all nodes delivered, check if a subset did deliver or no node did.
	if !allNodesDelivered {
		var nodesThatDeliveredOnce []string
		for k, v := range m {
			if len(v) > 0 {
				nodesThatDeliveredOnce = append(nodesThatDeliveredOnce, k)
			}
		}
		if len(nodesThatDeliveredOnce) == 0 {
			// this is acceptable only if the sender was byzantine
			// (i.e. it only sent the SEND message to a subset of nodes,
			// not all of them).
			for _, byzIdx := range config.ByzantineNodes {
				// TODO: this assumes that only node-0 sent message(s).
				if byzIdx == 0 {
					return true, "No nodes delivered the message, but broadcaster was byzantine."
				}
			}
			return false, "No nodes delivered the message. This should be investigated."
		} else {
			return false, fmt.Sprintf("Only a subset of nodes delivered a message. The list: %v. This should be investigated.", nodesThatDeliveredOnce)
		}
	}

	// We know that all nodes delivered a single message.
	// We should check that all of them delivered the SAME message.
	deliveredMessage := ""
	for _, v := range m {
		if deliveredMessage == "" {
			deliveredMessage = v[0]
		} else if v[0] != deliveredMessage {
			return false, "All nodes delivered a message, but the message is different. Check the logs."
		}
	}
	return true, fmt.Sprintf("All nodes delivered the same message ('%s').", deliveredMessage)
}

func saveLogs(nodes []Node, outputDir, timestamp string, testID int) error {
	dir := filepath.Join(outputDir, timestamp)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	filePath := filepath.Join(dir, fmt.Sprintf("test_%d.ans", testID))
	f, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()

		fmt.Fprintf(f, "--- %s ---\n", node.Name)
		if err != nil {
			fmt.Fprintf(f, "ERROR: %v\n%s\n\n", err, out)
		} else {
			f.Write(out)
			f.WriteString("\n\n")
		}
	}
	return nil
}

func generateDockerCompose(nodes []Node, mode int, fileName, subnet string, testID int, config *Config) error {
	var sb strings.Builder
	sb.WriteString("version: '3.8'\nservices:\n")

	for i, node := range nodes {
		sb.WriteString(fmt.Sprintf("  %s:\n", node.Name))
		sb.WriteString("    build: ..\n")
		sb.WriteString(fmt.Sprintf("    container_name: %s-1\n", node.Name))

		cmd := fmt.Sprintf("    command: ./main %s %d %d %s %d %d",
			node.Name, mode, node.IsByzantine, node.IP, node.Port, config.F)

		for j, other := range nodes {
			if i != j {
				peer := fmt.Sprintf("%s,%s", other.Name, other.FullAddr)
				cmd += " " + peer
			}
		}
		sb.WriteString(cmd + "\n")

		sb.WriteString(fmt.Sprintf("    networks:\n      salt_net_t%d:\n", testID))
		sb.WriteString(fmt.Sprintf("        ipv4_address: %s\n", node.IP))
	}

	sb.WriteString(fmt.Sprintf(`
networks:
  salt_net_t%d:
    driver: bridge
    ipam:
      config:
        - subnet: %s
`, testID, subnet))

	return os.WriteFile(fileName, []byte(sb.String()), 0644)
}
