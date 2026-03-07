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
	"regexp"
	"slices"
	"strings"
	"sync"
	"time"
)

const (
	messageWaitTimeout = 30 * time.Second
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

// testInstance holds the state for a single test run across phases.
type testInstance struct {
	testID      int
	nodes       []Node
	composeFile string
	projectName string
	config      *Config
	ctx         context.Context
	cancel      context.CancelFunc
	initErr     error // set if initialization (docker-compose up) failed
	result      string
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

	fmt.Printf("🚀 Starting %d test(s)\n", *numRuns)

	// --- Phase 1: Initialize all tests (docker-compose up) in parallel ---
	fmt.Println("⏳ Initializing...")

	tests := make([]*testInstance, *numRuns)
	var initWg sync.WaitGroup

	for i := 0; i < *numRuns; i++ {
		initWg.Add(1)
		tests[i] = &testInstance{
			testID: i,
			config: config,
		}
		go func(t *testInstance) {
			defer initWg.Done()
			initTest(t)
		}(tests[i])
	}

	initWg.Wait()

	// Check how many initialized successfully.
	initOK := 0
	for _, t := range tests {
		if t.initErr == nil {
			initOK++
		}
	}
	if initOK == *numRuns {
		fmt.Printf("✅ All %d test(s) initialized.\n", *numRuns)
	} else {
		fmt.Printf("⚠️  %d/%d test(s) initialized successfully.\n", initOK, *numRuns)
	}

	// --- Phase 2: Countdown + wait for messages in parallel ---
	var resultsWg sync.WaitGroup
	done := make(chan struct{})

	for _, t := range tests {
		resultsWg.Add(1)
		go func(t *testInstance) {
			defer resultsWg.Done()
			if t.initErr != nil {
				return
			}
			runTestPhase(t)
		}(t)
	}

	// Signal when all test goroutines are done.
	go func() {
		resultsWg.Wait()
		close(done)
	}()

	// Countdown timer (ticks every second until all tests finish or timeout).
	remaining := int(messageWaitTimeout.Seconds())
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	fmt.Printf("⏳ Waiting for results... %ds remaining\r", remaining)
countdown:
	for {
		select {
		case <-done:
			break countdown
		case <-ticker.C:
			remaining--
			if remaining < 0 {
				remaining = 0
			}
			fmt.Printf("⏳ Waiting for results... %ds remaining   \r", remaining)
		}
	}
	// Clear the countdown line.
	fmt.Print("                                            \r")

	// --- Phase 3: Print results and save logs ---
	fmt.Println("📊 Results:")
	for _, t := range tests {
		fmt.Printf("  %s\n", t.result)
	}

	for _, t := range tests {
		if t.initErr != nil {
			continue
		}
		if err := saveLogs(t.nodes, *outputDir, timestamp, t.testID); err != nil {
			fmt.Printf("  [Test %d] ⚠️ Failed to save logs: %v\n", t.testID, err)
		}
	}

	// Cleanup: docker-compose down + remove compose files.
	for _, t := range tests {
		if t.cancel != nil {
			t.cancel()
		}
		if t.initErr == nil {
			dockerComposeDown(t.projectName, t.composeFile)
		}
		os.Remove(t.composeFile)
	}

	fmt.Println("🏁 All tests completed.")
}

// initTest generates the compose file and runs docker-compose up.
func initTest(t *testInstance) {
	t.nodes = createNodes(*t.config, t.testID)
	t.composeFile = fmt.Sprintf("docker-compose.t%d.yml", t.testID)
	t.projectName = fmt.Sprintf("test-run-%d", t.testID)
	subnet := fmt.Sprintf("172.%d.0.0/16", 20+t.testID)

	if err := generateDockerCompose(t.nodes, t.config.Mode, t.composeFile, subnet, t.testID, t.config); err != nil {
		t.initErr = err
		t.result = fmt.Sprintf("[Test %d] ❌ Init failed: %v", t.testID, err)
		return
	}

	t.ctx, t.cancel = context.WithTimeout(context.Background(), 2*time.Minute)

	if err := dockerComposeUp(t.ctx, t.projectName, t.composeFile); err != nil {
		t.initErr = err
		t.result = fmt.Sprintf("[Test %d] ❌ Init failed: %v", t.testID, err)
		return
	}
}

// runTestPhase waits for messages and records the result.
func runTestPhase(t *testInstance) {
	if reason, err := waitForMessages(t.ctx, t.nodes, t.config); err != nil {
		t.result = fmt.Sprintf("[Test %d] ❌ FAILED: %v", t.testID, err)
	} else {
		t.result = fmt.Sprintf("[Test %d] ✅ PASSED: %s", t.testID, reason)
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

type logEntry struct {
	timestamp   string // "HH:MM:SS.mmm"
	direction   string // "RECV" or "SENT"
	phase       string // "SEND", "ECHO", "READY"
	peer        string
	message     string
	broadcastID string
}

var (
	// Matches lines like: [SEND] <ECHO, "My message."> to t0-node-1
	//                  or: [RECV] <SEND, "My message."> from t0-node-0
	msgRegex = regexp.MustCompile(`\[(SEND|RECV)\] <(SEND|ECHO|READY), "(.*?)", bid=(\S+?)> (to|from) (\S+)`)

	// Matches delivery lines (with optional ANSI codes):
	// Message <t0-node-0, "My message."> was delivered.
	deliveryRegex = regexp.MustCompile(`Message <(.+?), "(.*?)", bid=(\S+?)> was delivered`)

	// Strip ANSI escape codes
	ansiRegex = regexp.MustCompile(`\x1b\[[0-9;]*m`)

	// Extracts the timestamp prefix from docker log lines.
	// e.g. "2026-03-07T12:34:13.258881844Z"
	timestampRegex = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z)\s`)
)

// formatTimestamp converts "2026-03-07T12:34:13.258881844Z" to "12:34:13.258".
func formatTimestamp(raw string) string {
	t, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		return raw
	}
	return t.Format("15:04:05.000")
}

// extractTimestamp returns a formatted timestamp from a docker log line, or "" if not found.
func extractTimestamp(line string) string {
	if m := timestampRegex.FindStringSubmatch(line); m != nil {
		return formatTimestamp(m[1])
	}
	return ""
}

type deliveryEntry struct {
	timestamp   string
	sender      string
	message     string
	broadcastID string
}

func formatLogs(rawLogs string, testID int) string {
	// Strip the test-specific "tX-" prefix from node names so logs are uniform across runs.
	testPrefix := fmt.Sprintf("t%d-", testID)
	rawLogs = strings.ReplaceAll(rawLogs, testPrefix, "")

	lines := strings.Split(rawLogs, "\n")

	// Collect entries grouped by broadcast ID.
	bidEntries := make(map[string][]logEntry)
	bidDeliveries := make(map[string][]deliveryEntry)
	var bidOrder []string
	seenBID := make(map[string]bool)

	for _, line := range lines {
		ts := extractTimestamp(line)

		// Strip ANSI codes for matching.
		clean := ansiRegex.ReplaceAllString(line, "")

		if m := msgRegex.FindStringSubmatch(clean); m != nil {
			dir := m[1]   // SEND or RECV (from the [SEND]/[RECV] prefix)
			phase := m[2] // SEND, ECHO, or READY (from <PHASE, ...>)
			msg := m[3]   // message content
			bid := m[4]   // broadcast id
			_ = m[5]      // "to" or "from"
			peer := m[6]  // peer node name

			// Normalize direction: [SEND] in logs means the node sent it.
			displayDir := "SENT"
			if dir == "RECV" {
				displayDir = "RECV"
			}

			if !seenBID[bid] {
				seenBID[bid] = true
				bidOrder = append(bidOrder, bid)
			}

			bidEntries[bid] = append(bidEntries[bid], logEntry{
				timestamp:   ts,
				direction:   displayDir,
				phase:       phase,
				peer:        peer,
				message:     msg,
				broadcastID: bid,
			})
		} else if m := deliveryRegex.FindStringSubmatch(clean); m != nil {
			sender := m[1]
			msg := m[2]
			bid := m[3]

			if !seenBID[bid] {
				seenBID[bid] = true
				bidOrder = append(bidOrder, bid)
			}

			bidDeliveries[bid] = append(bidDeliveries[bid], deliveryEntry{
				timestamp:   ts,
				sender:      sender,
				message:     msg,
				broadcastID: bid,
			})
		}
	}

	// Helper to filter entries by phase and direction.
	filter := func(entries []logEntry, phase, dir string) []logEntry {
		var result []logEntry
		for _, e := range entries {
			if e.phase == phase && e.direction == dir {
				result = append(result, e)
			}
		}
		return result
	}

	// Helper to write a subheader and its entries.
	writeSection := func(sb *strings.Builder, header string, entries []logEntry) {
		if len(entries) == 0 {
			return
		}
		sb.WriteString(fmt.Sprintf("    [%s]\n", header))
		for _, e := range entries {
			preposition := "from"
			if e.direction == "SENT" {
				preposition = "to"
			}
			sb.WriteString(fmt.Sprintf("      [%s] <%s, \"%s\"> %s %s\n", e.timestamp, e.phase, e.message, preposition, e.peer))
		}
	}

	var sb strings.Builder

	for _, bid := range bidOrder {
		entries := bidEntries[bid]
		deliveries := bidDeliveries[bid]

		sb.WriteString(fmt.Sprintf("== Broadcast %s ==\n", bid))

		// SEND phase: only sent SEND messages (no prior phase).
		sentSend := filter(entries, "SEND", "SENT")
		if len(sentSend) > 0 {
			sb.WriteString("  -- SEND phase --\n")
			writeSection(&sb, "SENT", sentSend)
		}

		// ECHO phase: received SEND messages (trigger) + sent ECHO messages (reaction).
		recvSend := filter(entries, "SEND", "RECV")
		sentEcho := filter(entries, "ECHO", "SENT")
		if len(recvSend) > 0 || len(sentEcho) > 0 {
			sb.WriteString("  -- ECHO phase --\n")
			writeSection(&sb, "RECV", recvSend)
			writeSection(&sb, "SENT", sentEcho)
		}

		// READY phase: received ECHO messages (trigger) + sent READY messages (reaction).
		recvEcho := filter(entries, "ECHO", "RECV")
		sentReady := filter(entries, "READY", "SENT")
		if len(recvEcho) > 0 || len(sentReady) > 0 {
			sb.WriteString("  -- READY phase --\n")
			writeSection(&sb, "RECV", recvEcho)
			writeSection(&sb, "SENT", sentReady)
		}

		// DELIVERY: received READY messages (trigger) + delivery line.
		recvReady := filter(entries, "READY", "RECV")
		if len(recvReady) > 0 || len(deliveries) > 0 {
			sb.WriteString("  -- DELIVERY --\n")
			writeSection(&sb, "RECV", recvReady)
			for _, d := range deliveries {
				sb.WriteString(fmt.Sprintf("    [%s] Delivered <%s, \"%s\">\n", d.timestamp, d.sender, d.message))
			}
		}

		sb.WriteString("\n")
	}

	return sb.String()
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

		// Strip the "tX-" prefix from the node header as well.
		displayName := strings.TrimPrefix(node.Name, fmt.Sprintf("t%d-", testID))
		fmt.Fprintf(f, "=== %s ===\n\n", displayName)
		if err != nil {
			fmt.Fprintf(f, "ERROR: %v\n%s\n\n", err, out)
		} else {
			f.WriteString(formatLogs(string(out), testID))
			f.WriteString("\n")
		}
	}
	return nil
}

func generateDockerCompose(nodes []Node, mode int, fileName, subnet string, testID int, config *Config) error {
	var sb strings.Builder
	sb.WriteString("version: '3.8'\nservices:\n")

	for i, node := range nodes {
		sb.WriteString(fmt.Sprintf("  %s:\n", node.Name))
		sb.WriteString("    build:\n      context: ..\n      dockerfile: docker/Dockerfile\n")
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
