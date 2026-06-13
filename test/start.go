package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"sync"
	"time"
)

const (
	messageWaitTimeout = 60 * time.Second
	pollInterval       = 2 * time.Second
)

// testInstance holds the state for a single test run across phases.
type testInstance struct {
	testID      int
	nodes       []Node
	clients     []Node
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
		if err := saveLogs(t.nodes, *outputDir, timestamp, t.testID, t.config); err != nil {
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
	if t.config.Mode == 1 || t.config.Mode == 3 {
		t.clients = createClients(*t.config, t.testID)
	}
	t.composeFile = fmt.Sprintf("docker-compose.t%d.yml", t.testID)
	t.projectName = fmt.Sprintf("test-run-%d", t.testID)
	subnet := fmt.Sprintf("172.%d.0.0/16", 20+t.testID)

	if err := generateDockerCompose(t.nodes, t.clients, t.config.Mode, t.composeFile, subnet, t.testID, t.config); err != nil {
		t.initErr = err
		t.result = fmt.Sprintf("[Test %d] ❌ Init failed: %v", t.testID, err)
		return
	}

	t.ctx, t.cancel = context.WithTimeout(context.Background(), messageWaitTimeout+2*time.Minute)

	if err := dockerComposeUp(t.ctx, t.projectName, t.composeFile); err != nil {
		t.initErr = err
		t.result = fmt.Sprintf("[Test %d] ❌ Init failed: %v", t.testID, err)
		return
	}

	if t.config.Network != nil {
		if err := applyNetworkConditions(t.nodes, t.config.Network); err != nil {
			t.initErr = err
			t.result = fmt.Sprintf("[Test %d] ❌ Network conditioning failed: %v", t.testID, err)
			return
		}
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

func waitForMessages(ctx context.Context, nodes []Node, config *Config) (string, error) {
	timeout := time.After(messageWaitTimeout)

	for {
		select {
		case <-timeout:
			success, reason := verifyLogs(nodes, config)
			if !success {
				return "", errors.New(reason)
			}

			consSuccess, consReason := verifyConsensus(nodes, config)
			reason += consReason
			if !consSuccess {
				return "", errors.New(reason)
			}

			return reason, nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}
}
