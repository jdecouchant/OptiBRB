package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"time"
)

// === TEST SETUP ===
const (
	F           = 1
	N           = 4*F + 1
	mode        = 3
	numMessages = 3 // per process. total number of messages broadcast: N * numMessages.

	learnerName = "boosted"

	explorationEpochs = 10
	numIterations     = 30
	windowSize        = 20

	switchEpoch  = 15
	runConsensus = false
)

var byzantineNodes = map[int]string{1: "none"}
var switchedByzantineNodes = map[int]string{1: "silent"}

var network = []*NetworkConfig{
	nil,
	{DelayMs: 50, JitterMs: 25},
	{DelayMs: 50, JitterMs: 25},
	nil,
	{DelayMs: 50, JitterMs: 25},
}

// === END TEST SETUP ===

type NetworkConfig struct {
	DelayMs  int `json:"delay_ms"`
	JitterMs int `json:"jitter_ms"`
}

type Config struct {
	NumberOfNodes    int              `json:"number_of_nodes"`
	F                int              `json:"f"`
	Mode             int              `json:"mode"`
	ByzantineNodes   map[int]string   `json:"byzantine_nodes"`
	NumberOfMessages int              `json:"number_of_messages"`
	Committee        []int            `json:"committee"`
	Network          []*NetworkConfig `json:"network"`
	RunConsensus     bool             `json:"run_consensus"`
}

type LearningOutput struct {
	Committee []int
}

type learnerInfo struct {
	name       string
	scriptName string
	label      string
}

var learners = map[string]learnerInfo{
	"mahalanobis": {name: "mahalanobis", scriptName: "adaptive_committee.py", label: "Mahalanobis distance"},
	"ridgerl":     {name: "ridgerl", scriptName: "learning_linear_regression.py", label: "ridge regression (UCB)"},
	"boosted":     {name: "boosted", scriptName: "learning_boosted.py", label: "XGBoost"},
}

type BaseData struct {
	testDir      string
	learningDir  string
	configPath   string
	learningRoot string
	pythonScript string
	pythonBin    string
}

func main() {

	learner, ok := learners[learnerName]
	if !ok {
		fatalf("unknown -learner=%q (valid: iforest, adaptive)", learnerName)
	}

	testDir, err := filepath.Abs("..")
	if err != nil {
		fatalf("resolving testDir: %v", err)
	}
	learningDir := filepath.Join(testDir, "learning_runs")
	configPath := filepath.Join(testDir, "configs", "config_learning.json")
	learningRoot := filepath.Join(testDir, "..", "learning")
	learningRoot, _ = filepath.Abs(learningRoot)
	pythonScript := filepath.Join(learningRoot, learner.scriptName)
	pythonBin := filepath.Join(learningRoot, ".env", "bin", "python3")

	baseData := BaseData{testDir: testDir, learningDir: learningDir, configPath: configPath, learningRoot: learningRoot, pythonScript: pythonScript, pythonBin: pythonBin}

	if err := os.RemoveAll(learningDir); err != nil {
		fatalf("clearing learning dir %s: %v", learningDir, err)
	}
	if err := os.MkdirAll(learningDir, 0755); err != nil {
		fatalf("creating learning dir: %v", err)
	}

	committee := make([]int, N)
	Q := int(math.Ceil(float64(N+F+1) / 2))
	for i := 0; i < N; i++ {
		if i < Q {
			committee[i] = 1
		} else {
			committee[i] = 0
		}
	}

	fmt.Printf("Learning loop: %d iterations, n=%d, f=%d\n", numIterations, N, F)
	fmt.Printf("Learner       : %s (%s)\n", learnerName, learner.label)
	fmt.Printf("Python script : %s\n", pythonScript)
	fmt.Printf("Learning dir  : %s\n", learningDir)
	fmt.Printf("Exploration   : %d epochs\n", explorationEpochs)
	fmt.Printf("Window size   : last %d epochs\n", windowSize)
	fmt.Printf("Run Consensus : %t\n", runConsensus)
	if len(switchedByzantineNodes) > 0 {
		if len(byzantineNodes) != len(switchedByzantineNodes) {
			fatalf("switchedByzantineNodes targets different processes than byzantineNodes (mobile byzantine faults not supported)")
		}
		for k := range byzantineNodes {
			if _, ok := switchedByzantineNodes[k]; !ok {
				fatalf("switchedByzantineNodes targets different processes than byzantineNodes (mobile byzantine faults not supported)")
			}
		}
	}

	fmt.Print("\n")
	if len(switchedByzantineNodes) > 0 && switchEpoch > 0 {
		fmt.Printf("Byzantine     : ADAPTIVE\n")
		fmt.Printf("  Initial     :")
		for idx, bt := range byzantineNodes {
			fmt.Printf(" node-%d=%s", idx, bt)
		}
		fmt.Println()
		fmt.Printf("  Switch epoch: %d\n", switchEpoch)
		fmt.Printf("  Switch to   :")
		for idx, bt := range switchedByzantineNodes {
			fmt.Printf(" node-%d=%s", idx, bt)
		}
		fmt.Println()
	} else if len(byzantineNodes) > 0 {
		fmt.Printf("Byzantine     : STATIC\n")
		fmt.Printf("  Nodes       :")
		for idx, bt := range byzantineNodes {
			fmt.Printf(" node-%d=%s", idx, bt)
		}
		fmt.Println()
	} else {
		fmt.Printf("Byzantine     : none\n")
	}
	fmt.Println()

	for epoch := 0; epoch < numIterations; epoch++ {
		updateByzantineNodes(epoch)
		printEpochStartLog(epoch, committee)
		buildConfigFile(committee, baseData.configPath)

		startTime := time.Now()
		RunProtocol(startTime, baseData.testDir)

		MoveObservationsAndConfigToExpectedDir(epoch, committee, baseData, startTime)

		output, err := RunLearningAlgorithm(learner, baseData)
		if err != nil {
			continue
		}

		committee = output.Committee
		fmt.Printf("\n[Step 6] New committee: %v\n", committee)
	}

}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

func updateByzantineNodes(epoch int) {
	if epoch == switchEpoch && len(switchedByzantineNodes) > 0 {
		byzantineNodes = switchedByzantineNodes
		fmt.Printf("[Byzantine] Switched at epoch %d:", epoch)
		for idx, bt := range byzantineNodes {
			fmt.Printf(" node-%d=%s", idx, bt)
		}
		fmt.Println()
	}
}

func printEpochStartLog(epoch int, committee []int) {
	fmt.Printf("\n╔══════════════════════════════════════╗\n")
	fmt.Printf("║            EPOCH %-3d                 ║\n", epoch)
	fmt.Printf("╚══════════════════════════════════════╝\n")
	fmt.Printf("Committee: %v\n", committee)
	fmt.Printf("Byzantine:")
	if len(byzantineNodes) == 0 {
		fmt.Printf(" none")
	}
	for idx, bt := range byzantineNodes {
		fmt.Printf(" node-%d=%s", idx, bt)
	}
	fmt.Printf("\n\n")
}

func buildConfigFile(committee []int, configPath string) {
	// Copy network config and merge slow:NNN delays into it.
	mergedNetwork := make([]*NetworkConfig, len(network))
	copy(mergedNetwork, network)
	for idx, v := range byzantineNodes {
		if delayMs, ok := parseSlowDelay(v); ok {
			if idx < len(mergedNetwork) {
				mergedNetwork[idx] = &NetworkConfig{DelayMs: delayMs, JitterMs: 0}
			}
		}
	}

	cfg := Config{
		NumberOfNodes:    N,
		F:                F,
		Mode:             mode,
		ByzantineNodes:   byzantineNodes,
		NumberOfMessages: numMessages,
		Committee:        committee,
		Network:          mergedNetwork,
		RunConsensus:     runConsensus,
	}

	data, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		fatalf("marshaling config: %v", err)
	}
	if err := os.WriteFile(configPath, data, 0644); err != nil {
		fatalf("writing config: %v", err)
	}
	fmt.Printf("[Step 1] Config written → %s\n", configPath)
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

func RunProtocol(startTime time.Time, testDir string) {
	fmt.Printf("[Step 2] Running: go run . -runs=1 -config=configs/config_learning.json\n")
	testCmd := exec.Command("go", "run", ".", "-runs=1", "-config=configs/config_learning.json")
	testCmd.Dir = testDir
	testCmd.Stdout = os.Stdout
	testCmd.Stderr = os.Stderr
	if err := testCmd.Run(); err != nil {
		fmt.Printf("  ⚠ test run exited with error: %v (continuing)\n", err)
	}
}

func MoveObservationsAndConfigToExpectedDir(epoch int, committee []int, baseData BaseData, startTime time.Time) {
	runsRoot := filepath.Join(baseData.testDir, "runs")
	latestDir, err := findLatestRunDir(runsRoot, startTime)
	if err != nil {
		fatalf("finding latest run dir: %v", err)
	}
	fmt.Printf("[Step 3] Latest run dir: %s\n", latestDir)

	obsFile := filepath.Join(latestDir, "test_0_observations", "observations_epoch_0.csv")
	destEpoch := filepath.Join(baseData.learningDir, fmt.Sprintf("epoch_%d.csv", epoch))
	if err := copyFile(obsFile, destEpoch); err != nil {
		fatalf("copying observations: %v", err)
	}
	fmt.Printf("         Observations → %s\n", destEpoch)

	// Copy latency CSV (needed by the ridge learner).
	latFile := filepath.Join(latestDir, "test_0_latency", "latency_epoch_0.csv")
	destLat := filepath.Join(baseData.learningDir, fmt.Sprintf("latency_%d.csv", epoch))
	if err := copyFile(latFile, destLat); err != nil {
		fmt.Printf("  ⚠ latency CSV not found (%v), ridge learner may fail\n", err)
	} else {
		fmt.Printf("         Latencies    → %s\n", destLat)
	}

	// ── Step 4: write config CSV ──────────────────────────────────────────
	configCSV := filepath.Join(baseData.learningDir, fmt.Sprintf("config_%d.csv", epoch))
	if err := writeConfigCSV(configCSV, committee, N); err != nil {
		fatalf("writing config CSV: %v", err)
	}
	fmt.Printf("[Step 4] Config CSV    → %s\n", configCSV)
}

func RunLearningAlgorithm(learner learnerInfo, baseData BaseData) (LearningOutput, error) {
	fmt.Printf("[Step 5] Running %s (window=%d)...\n\n", learner.label, windowSize)
	var pyCmd *exec.Cmd
	if learner.name == "boosted" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, "--learning_dir", baseData.learningDir, "--window_size", fmt.Sprintf("%d", windowSize), "--n", fmt.Sprintf("%d", N), "--f", fmt.Sprintf("%d", F))
	} else if learner.name == "ridgerl" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, "10")
	} else {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, fmt.Sprintf("%d", windowSize),
			"--exploration-epochs", strconv.Itoa(explorationEpochs))
	}

	var pyBuf bytes.Buffer
	pyCmd.Stdout = io.MultiWriter(os.Stdout, &pyBuf)
	pyCmd.Stderr = os.Stderr
	if err := pyCmd.Run(); err != nil {
		fmt.Printf("\n  ⚠ python script error: %v (keeping current committee)\n", err)
		return LearningOutput{}, fmt.Errorf("Error %v", err)
	}

	return ParseOutput(pyBuf.String())
}

func ParseOutput(pyBuf string) (LearningOutput, error) {
	re := regexp.MustCompile(`Suggested committee:\s*\[([^\]]+)\]`)
	m := re.FindStringSubmatch(pyBuf)
	if m == nil {
		return LearningOutput{}, fmt.Errorf("no 'Suggested committee: [...]' line found in output")
	}

	committee := make([]int, N)
	nodeRe := regexp.MustCompile(`node-(\d+)`)
	for _, hit := range nodeRe.FindAllStringSubmatch(m[1], -1) {
		idx, err := strconv.Atoi(hit[1])
		if err != nil {
			return LearningOutput{}, fmt.Errorf("bad node index %q: %w", hit[1], err)
		}
		if idx < 0 || idx >= N {
			return LearningOutput{}, fmt.Errorf("node-%d out of range [0, %d)", idx, N)
		}
		committee[idx] = 1
	}

	return LearningOutput{Committee: committee}, nil
}

func findLatestRunDir(runsRoot string, startTime time.Time) (string, error) {
	entries, err := os.ReadDir(runsRoot)
	if err != nil {
		return "", fmt.Errorf("reading runs dir %s: %w", runsRoot, err)
	}

	const layout = "2006-01-02_15-04-05"
	type candidate struct {
		path string
		t    time.Time
	}
	var candidates []candidate

	for _, e := range entries {
		if !e.IsDir() {
			continue
		}
		t, err := time.ParseInLocation(layout, e.Name(), time.Local)
		if err != nil {
			continue
		}
		candidates = append(candidates, candidate{filepath.Join(runsRoot, e.Name()), t})
	}

	if len(candidates) == 0 {
		return "", fmt.Errorf("no timestamped run directories found in %s", runsRoot)
	}

	// Sort newest first.
	sort.Slice(candidates, func(i, j int) bool {
		return candidates[i].t.After(candidates[j].t)
	})

	// Prefer the newest directory created after startTime.
	for _, c := range candidates {
		if c.t.After(startTime) || c.t.Equal(startTime) {
			return c.path, nil
		}
	}

	// Fall back to the overall newest directory.
	return candidates[0].path, nil
}

func copyFile(src, dst string) error {
	in, err := os.Open(src)
	if err != nil {
		return fmt.Errorf("opening %s: %w", src, err)
	}
	defer in.Close()

	out, err := os.Create(dst)
	if err != nil {
		return fmt.Errorf("creating %s: %w", dst, err)
	}
	defer out.Close()

	if _, err := io.Copy(out, in); err != nil {
		return fmt.Errorf("copying: %w", err)
	}
	return nil
}

// writeConfigCSV writes the committee membership CSV expected by learning_if.py.
//
//	node,in_committee
//	node-0,True
//	node-1,False
//	...
func writeConfigCSV(path string, committee []int, n int) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	fmt.Fprintln(f, "node,in_committee")
	for i := 0; i < n; i++ {
		inCommittee := committee[i] == 1
		fmt.Fprintf(f, "node-%d,%v\n", i, inCommittee)
	}
	return nil
}
