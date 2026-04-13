package main

import (
	"bytes"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"time"
)

// Test setup.
const (
	mode          = 3
	numMessages   = 2
	numIterations = 20
)

var byzantineNodes = map[int]string{1: "silent"}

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
	windowSize   int
}

var N = -1
var F = -1

func main() {
	learnerName := flag.String("learner", "iforest",
		"python learning pipeline to run: iforest | adaptive | ridge")
	explorationEpochs := flag.Int("exploration_epochs", 10,
		"number of exploration epochs with pre-computed diverse committees")
	runConsensus := flag.Bool("consensus", false,
		"run HotStuff consensus inside OptiBRB")
	numIterations := flag.Int("num_iterations", 30, "number of iterations")
	windowSize := flag.Int("window_size", 20, "number of iterations")
	f := flag.Int("f", 2, "number of byzantine processes")
	flag.Parse()

	// N = 3f + 1 + delta, where delta = f. Idea from Beware.
	F = *f
	delta := F
	N = 3*F + 1 + delta

	// Build per-node network config dynamically to match N.
	network := make([]*NetworkConfig, N)
	for i := 0; i < N; i++ {
		if i%3 != 0 { // some nodes get delay/jitter, others don't
			network[i] = &NetworkConfig{DelayMs: 50, JitterMs: 25}
		}
	}

	learner, ok := learners[*learnerName]
	if !ok {
		fatalf("unknown -learner=%q (valid: iforest, adaptive)", *learnerName)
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

	baseData := BaseData{testDir: testDir, learningDir: learningDir, configPath: configPath, learningRoot: learningRoot, pythonScript: pythonScript, pythonBin: pythonBin, windowSize: *windowSize}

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
	fmt.Printf("Learner       : %s (%s)\n", *learnerName, learner.label)
	fmt.Printf("Python script : %s\n", pythonScript)
	fmt.Printf("Learning dir  : %s\n", learningDir)
	fmt.Printf("Exploration   : %d epochs\n", *explorationEpochs)
	fmt.Printf("Window size   : last %d epochs\n", *windowSize)
	fmt.Printf("Run Consensus : %t\n", *runConsensus)
	if len(byzantineNodes) > 0 {
		fmt.Printf("Byzantine     :")
		for idx, bt := range byzantineNodes {
			fmt.Printf(" node-%d=%s", idx, bt)
		}
		fmt.Println()
	} else {
		fmt.Printf("Byzantine     : none\n")
	}
	fmt.Println()

	for epoch := 0; epoch < *numIterations; epoch++ {
		printEpochStartLog(epoch, committee)
		buildConfigFile(committee, baseData.configPath, *runConsensus, network)

		startTime := time.Now()
		RunProtocol(startTime, baseData.testDir)

		MoveObservationsAndConfigToExpectedDir(epoch, committee, baseData, startTime)

		output, err := RunLearningAlgorithm(learner, baseData, explorationEpochs)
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

func printEpochStartLog(epoch int, committee []int) {
	fmt.Printf("\n╔══════════════════════════════════════╗\n")
	fmt.Printf("║            EPOCH %-3d                 ║\n", epoch)
	fmt.Printf("╚══════════════════════════════════════╝\n")
	fmt.Printf("Committee: %v\n\n", committee)
}

func buildConfigFile(committee []int, configPath string, runConsensus bool, network []*NetworkConfig) {
	cfg := Config{
		NumberOfNodes:    N,
		F:                F,
		Mode:             mode,
		ByzantineNodes:   byzantineNodes,
		NumberOfMessages: numMessages,
		Committee:        committee,
		Network:          network,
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

func RunLearningAlgorithm(learner learnerInfo, baseData BaseData, explorationEpochs *int) (LearningOutput, error) {
	fmt.Printf("[Step 5] Running %s (window=%d)...\n\n", learner.label, baseData.windowSize)
	var pyCmd *exec.Cmd
	if learner.name == "boosted" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, "--learning_dir", baseData.learningDir, "--window_size", fmt.Sprintf("%d", baseData.windowSize), "--n", fmt.Sprintf("%d", N), "--f", fmt.Sprintf("%d", F))
	} else if learner.name == "ridgerl" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, "10")
	} else {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, fmt.Sprintf("%d", baseData.windowSize),
			"--exploration-epochs", strconv.Itoa(*explorationEpochs))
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
