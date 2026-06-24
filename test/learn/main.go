package main

import (
	"bytes"
	"encoding/json"
	"errors"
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
	"strings"
	"time"
)

// Populated from the experiment JSON loaded via -config in main().
var (
	F                int
	N                int
	mode             int
	numMessages      int
	targetThroughput int

	learnerName string

	explorationEpochs int
	numIterations     int
	windowSize        int
	seed              int

	switchEpoch  int
	runConsensus bool

	byzantineNodes         map[int]string
	switchedByzantineNodes map[int]string
	network                []*NetworkConfig

	throughputSweep []int
	fixedCommittee  []int

	driftDetection bool
)

type NetworkConfig struct {
	DelayMs  int `json:"delay_ms"`
	JitterMs int `json:"jitter_ms"`
}

type RunConfig struct {
	F                      int              `json:"f"`
	N                      int              `json:"n"`
	Mode                   int              `json:"mode"`
	NumMessages            int              `json:"num_messages"`
	TargetThroughput       int              `json:"target_throughput"`
	LearnerName            string           `json:"learner_name"`
	ExplorationEpochs      int              `json:"exploration_epochs"`
	NumIterations          int              `json:"num_iterations"`
	WindowSize             int              `json:"window_size"`
	Seed                   int              `json:"seed"`
	SwitchEpoch            int              `json:"switch_epoch"`
	RunConsensus           bool             `json:"run_consensus"`
	ByzantineNodes         map[int]string   `json:"byzantine_nodes"`
	SwitchedByzantineNodes map[int]string   `json:"switched_byzantine_nodes"`
	Network                []*NetworkConfig `json:"network"`
	ThroughputSweep        []int            `json:"throughput_sweep"`
	FixedCommittee         []int            `json:"fixed_committee"`
	DriftDetection         bool             `json:"drift_detection"`
}

func loadRunConfig(path string) {
	data, err := os.ReadFile(path)
	if err != nil {
		fatalf("reading config %s: %v", path, err)
	}
	var cfg RunConfig
	if err := json.Unmarshal(data, &cfg); err != nil {
		fatalf("parsing config %s: %v", path, err)
	}
	if cfg.N < 3*cfg.F+1 {
		fatalf("invalid config: n=%d must be >= 3*f+1 = %d", cfg.N, 3*cfg.F+1)
	}
	F = cfg.F
	N = cfg.N
	mode = cfg.Mode
	numMessages = cfg.NumMessages
	targetThroughput = cfg.TargetThroughput
	learnerName = cfg.LearnerName
	explorationEpochs = cfg.ExplorationEpochs
	numIterations = cfg.NumIterations
	windowSize = cfg.WindowSize
	seed = cfg.Seed
	driftDetection = cfg.DriftDetection
	switchEpoch = cfg.SwitchEpoch
	runConsensus = cfg.RunConsensus
	byzantineNodes = cfg.ByzantineNodes
	switchedByzantineNodes = cfg.SwitchedByzantineNodes
	network = cfg.Network
	throughputSweep = cfg.ThroughputSweep
	fixedCommittee = cfg.FixedCommittee
	if byzantineNodes == nil {
		byzantineNodes = map[int]string{}
	}
	if switchedByzantineNodes == nil {
		switchedByzantineNodes = map[int]string{}
	}
}

type Config struct {
	NumberOfNodes    int              `json:"number_of_nodes"`
	F                int              `json:"f"`
	Mode             int              `json:"mode"`
	ByzantineNodes   map[int]string   `json:"byzantine_nodes"`
	NumberOfMessages int              `json:"number_of_messages"`
	Committee        []uint64         `json:"committee"`
	Network          []*NetworkConfig `json:"network"`
	RunConsensus     bool             `json:"run_consensus"`
	TargetThroughput int              `json:"target_throughput"`
}

type LearningOutput struct {
	Committee Committee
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
	"ts":          {name: "ts", scriptName: "learning_ts.py", label: "Ts"},
	"final":       {name: "final", scriptName: "final_learning.py", label: "final"},
}

type BaseData struct {
	testDir      string
	learningDir  string
	configPath   string
	learningRoot string
	pythonScript string
	pythonBin    string
}

type Committee struct {
	S_SEND_OPT   uint64
	S_SEND_REC   uint64
	S_ECHO_OPT   uint64
	S_ECHO_REC   uint64
	S_Q_ECHO_OPT uint64
	S_Q_ECHO_REC uint64
}

func topNBits(v uint64, n int) string {
	b := make([]byte, n)
	for i := range n {
		if v&(1<<(63-i)) != 0 {
			b[i] = '1'
		} else {
			b[i] = '0'
		}
	}
	return string(b)
}

func (c Committee) String() string {
	return fmt.Sprintf(
		"\tS_SEND_OPT:   %s\n"+
			"\tS_SEND_REC:   %s\n"+
			"\tS_ECHO_OPT:   %s\n"+
			"\tS_ECHO_REC:   %s\n"+
			"\tS_Q_ECHO_OPT: %s\n"+
			"\tS_Q_ECHO_REC: %s\n",
		topNBits(c.S_SEND_OPT, N), topNBits(c.S_SEND_REC, N),
		topNBits(c.S_ECHO_OPT, N), topNBits(c.S_ECHO_REC, N),
		topNBits(c.S_Q_ECHO_OPT, N), topNBits(c.S_Q_ECHO_REC, N),
	)
}

func main() {
	configFlag := flag.String("config", "", "path to experiment JSON (required)")
	flag.Parse()
	if *configFlag == "" {
		fatalf("-config is required (e.g. -config=experiments/default.json)")
	}
	experimentConfigPath, err := filepath.Abs(*configFlag)
	if err != nil {
		fatalf("resolving config path: %v", err)
	}
	loadRunConfig(experimentConfigPath)

	testDir, err := filepath.Abs("..")
	if err != nil {
		fatalf("resolving testDir: %v", err)
	}
	learningDir := filepath.Join(filepath.Dir(experimentConfigPath), "data")
	configPath := filepath.Join(testDir, "configs", "config_learning.json")
	learningRoot := filepath.Join(testDir, "..", "learning")
	learningRoot, _ = filepath.Abs(learningRoot)

	baseData := BaseData{
		testDir:      testDir,
		learningDir:  learningDir,
		configPath:   configPath,
		learningRoot: learningRoot,
		pythonBin:    filepath.Join(learningRoot, ".env", "bin", "python3"),
	}

	if err := os.RemoveAll(learningDir); err != nil {
		fatalf("clearing learning dir %s: %v", learningDir, err)
	}
	if err := os.MkdirAll(learningDir, 0755); err != nil {
		fatalf("creating learning dir: %v", err)
	}

	// Build the first committee:
	// S_SEND_OPT = first Q processes
	// S_SEND_REC = first Q processes + Q...Q+f next processes
	// S_ECHO_OPT = first f+1 processes
	// S_ECHO_REC = first f+1 processes + Q...Q+f next processes
	// S_Q_ECHO_OPT = first 2f+1 processes
	// S_Q_ECHO_REC = first 2f+1 processes + Q...Q+f next processes
	var S_SEND_OPT, S_SEND_REC, S_ECHO_OPT, S_ECHO_REC, S_Q_ECHO_OPT, S_Q_ECHO_REC uint64
	Q := int(math.Ceil(float64(N+F+1) / 2))
	for i := 0; i < N; i++ {
		// S_SEND
		if i < Q {
			S_SEND_OPT |= 1 << (63 - i)
			S_SEND_REC |= 1 << (63 - i)
		}

		// S_ECHO
		if i < F+1 {
			S_ECHO_OPT |= 1 << (63 - i)
			S_ECHO_REC |= 1 << (63 - i)
		}

		// S_Q_ECHO
		if i < 2*F+1 {
			S_Q_ECHO_OPT |= 1 << (63 - i)
			S_Q_ECHO_REC |= 1 << (63 - i)
		}

		if i >= Q && i < Q+F {
			S_SEND_REC |= 1 << (63 - i)
			S_ECHO_REC |= 1 << (63 - i)
			S_Q_ECHO_REC |= 1 << (63 - i)
		}
	}
	committee := Committee{
		S_SEND_OPT:   S_SEND_OPT,
		S_SEND_REC:   S_SEND_REC,
		S_ECHO_OPT:   S_ECHO_OPT,
		S_ECHO_REC:   S_ECHO_REC,
		S_Q_ECHO_OPT: S_Q_ECHO_OPT,
		S_Q_ECHO_REC: S_Q_ECHO_REC,
	}

	if len(throughputSweep) > 0 {
		runThroughputSweep(committee, baseData)
	} else {
		runLearningLoop(committee, baseData)
	}
}

func runThroughputSweep(committee Committee, baseData BaseData) {
	fmt.Printf("Throughput sweep: %d points, n=%d, f=%d\n", len(throughputSweep), N, F)
	fmt.Printf("Committee     : %v\n", committee)
	fmt.Printf("Learning dir  : %s\n", baseData.learningDir)
	fmt.Printf("Run Consensus : %t\n", runConsensus)
	fmt.Println()

	for epoch, tp := range throughputSweep {
		targetThroughput = tp
		fmt.Printf("\n╔══════════════════════════════════════╗\n")
		fmt.Printf("║  SWEEP POINT %-3d  (target %6d msg/s) ║\n", epoch, tp)
		fmt.Printf("╚══════════════════════════════════════╝\n")
		fmt.Printf("Committee:\n %v\n\n", committee)

		buildConfigFile(committee, baseData.configPath)

		startTime := time.Now()
		RunProtocol(startTime, baseData.testDir)

		MoveObservationsAndConfigToExpectedDir(epoch, committee, baseData, startTime)
	}
}

func runLearningLoop(committee Committee, baseData BaseData) {
	learner, ok := learners[learnerName]
	if !ok {
		fatalf("unknown -learner=%q (valid: iforest, adaptive)", learnerName)
	}
	baseData.pythonScript = filepath.Join(baseData.learningRoot, learner.scriptName)
	baseData.pythonBin = filepath.Join(baseData.learningRoot, ".env", "bin", "python3")

	fmt.Printf("Learning loop: %d iterations, n=%d, f=%d\n", numIterations, N, F)
	fmt.Printf("Learner       : %s (%s)\n", learnerName, learner.label)
	fmt.Printf("Python script : %s\n", baseData.pythonScript)
	fmt.Printf("Learning dir  : %s\n", baseData.learningDir)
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

	clearTrustLogs(baseData.learningDir)

	for epoch := 0; epoch < numIterations; epoch++ {
		updateByzantineNodes(epoch)
		printEpochStartLog(epoch, committee)
		buildConfigFile(committee, baseData.configPath)

		startTime := time.Now()
		RunProtocol(startTime, baseData.testDir)

		MoveObservationsAndConfigToExpectedDir(epoch, committee, baseData, startTime)

		output, err := RunLearningAlgorithm(learner, baseData)
		if err != nil {
			fmt.Printf("  ⚠ error running learning algorithm: %v\n", err)
			continue
		}

		committee = output.Committee
		fmt.Printf("\n[Step 6] New committee:\n %v\n", committee)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

func clearTrustLogs(learningDir string) {
	trustScores := filepath.Join(learningDir, "trust_scores.csv")
	if err := os.Remove(trustScores); err != nil && !errors.Is(err, os.ErrNotExist) {
		fmt.Printf("  ⚠ could not remove %s: %v\n", trustScores, err)
	}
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

func printEpochStartLog(epoch int, committee Committee) {
	fmt.Printf("\n╔══════════════════════════════════════╗\n")
	fmt.Printf("║            EPOCH %-3d                 ║\n", epoch)
	fmt.Printf("╚══════════════════════════════════════╝\n")
	fmt.Printf("Committee:\n %v\n", committee)
	fmt.Printf("Byzantine:")
	if len(byzantineNodes) == 0 {
		fmt.Printf(" none")
	}
	for idx, bt := range byzantineNodes {
		fmt.Printf(" node-%d=%s", idx, bt)
	}
	fmt.Printf("\n\n")
}

func buildConfigFile(committee Committee, configPath string) {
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

	committeeList := []uint64{
		committee.S_SEND_OPT,
		committee.S_SEND_REC,
		committee.S_ECHO_OPT,
		committee.S_ECHO_REC,
		committee.S_Q_ECHO_OPT,
		committee.S_Q_ECHO_REC,
	}

	cfg := Config{
		NumberOfNodes:    N,
		F:                F,
		Mode:             mode,
		ByzantineNodes:   byzantineNodes,
		NumberOfMessages: numMessages,
		Committee:        committeeList,
		Network:          mergedNetwork,
		RunConsensus:     runConsensus,
		TargetThroughput: targetThroughput,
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

func MoveObservationsAndConfigToExpectedDir(epoch int, committee Committee, baseData BaseData, startTime time.Time) {
	runsRoot := filepath.Join(baseData.testDir, "runs")
	latestDir, err := findLatestRunDir(runsRoot, startTime)
	if err != nil {
		fatalf("finding latest run dir: %v", err)
	}
	fmt.Printf("[Step 3] Latest run dir: %s\n", latestDir)

	obsFile := filepath.Join(latestDir, "test_0_observations", "observations_epoch_0.csv")
	destEpoch := filepath.Join(baseData.learningDir, fmt.Sprintf("epoch_%d.csv", epoch))
	if err := copyFile(obsFile, destEpoch); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if writeErr := writeEmptyObservationsCSV(destEpoch); writeErr != nil {
				fatalf("creating empty observations fallback: %v", writeErr)
			}
			fmt.Printf("  ⚠ observations CSV missing (%v), wrote empty fallback → %s\n", err, destEpoch)
		} else {
			fatalf("copying observations: %v", err)
		}
	} else {
		fmt.Printf("         Observations → %s\n", destEpoch)
	}

	// Copy latency CSV (needed by the ridge learner).
	latFile := filepath.Join(latestDir, "test_0_latency", "latency_epoch_0.csv")
	destLat := filepath.Join(baseData.learningDir, fmt.Sprintf("latency_%d.csv", epoch))
	if err := copyFile(latFile, destLat); err != nil {
		fmt.Printf("  ⚠ latency CSV not found (%v), ridge learner may fail\n", err)
	} else {
		fmt.Printf("         Latencies    → %s\n", destLat)
	}

	// Append the per-run aggregate (summary.csv) to a single consolidated
	// summary.csv in learning_runs, prepending an `epoch` column.
	sumFile := filepath.Join(latestDir, "test_0_latency", "summary.csv")
	sumDst := filepath.Join(baseData.learningDir, "summary.csv")
	if err := appendSummaryRow(sumFile, sumDst, epoch); err != nil {
		fmt.Printf("  ⚠ summary CSV not appended (%v)\n", err)
	} else {
		fmt.Printf("         Summary row  → %s\n", sumDst)
	}

	// Append network stats rows to a single consolidated netstats.csv,
	// prepending an `epoch` column (mirrors appendSummaryRow above).
	netFile := filepath.Join(latestDir, "test_0_latency", "test_0_netstats.csv")
	netDst := filepath.Join(baseData.learningDir, "netstats.csv")
	if err := appendNetStatsRows(netFile, netDst, epoch); err != nil {
		fmt.Printf("  ⚠ netstats CSV not appended (%v)\n", err)
	} else {
		fmt.Printf("         Netstats     → %s\n", netDst)
	}

	// Copy participation CSV (needed by the TS learner).
	partFile := filepath.Join(latestDir, "test_0_participation", "participation_epoch_0.csv")
	destPart := filepath.Join(baseData.learningDir, fmt.Sprintf("participation_%d.csv", epoch))
	if err := copyFile(partFile, destPart); err != nil {
		fmt.Printf("  ⚠ participation CSV not found (%v), TS learner will fall back to latency signal\n", err)
	} else {
		fmt.Printf("         Participation → %s\n", destPart)
	}

	// Copy per-process *_obs.csv files (extracted via docker cp by saveLogs)
	obsRawDir := filepath.Join(latestDir, "observations")
	destObsDir := filepath.Join(baseData.learningDir, fmt.Sprintf("observations_%d", epoch))
	if entries, readErr := os.ReadDir(obsRawDir); readErr == nil {
		if mkErr := os.MkdirAll(destObsDir, 0755); mkErr != nil {
			fmt.Printf("  ⚠ mkdir %s failed: %v\n", destObsDir, mkErr)
		} else {
			copied := 0
			for _, e := range entries {
				if e.IsDir() {
					continue
				}
				src := filepath.Join(obsRawDir, e.Name())
				dst := filepath.Join(destObsDir, e.Name())
				if err := copyFile(src, dst); err == nil {
					copied++
				}
			}
			fmt.Printf("         Observations (raw) → %s (%d files)\n", destObsDir, copied)
		}
	} else {
		fmt.Printf("  ⚠ observations dir missing (%v) — final learner will bootstrap\n", readErr)
	}

	// ── Step 4: write config CSV ──────────────────────────────────────────
	configCSV := filepath.Join(baseData.learningDir, fmt.Sprintf("config_%d.csv", epoch))
	if err := writeConfigCSV(configCSV, committee); err != nil {
		fatalf("writing config CSV: %v", err)
	}
	fmt.Printf("[Step 4] Config CSV    → %s\n", configCSV)
}

// writeEmptyObservationsCSV writes a header-only observations CSV so learners
// can continue when a run does not produce observations.
func writeEmptyObservationsCSV(path string) error {
	const header = "process,target,send_silence_rate,q_echo_silence_rate,ready_silence_rate,equivocation_count,instances_observed,recovery_rate,avg_q_echo_latency_ms,avg_ready_latency_ms\n"
	return os.WriteFile(path, []byte(header), 0644)
}

func RunLearningAlgorithm(learner learnerInfo, baseData BaseData) (LearningOutput, error) {
	fmt.Printf("[Step 5] Running %s (window=%d)...\n\n", learner.label, windowSize)
	var pyCmd *exec.Cmd
	if learner.name == "final" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, "--learning_dir", baseData.learningDir, "--window_size", fmt.Sprintf("%d", windowSize), "--n", fmt.Sprintf("%d", N), "--f", fmt.Sprintf("%d", F), "--seed", fmt.Sprintf("%d", seed), "--drift_detection", fmt.Sprintf("%t", driftDetection))
	} else if learner.name == "boosted" || learner.name == "ts" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, "--learning_dir", baseData.learningDir, "--window_size", fmt.Sprintf("%d", windowSize), "--n", fmt.Sprintf("%d", N), "--f", fmt.Sprintf("%d", F), "--seed", fmt.Sprintf("%d", seed))
	} else if learner.name == "ridgerl" {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, "10")
	} else {
		pyCmd = exec.Command(baseData.pythonBin, baseData.pythonScript, baseData.learningDir, fmt.Sprintf("%d", windowSize),
			"--exploration-epochs", strconv.Itoa(explorationEpochs))
	}

	pyCmd.Env = append(os.Environ(), "PYTHONPATH="+filepath.Dir(baseData.learningRoot))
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
	// The output should contain something like: `Suggested committee: int64, int64,...`
	re := regexp.MustCompile(`Suggested committee:\s*([0-1,\s]+)`)
	m := re.FindStringSubmatch(pyBuf)
	if m == nil {
		return LearningOutput{}, fmt.Errorf("no 'Suggested committee: int64, int64,...' line found in output")
	}
	fields := strings.Split(m[1], ",")
	if len(fields) != 6 {
		return LearningOutput{}, fmt.Errorf("expected 6 int64 values for Committee, got %d", len(fields))
	}
	var c Committee
	vals := [6]*uint64{&c.S_SEND_OPT, &c.S_SEND_REC, &c.S_ECHO_OPT, &c.S_ECHO_REC, &c.S_Q_ECHO_OPT, &c.S_Q_ECHO_REC}
	for i, f := range fields {
		f = strings.TrimSpace(f)
		v, err := strconv.ParseUint(f, 2, 64)
		if err != nil {
			return LearningOutput{}, fmt.Errorf("parse error for committee value %q: %w", f, err)
		}
		*vals[i] = v
	}
	return LearningOutput{Committee: c}, nil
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

// appendSummaryRow reads the per-run summary.csv produced by the test
// harness (header + a single data row) and appends the data row, with an
// `epoch` column prepended, to a consolidated summary.csv in the learning
// directory. The header is written only the first time the destination
// file is created.
func appendSummaryRow(summarySrc, summaryDst string, epoch int) error {
	data, err := os.ReadFile(summarySrc)
	if err != nil {
		return fmt.Errorf("reading %s: %w", summarySrc, err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) < 2 {
		return fmt.Errorf("%s: expected header + data row, got %d line(s)", summarySrc, len(lines))
	}
	header, row := lines[0], lines[1]

	_, statErr := os.Stat(summaryDst)
	exists := statErr == nil

	dst, err := os.OpenFile(summaryDst, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("opening %s: %w", summaryDst, err)
	}
	defer dst.Close()

	if !exists {
		if _, err := fmt.Fprintf(dst, "epoch,%s\n", header); err != nil {
			return err
		}
	}
	_, err = fmt.Fprintf(dst, "%d,%s\n", epoch, row)
	return err
}

// appendNetStatsRows reads the per-run test_0_netstats.csv produced by the test
// harness and appends every data row, with an `epoch` column prepended, to a
// consolidated netstats.csv in the learning directory. The header is written
// only the first time the destination file is created.
func appendNetStatsRows(netSrc, netDst string, epoch int) error {
	data, err := os.ReadFile(netSrc)
	if err != nil {
		return fmt.Errorf("reading %s: %w", netSrc, err)
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	if len(lines) < 2 {
		return fmt.Errorf("%s: expected header + at least one data row, got %d line(s)", netSrc, len(lines))
	}
	header, rows := lines[0], lines[1:]

	_, statErr := os.Stat(netDst)
	exists := statErr == nil

	dst, err := os.OpenFile(netDst, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("opening %s: %w", netDst, err)
	}
	defer dst.Close()

	if !exists {
		if _, err := fmt.Fprintf(dst, "epoch,%s\n", header); err != nil {
			return err
		}
	}
	for _, row := range rows {
		if row == "" {
			continue
		}
		if _, err := fmt.Fprintf(dst, "%d,%s\n", epoch, row); err != nil {
			return err
		}
	}
	return nil
}

// writeConfigCSV writes the committee membership CSV expected by learning_if.py.
//
//	node,in_committee
//	node-0,True
//	node-1,False
//	...
func writeConfigCSV(path string, committee Committee) error {
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()

	fmt.Fprintf(f, "S_SEND_OPT,%b\n", committee.S_SEND_OPT)
	fmt.Fprintf(f, "S_SEND_REC,%b\n", committee.S_SEND_REC)
	fmt.Fprintf(f, "S_ECHO_OPT,%b\n", committee.S_ECHO_OPT)
	fmt.Fprintf(f, "S_ECHO_REC,%b\n", committee.S_ECHO_REC)
	fmt.Fprintf(f, "S_Q_ECHO_OPT,%b\n", committee.S_Q_ECHO_OPT)
	fmt.Fprintf(f, "S_Q_ECHO_REC,%b\n", committee.S_Q_ECHO_REC)
	return nil
}
