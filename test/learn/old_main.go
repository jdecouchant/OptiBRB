//go:build ignore
// +build ignore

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
	"sort"
	"strconv"
	"strings"
	"time"
)

// ── Constants ─────────────────────────────────────────────────────────────────

const (
	totalNodes    = 7
	fParam        = 1
	modeParam     = 3
	numMessages   = 3
	byzantineNode = 1
	numIterations = 15
)

// ── Config ────────────────────────────────────────────────────────────────────

type Config struct {
	NumberOfNodes    int   `json:"number_of_nodes"`
	F                int   `json:"f"`
	Mode             int   `json:"mode"`
	ByzantineNodes   []int `json:"byzantine_nodes"`
	NumberOfMessages int   `json:"number_of_messages"`
	Committee        []int `json:"committee"`
}

// ── Node score (parsed from python output) ────────────────────────────────────

type NodeScore struct {
	Node               string
	AnomalyScore       float64
	IsAnomaly          bool
	SuggestedCommittee *bool
}

// ── Main ──────────────────────────────────────────────────────────────────────

func main() {
	// Resolve absolute paths relative to this binary's source location.
	// We assume the script is run with: cd test/learn && go run .
	testDir, err := filepath.Abs("..")
	if err != nil {
		fatalf("resolving testDir: %v", err)
	}
	learningDir := filepath.Join(testDir, "learning_runs")
	configPath := filepath.Join(testDir, "configs", "config_learning.json")
	learningRoot := filepath.Join(testDir, "..", "learning")
	learningRoot, _ = filepath.Abs(learningRoot)
	pythonScript := filepath.Join(learningRoot, "learning_if.py")
	pythonBin := filepath.Join(learningRoot, ".env", "bin", "python3")

	// Ensure the accumulation directory exists and is empty at the start.
	if err := os.RemoveAll(learningDir); err != nil {
		fatalf("clearing learning dir %s: %v", learningDir, err)
	}
	if err := os.MkdirAll(learningDir, 0755); err != nil {
		fatalf("creating learning dir: %v", err)
	}

	minCommittee := int(math.Ceil(float64(totalNodes+fParam+1) / 2.0))
	committee := []int{1, 1, 1, 1, 1, 0, 0}

	fmt.Printf("Learning loop: %d iterations, n=%d, f=%d, minCommittee=%d\n",
		numIterations, totalNodes, fParam, minCommittee)
	fmt.Printf("Python script : %s\n", pythonScript)
	fmt.Printf("Learning dir  : %s\n\n", learningDir)

	for epoch := 0; epoch < numIterations; epoch++ {
		fmt.Printf("\n╔══════════════════════════════════════╗\n")
		fmt.Printf("║            EPOCH %-3d                 ║\n", epoch)
		fmt.Printf("╚══════════════════════════════════════╝\n")
		fmt.Printf("Committee: %v\n\n", committee)

		// ── Step 1: write config ──────────────────────────────────────────────
		cfg := Config{
			NumberOfNodes:    totalNodes,
			F:                fParam,
			Mode:             modeParam,
			ByzantineNodes:   []int{byzantineNode},
			NumberOfMessages: numMessages,
			Committee:        committee,
		}
		data, err := json.MarshalIndent(cfg, "", "  ")
		if err != nil {
			fatalf("marshaling config: %v", err)
		}
		if err := os.WriteFile(configPath, data, 0644); err != nil {
			fatalf("writing config: %v", err)
		}
		fmt.Printf("[Step 1] Config written → %s\n", configPath)

		// ── Step 2: run test ──────────────────────────────────────────────────
		fmt.Printf("[Step 2] Running: go run . -runs=1 -config=configs/config_learning.json\n")
		startTime := time.Now()
		testCmd := exec.Command("go", "run", ".", "-runs=1", "-config=configs/config_learning.json")
		testCmd.Dir = testDir
		testCmd.Stdout = os.Stdout
		testCmd.Stderr = os.Stderr
		if err := testCmd.Run(); err != nil {
			fmt.Printf("  ⚠ test run exited with error: %v (continuing)\n", err)
		}

		// ── Step 3: find latest run dir, copy epoch_0 observations ───────────
		runsRoot := filepath.Join(testDir, "runs")
		latestDir, err := findLatestRunDir(runsRoot, startTime)
		if err != nil {
			fatalf("finding latest run dir: %v", err)
		}
		fmt.Printf("[Step 3] Latest run dir: %s\n", latestDir)

		obsFile := filepath.Join(latestDir, "test_0_observations", "observations_epoch_0.csv")
		destEpoch := filepath.Join(learningDir, fmt.Sprintf("epoch_%d.csv", epoch))
		if err := copyFile(obsFile, destEpoch); err != nil {
			fatalf("copying observations: %v", err)
		}
		fmt.Printf("         Observations → %s\n", destEpoch)

		// ── Step 4: write config CSV ──────────────────────────────────────────
		configCSV := filepath.Join(learningDir, fmt.Sprintf("config_%d.csv", epoch))
		if err := writeConfigCSV(configCSV, committee, totalNodes); err != nil {
			fatalf("writing config CSV: %v", err)
		}
		fmt.Printf("[Step 4] Config CSV    → %s\n", configCSV)

		// ── Step 5: run python learning script ────────────────────────────────
		fmt.Printf("[Step 5] Running isolation forest (window=10)...\n\n")
		pyCmd := exec.Command(pythonBin, pythonScript, learningDir, "10")
		var pyBuf bytes.Buffer
		pyCmd.Stdout = io.MultiWriter(os.Stdout, &pyBuf)
		pyCmd.Stderr = os.Stderr
		if err := pyCmd.Run(); err != nil {
			fmt.Printf("\n  ⚠ python script error: %v (keeping current committee)\n", err)
			continue
		}

		// ── Step 6: parse output and display ─────────────────────────────────
		nodeScores, err := parseAnomalyOutput(pyBuf.String())
		if err != nil || len(nodeScores) == 0 {
			fmt.Printf("\n  ⚠ could not parse anomaly output (%v), keeping committee\n", err)
			continue
		}

		// Sort descending: highest anomaly score first (most normal → most anomalous).
		sort.Slice(nodeScores, func(i, j int) bool {
			return nodeScores[i].AnomalyScore > nodeScores[j].AnomalyScore
		})

		fmt.Printf("\n[Step 6] Nodes ranked by anomaly score (highest = most normal):\n")
		for rank, ns := range nodeScores {
			inCommittee := rank < minCommittee
			marker := "  "
			if inCommittee {
				marker = "✓ "
			}
			fmt.Printf("  %s#%d %s  score=%.6f  anomaly=%v\n",
				marker, rank+1, ns.Node, ns.AnomalyScore, ns.IsAnomaly)
		}

		// ── Step 7: build new committee ───────────────────────────────────────
		newCommittee := make([]int, totalNodes)
		usedSuggested := false
		for _, ns := range nodeScores {
			if ns.SuggestedCommittee == nil {
				continue
			}
			usedSuggested = true
			if !*ns.SuggestedCommittee {
				continue
			}
			idx := nodeIndex(ns.Node)
			if idx < 0 || idx >= totalNodes {
				fmt.Printf("  ⚠ unrecognized node name: %s\n", ns.Node)
				continue
			}
			newCommittee[idx] = 1
		}

		if !usedSuggested {
			for rank, ns := range nodeScores {
				if rank >= minCommittee {
					break
				}
				idx := nodeIndex(ns.Node)
				if idx < 0 || idx >= totalNodes {
					fmt.Printf("  ⚠ unrecognized node name: %s\n", ns.Node)
					continue
				}
				newCommittee[idx] = 1
			}
		}

		if usedSuggested {
			fmt.Printf("\n[Step 7] New committee (from suggested_committee): %v\n", newCommittee)
		} else {
			fmt.Printf("\n[Step 7] New committee: %v\n", newCommittee)
		}
		committee = newCommittee
	}

	fmt.Printf("\n╔══════════════════════════════════════╗\n")
	fmt.Printf("║       LEARNING LOOP COMPLETE         ║\n")
	fmt.Printf("╚══════════════════════════════════════╝\n")
	fmt.Printf("Final committee: %v\n", committee)
}

// ── Helpers ───────────────────────────────────────────────────────────────────

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "FATAL: "+format+"\n", args...)
	os.Exit(1)
}

// findLatestRunDir returns the newest subdirectory in runsRoot whose timestamp
// is after startTime. It falls back to the newest directory if none qualify.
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

// copyFile copies src to dst, creating dst if necessary.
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

// parseAnomalyOutput extracts NodeScore records from the python script stdout.
// Expected format (anywhere in the output):
//
//	  node  anomaly_score  is_anomaly
//	node-0       0.123456       False
//	node-1      -0.234567        True
func parseAnomalyOutput(output string) ([]NodeScore, error) {
	var scores []NodeScore
	lines := strings.Split(output, "\n")
	inTable := false
	var colIndex map[string]int
	for _, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "node") && strings.Contains(trimmed, "anomaly_score") {
			inTable = true
			cols := strings.Fields(trimmed)
			colIndex = map[string]int{}
			for i, c := range cols {
				colIndex[c] = i
			}
			continue
		}
		if !inTable {
			continue
		}
		if trimmed == "" {
			continue
		}
		// Lines look like: "node-0  0.123456  False  ...optional cols..."
		fields := strings.Fields(trimmed)
		if len(fields) < 3 {
			continue
		}
		if !strings.HasPrefix(fields[0], "node-") {
			continue
		}
		scoreIdx := 1
		isAnomalyIdx := 2
		if colIndex != nil {
			if i, ok := colIndex["anomaly_score"]; ok {
				scoreIdx = i
			}
			if i, ok := colIndex["is_anomaly"]; ok {
				isAnomalyIdx = i
			}
		}
		if scoreIdx >= len(fields) || isAnomalyIdx >= len(fields) {
			continue
		}

		score, err := strconv.ParseFloat(fields[scoreIdx], 64)
		if err != nil {
			continue
		}
		isAnomaly := strings.EqualFold(fields[isAnomalyIdx], "true")

		var suggested *bool
		if colIndex != nil {
			suggestIdx, ok := colIndex["suggested_committee"]
			if !ok {
				suggestIdx, ok = colIndex["suggessted_committee"]
			}
			if ok && suggestIdx < len(fields) {
				v := strings.EqualFold(fields[suggestIdx], "true")
				suggested = &v
			}
		}

		scores = append(scores, NodeScore{
			Node:               fields[0],
			AnomalyScore:       score,
			IsAnomaly:          isAnomaly,
			SuggestedCommittee: suggested,
		})
	}
	if len(scores) == 0 {
		return nil, fmt.Errorf("no node scores found in output")
	}
	return scores, nil
}

// nodeIndex extracts the integer index from "node-N".
func nodeIndex(name string) int {
	parts := strings.SplitN(name, "-", 2)
	if len(parts) != 2 {
		return -1
	}
	idx, err := strconv.Atoi(parts[1])
	if err != nil {
		return -1
	}
	return idx
}
