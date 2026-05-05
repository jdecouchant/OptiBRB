package main

import (
	"bytes"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"time"
)

type logEntry struct {
	Timestamp   string
	Direction   string // "RECV" or "SENT"
	Phase       string // "SEND", "ECHO", "READY"
	Peer        string
	Message     string
	BroadcastID string
}

type deliveryEntry struct {
	Timestamp   string
	Sender      string
	Message     string
	BroadcastID string
}

// broadcastGroup holds parsed log data for a single broadcast ID.
type broadcastGroup struct {
	NodeName      string
	BroadcastID   string
	SentSend      []logEntry
	RecvSend      []logEntry
	SentEcho      []logEntry
	RecvEcho      []logEntry
	SentQEcho     []logEntry
	RecvQEcho     []logEntry
	SentReady     []logEntry
	RecvReady     []logEntry
	SentRecover   []logEntry
	RecvRecover   []logEntry
	SentDelivered []logEntry
	RecvDelivered []logEntry
	Deliveries    []deliveryEntry
}

var (
	// Matches lines like: [SEND] <ECHO, "My message.", bid=X> to t0-node-1
	//                  or: [RECV] <SEND, "My message.", bid=X> from t0-node-0
	//                  or: [SEND] <SEND, Q, "My message.", bid=X> to t0-node-1  (with tag)
	//                  or: [RECV] <RECOVER, Q', "My message.", bid=X> from t0-node-0  (with tag)
	msgRegex = regexp.MustCompile(`\[(SEND|RECV)\] <(SEND|ECHO|Q-ECHO|READY|RECOVER|DELIVERED)(?:, ([^"]*?))?, "(.*?)", bid=(\S+?)> (to|from) (\S+)`)

	// Matches delivery lines (with optional ANSI codes):
	// Message <t0-node-0, "My message."> was delivered.
	deliveryRegex = regexp.MustCompile(`Message <(.+?), "(.*?)", bid=(\S+?)> was delivered`)

	// Matches consensus ordering lines:
	// [CONSENSUS] ordered observation=Epoch: 1, message: Hello:t0-node-6 with hash=...
	consensusRegex = regexp.MustCompile(`\[CONSENSUS\] ordered observation=Epoch: (\d+), message: (.+?) with hash=(\S+)`)

	// Matches per-message latency lines:
	// [LATENCY] t0-node-0 epoch 1 bid=node-0:0 latency=12.34 ms
	latencyRegex = regexp.MustCompile(`\[LATENCY\] (\S+) epoch (\d+) bid=(\S+) latency=([0-9.]+) ms`)

	// Matches aggregated observation lines:
	// [OBSERVATION] t0-node-0 epoch 1 target=node-1 q_echo_silence=0.0000|nan ready_silence=0.0000|nan equiv=0|nan observed=5 recovery_rate=0.0000|nan avg_q_echo_latency=0.0000|nan avg_ready_latency=0.0000|nan
	observationRegex = regexp.MustCompile(`\[OBSERVATION\] (\S+) epoch (\d+) target=(\S+) q_echo_silence=([0-9.]+|nan) ready_silence=([0-9.]+|nan) equiv=(\d+|nan) observed=(\d+) recovery_rate=([0-9.]+|nan) avg_q_echo_latency=([0-9.]+|nan) avg_ready_latency=([0-9.]+|nan)`)

	// Strip ANSI escape codes
	ansiRegex = regexp.MustCompile(`\x1b\[[0-9;]*m`)

	// Extracts the timestamp prefix from docker log lines.
	// e.g. "2026-03-07T12:34:13.258881844Z"
	timestampRegex = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}\.\d+Z)\s`)
)

var logTemplate = template.Must(template.New("logs").Parse(
	`{{ range . }}== Process: {{ .NodeName }}, bid: {{ .BroadcastID }} ==
{{ if .SentSend }}  -- SEND phase --
    [SENT]
{{ range .SentSend }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ if or .RecvSend .SentEcho }}  -- ECHO phase --
{{ if .RecvSend }}    [RECV]
{{ range .RecvSend }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ if .SentEcho }}    [SENT]
{{ range .SentEcho }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ end -}}
{{ if or .RecvEcho .SentQEcho }}  -- Q-ECHO phase --
{{ if .RecvEcho }}    [RECV]
{{ range .RecvEcho }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ if .SentQEcho }}    [SENT]
{{ range .SentQEcho }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ end -}}
{{ if or .RecvQEcho .SentReady }}  -- READY phase --
{{ if .RecvQEcho }}    [RECV]
{{ range .RecvQEcho }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ if .SentReady }}    [SENT]
{{ range .SentReady }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ end -}}
{{ if or .RecvReady .Deliveries }}  -- DELIVERY --
{{ if .RecvReady }}    [RECV]
{{ range .RecvReady }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ range .Deliveries }}    [{{ .Timestamp }}] Delivered <{{ .Sender }}, "{{ .Message }}">
{{ end }}{{ end -}}
{{ if or .SentRecover .RecvRecover }}  -- RECOVER phase --
{{ if .SentRecover }}    [SENT]
{{ range .SentRecover }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ if .RecvRecover }}    [RECV]
{{ range .RecvRecover }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ end -}}
{{ if or .SentDelivered .RecvDelivered }}  -- DELIVERED phase --
{{ if .SentDelivered }}    [SENT]
{{ range .SentDelivered }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> to {{ .Peer }}
{{ end }}{{ end -}}
{{ if .RecvDelivered }}    [RECV]
{{ range .RecvDelivered }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
{{ end }}{{ end -}}
{{ end }}
{{ end }}`,
))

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

func parseLogs(rawLogs string, testID int, nodeName string) []broadcastGroup {
	// Strip the test-specific "tX-" prefix from node names so logs are uniform across runs.
	testPrefix := fmt.Sprintf("t%d-", testID)
	rawLogs = strings.ReplaceAll(rawLogs, testPrefix, "")

	lines := strings.Split(rawLogs, "\n")

	bidEntries := make(map[string][]logEntry)
	bidDeliveries := make(map[string][]deliveryEntry)
	var bidOrder []string
	seenBID := make(map[string]bool)

	for _, line := range lines {
		ts := extractTimestamp(line)
		clean := ansiRegex.ReplaceAllString(line, "")

		if m := msgRegex.FindStringSubmatch(clean); m != nil {
			dir := m[1]
			phase := m[2]
			// m[3] is the optional tag (e.g. "Q", "Q'", "Pi")
			msg := m[4]
			bid := m[5]
			peer := m[7]

			displayDir := "SENT"
			if dir == "RECV" {
				displayDir = "RECV"
			}

			if !seenBID[bid] {
				seenBID[bid] = true
				bidOrder = append(bidOrder, bid)
			}

			bidEntries[bid] = append(bidEntries[bid], logEntry{
				Timestamp:   ts,
				Direction:   displayDir,
				Phase:       phase,
				Peer:        peer,
				Message:     msg,
				BroadcastID: bid,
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
				Timestamp:   ts,
				Sender:      sender,
				Message:     msg,
				BroadcastID: bid,
			})
		}
	}

	filter := func(entries []logEntry, phase, dir string) []logEntry {
		var result []logEntry
		for _, e := range entries {
			if e.Phase == phase && e.Direction == dir {
				result = append(result, e)
			}
		}
		return result
	}

	var groups []broadcastGroup
	for _, bid := range bidOrder {
		entries := bidEntries[bid]
		groups = append(groups, broadcastGroup{
			NodeName:      nodeName,
			BroadcastID:   bid,
			SentSend:      filter(entries, "SEND", "SENT"),
			RecvSend:      filter(entries, "SEND", "RECV"),
			SentEcho:      filter(entries, "ECHO", "SENT"),
			RecvEcho:      filter(entries, "ECHO", "RECV"),
			SentQEcho:     filter(entries, "Q-ECHO", "SENT"),
			RecvQEcho:     filter(entries, "Q-ECHO", "RECV"),
			SentReady:     filter(entries, "READY", "SENT"),
			RecvReady:     filter(entries, "READY", "RECV"),
			SentRecover:   filter(entries, "RECOVER", "SENT"),
			RecvRecover:   filter(entries, "RECOVER", "RECV"),
			SentDelivered: filter(entries, "DELIVERED", "SENT"),
			RecvDelivered: filter(entries, "DELIVERED", "RECV"),
			Deliveries:    bidDeliveries[bid],
		})
	}

	return groups
}

func formatLogs(rawLogs string, testID int, nodeName string) string {
	groups := parseLogs(rawLogs, testID, nodeName)

	var buf bytes.Buffer
	if err := logTemplate.Execute(&buf, groups); err != nil {
		return fmt.Sprintf("ERROR rendering logs: %v", err)
	}
	return buf.String()
}

type latencyEntry struct {
	Process     string
	Epoch       int
	BroadcastID string
	LatencyMs   float64
	Timestamp   time.Time // docker log timestamp when [LATENCY] was printed (delivery time)
}

// parseLatencies extracts per-message [LATENCY] lines from raw docker logs.
func parseLatencies(rawLogs string, testID int) []latencyEntry {
	testPrefix := fmt.Sprintf("t%d-", testID)
	lines := strings.Split(rawLogs, "\n")
	var entries []latencyEntry
	for _, line := range lines {
		clean := ansiRegex.ReplaceAllString(line, "")
		clean = strings.ReplaceAll(clean, testPrefix, "")
		if m := latencyRegex.FindStringSubmatch(clean); m != nil {
			epoch, _ := strconv.Atoi(m[2])
			latency, _ := strconv.ParseFloat(m[4], 64)
			var ts time.Time
			if tsm := timestampRegex.FindStringSubmatch(line); tsm != nil {
				ts, _ = time.Parse(time.RFC3339Nano, tsm[1])
			}
			entries = append(entries, latencyEntry{
				Process:     m[1],
				Epoch:       epoch,
				BroadcastID: m[3],
				LatencyMs:   latency,
				Timestamp:   ts,
			})
		}
	}
	return entries
}

// saveLatencyCSVs writes one CSV file per epoch into the output directory.
// Each file is named latency_epoch_<N>.csv and contains columns:
// process,broadcast_id,latency_ms
// Rows are grouped by process (sorted), then by broadcast_id order within each process.
func saveLatencyCSVs(allEntries []latencyEntry, dir string, testID int) error {
	latencyDir := filepath.Join(dir, fmt.Sprintf("test_%d_latency", testID))
	if err := os.MkdirAll(latencyDir, 0755); err != nil {
		return err
	}

	// Group entries by epoch.
	byEpoch := make(map[int][]latencyEntry)
	for _, e := range allEntries {
		byEpoch[e.Epoch] = append(byEpoch[e.Epoch], e)
	}

	// Sort epoch keys.
	epochs := make([]int, 0, len(byEpoch))
	for ep := range byEpoch {
		epochs = append(epochs, ep)
	}
	sort.Ints(epochs)

	for _, ep := range epochs {
		entries := byEpoch[ep]
		// Sort by process name, then by broadcast_id for deterministic output.
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Process != entries[j].Process {
				return entries[i].Process < entries[j].Process
			}
			return entries[i].BroadcastID < entries[j].BroadcastID
		})

		csvPath := filepath.Join(latencyDir, fmt.Sprintf("latency_epoch_%d.csv", ep))
		f, err := os.Create(csvPath)
		if err != nil {
			return err
		}
		fmt.Fprintln(f, "process,broadcast_id,latency_ms")
		for _, e := range entries {
			fmt.Fprintf(f, "%s,%s,%.2f\n", e.Process, e.BroadcastID, e.LatencyMs)
		}
		f.Close()
	}
	return nil
}

// writeLatencySummary aggregates all per-bid latencies from the run into a
// single summary.csv with mean / p50 / p95 / p99 and achieved throughput
// (total deliveries divided by the span between the earliest and latest
// [LATENCY] log timestamps across all processes). It also reports the
// total number of messages sent across all processes (summed from
// allSendCounts) and the average sends per delivery.
func writeLatencySummary(allEntries []latencyEntry, dir string, testID int, targetThroughput int, n int, f_byzantine int, sendCounts []sendCountEntry) error {
	if len(allEntries) == 0 {
		return nil
	}
	latencyDir := filepath.Join(dir, fmt.Sprintf("test_%d_latency", testID))
	if err := os.MkdirAll(latencyDir, 0755); err != nil {
		return err
	}

	latencies := make([]float64, 0, len(allEntries))
	var sum float64
	var minT, maxT time.Time
	for _, e := range allEntries {
		latencies = append(latencies, e.LatencyMs)
		sum += e.LatencyMs
		if !e.Timestamp.IsZero() {
			if minT.IsZero() || e.Timestamp.Before(minT) {
				minT = e.Timestamp
			}
			if e.Timestamp.After(maxT) {
				maxT = e.Timestamp
			}
		}
	}
	sort.Float64s(latencies)
	mean := sum / float64(len(latencies))
	var variance float64
	for _, v := range latencies {
		d := v - mean
		variance += d * d
	}
	if len(latencies) > 1 {
		variance /= float64(len(latencies) - 1)
	}
	stdDev := math.Sqrt(variance)
	p := func(q float64) float64 {
		if len(latencies) == 0 {
			return 0
		}
		idx := int(q * float64(len(latencies)-1))
		return latencies[idx]
	}

	achieved := 0.0
	if !minT.IsZero() && !maxT.IsZero() && maxT.After(minT) && n > 0 {
		achieved = float64(len(latencies)) / maxT.Sub(minT).Seconds() / float64(n-f_byzantine)
	}

	totalSends := 0
	for _, s := range sendCounts {
		totalSends += s.Total
	}
	sendsPerDelivery := 0.0
	if len(latencies) > 0 {
		sendsPerDelivery = float64(totalSends) / float64(len(latencies))
	}

	csvPath := filepath.Join(latencyDir, "summary.csv")
	f, err := os.Create(csvPath)
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(f, "target_throughput,achieved_throughput,delivered_messages,mean_ms,std_ms,p50_ms,p95_ms,p99_ms,total_sends,sends_per_delivery")
	fmt.Fprintf(f, "%d,%.2f,%d,%.2f,%.2f,%.2f,%.2f,%.2f,%d,%.2f\n",
		targetThroughput, achieved, len(latencies)/(n-f_byzantine), mean, stdDev, p(0.50), p(0.95), p(0.99), totalSends, sendsPerDelivery)
	return nil
}

type sendCountEntry struct {
	Process     string
	BroadcastID string
	Send        int
	Echo        int
	QEcho       int
	Ready       int
	Recover     int
	Delivered   int
	Total       int
}

// parseSendCounts walks the raw docker logs of a single process and counts,
// per broadcast_id, how many messages this process *sent* (only [SEND]
// lines, not [RECV]) broken down by phase. The process name is taken from
// the caller because docker log lines do not carry it.
func parseSendCounts(rawLogs string, testID int, nodeName string) []sendCountEntry {
	testPrefix := fmt.Sprintf("t%d-", testID)
	rawLogs = strings.ReplaceAll(rawLogs, testPrefix, "")
	lines := strings.Split(rawLogs, "\n")

	type bucket struct {
		send, echo, qecho, ready, recover, delivered int
	}
	counts := make(map[string]*bucket)
	var bidOrder []string

	for _, line := range lines {
		clean := ansiRegex.ReplaceAllString(line, "")
		m := msgRegex.FindStringSubmatch(clean)
		if m == nil || m[1] != "SEND" {
			continue
		}
		phase := m[2]
		bid := m[5]
		b, ok := counts[bid]
		if !ok {
			b = &bucket{}
			counts[bid] = b
			bidOrder = append(bidOrder, bid)
		}
		switch phase {
		case "SEND":
			b.send++
		case "ECHO":
			b.echo++
		case "Q-ECHO":
			b.qecho++
		case "READY":
			b.ready++
		case "RECOVER":
			b.recover++
		case "DELIVERED":
			b.delivered++
		}
	}

	entries := make([]sendCountEntry, 0, len(bidOrder))
	for _, bid := range bidOrder {
		b := counts[bid]
		total := b.send + b.echo + b.qecho + b.ready + b.recover + b.delivered
		entries = append(entries, sendCountEntry{
			Process: nodeName, BroadcastID: bid,
			Send: b.send, Echo: b.echo, QEcho: b.qecho,
			Ready: b.ready, Recover: b.recover, Delivered: b.delivered,
			Total: total,
		})
	}
	return entries
}

// saveSendCountsCSV writes one row per (process, broadcast_id) with the
// per-phase send counts and the total. Sorted by process then broadcast_id
// for deterministic output.
func saveSendCountsCSV(allEntries []sendCountEntry, dir string, testID int) error {
	if len(allEntries) == 0 {
		return nil
	}
	sort.Slice(allEntries, func(i, j int) bool {
		if allEntries[i].Process != allEntries[j].Process {
			return allEntries[i].Process < allEntries[j].Process
		}
		return allEntries[i].BroadcastID < allEntries[j].BroadcastID
	})
	csvPath := filepath.Join(dir, fmt.Sprintf("test_%d_messages_per_bid.csv", testID))
	f, err := os.Create(csvPath)
	if err != nil {
		return err
	}
	defer f.Close()
	fmt.Fprintln(f, "process,broadcast_id,send,echo,q_echo,ready,recover,delivered,total")
	for _, e := range allEntries {
		fmt.Fprintf(f, "%s,%s,%d,%d,%d,%d,%d,%d,%d\n",
			e.Process, e.BroadcastID, e.Send, e.Echo, e.QEcho,
			e.Ready, e.Recover, e.Delivered, e.Total)
	}
	return nil
}

type observationEntry struct {
	Process             string
	Epoch               int
	Target              string
	QEchoSilenceRate    float64
	ReadySilenceRate    float64
	EquivocationCount   float64
	InstancesObserved   int
	RecoveryCorrelation float64
	AvgQEchoLatencyMs   float64
	AvgReadyLatencyMs   float64
}

func parseObservations(rawLogs string, testID int) []observationEntry {
	testPrefix := fmt.Sprintf("t%d-", testID)
	lines := strings.Split(rawLogs, "\n")
	var entries []observationEntry
	for _, line := range lines {
		clean := ansiRegex.ReplaceAllString(line, "")
		clean = strings.ReplaceAll(clean, testPrefix, "")
		if m := observationRegex.FindStringSubmatch(clean); m != nil {
			epoch, _ := strconv.Atoi(m[2])
			QEchoSil, _ := strconv.ParseFloat(m[4], 64)
			readySil, _ := strconv.ParseFloat(m[5], 64)
			equiv, _ := strconv.ParseFloat(m[6], 64)
			observed, _ := strconv.Atoi(m[7])
			recCorr, _ := strconv.ParseFloat(m[8], 64)
			avgQEchoLat, _ := strconv.ParseFloat(m[9], 64)
			avgReadyLat, _ := strconv.ParseFloat(m[10], 64)
			entries = append(entries, observationEntry{
				Process:             m[1],
				Epoch:               epoch,
				Target:              m[3],
				QEchoSilenceRate:    QEchoSil,
				ReadySilenceRate:    readySil,
				EquivocationCount:   equiv,
				InstancesObserved:   observed,
				RecoveryCorrelation: recCorr,
				AvgQEchoLatencyMs:   avgQEchoLat,
				AvgReadyLatencyMs:   avgReadyLat,
			})
		}
	}
	return entries
}

func saveObservationCSVs(allEntries []observationEntry, dir string, testID int) error {
	obsDir := filepath.Join(dir, fmt.Sprintf("test_%d_observations", testID))
	if err := os.MkdirAll(obsDir, 0755); err != nil {
		return err
	}

	byEpoch := make(map[int][]observationEntry)
	for _, e := range allEntries {
		byEpoch[e.Epoch] = append(byEpoch[e.Epoch], e)
	}

	epochs := make([]int, 0, len(byEpoch))
	for ep := range byEpoch {
		epochs = append(epochs, ep)
	}
	sort.Ints(epochs)

	for _, ep := range epochs {
		entries := byEpoch[ep]
		sort.Slice(entries, func(i, j int) bool {
			if entries[i].Process != entries[j].Process {
				return entries[i].Process < entries[j].Process
			}
			return entries[i].Target < entries[j].Target
		})

		csvPath := filepath.Join(obsDir, fmt.Sprintf("observations_epoch_%d.csv", ep))
		f, err := os.Create(csvPath)
		if err != nil {
			return err
		}
		fmt.Fprintln(f, "process,target,q_echo_silence_rate,ready_silence_rate,equivocation_count,instances_observed,recovery_rate,avg_q_echo_latency_ms,avg_ready_latency_ms")
		for _, e := range entries {
			fmt.Fprintf(f, "%s,%s,%.4f,%.4f,%g,%d,%.4f,%.4f,%.4f\n",
				e.Process, e.Target, e.QEchoSilenceRate,
				e.ReadySilenceRate, e.EquivocationCount, e.InstancesObserved,
				e.RecoveryCorrelation,
				e.AvgQEchoLatencyMs, e.AvgReadyLatencyMs)
		}
		f.Close()
	}
	return nil
}

func saveLogs(nodes []Node, outputDir, timestamp string, testID int, config *Config) error {
	dir := filepath.Join(outputDir, timestamp)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}

	rawDir := filepath.Join(dir, fmt.Sprintf("test_%d_raw", testID))
	if err := os.MkdirAll(rawDir, 0755); err != nil {
		return err
	}

	// Snapshot network stats first — collectNetworkStats requires running
	// containers (docker stats --no-stream).
	netStats, statsErr := collectNetworkStats(nodes)

	// Send SIGTERM via `docker stop` so each C++ binary's OptiBRB destructor
	// runs and flushes any in-memory observation epoch that never crossed
	// TRIGGER_CONSENSUS_THRESHOLD. Without this graceful step, docker cp would
	// snapshot a CSV that only has whatever the threshold-triggered flushes
	// wrote — which is "header only" for short tests or bootstrap epochs where
	// optimistic delivery fails. docker logs and docker cp both work on
	// stopped-but-not-removed containers, so the rest of saveLogs proceeds
	// against the post-shutdown filesystem.
	gracefulStopContainers(nodes, testID)

	filePath := filepath.Join(dir, fmt.Sprintf("test_%d.ans", testID))
	f, err := os.Create(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	var allLatencies []latencyEntry
	var allObservations []observationEntry
	var allSendCounts []sendCountEntry

	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()

		// Strip the "tX-" prefix from the node header as well.
		displayName := strings.TrimPrefix(node.Name, fmt.Sprintf("t%d-", testID))
		if err != nil {
			fmt.Fprintf(f, "ERROR: %v\n%s\n\n", err, out)
		} else {
			f.WriteString(formatLogs(string(out), testID, displayName))
			f.WriteString("\n")
		}

		// Save raw logs per process.
		rawPath := filepath.Join(rawDir, fmt.Sprintf("%s.log", displayName))
		if writeErr := os.WriteFile(rawPath, out, 0644); writeErr != nil {
			fmt.Printf("  [Test %d] warning: failed to save raw logs for %s: %v\n", testID, displayName, writeErr)
		}

		// Collect latency entries from this node's logs (skip Byzantine nodes).
		if node.ByzantineType == "none" {
			allLatencies = append(allLatencies, parseLatencies(string(out), testID)...)
		}

		// Collect observation entries from this node's logs.
		allObservations = append(allObservations, parseObservations(string(out), testID)...)

		// Collect per-bid send counts from this node's logs.
		allSendCounts = append(allSendCounts, parseSendCounts(string(out), testID, displayName)...)
	}

	// Write per-epoch latency CSV files.
	if len(allLatencies) > 0 {
		if err := saveLatencyCSVs(allLatencies, dir, testID); err != nil {
			fmt.Printf("  [Test %d] warning: failed to save latency CSVs: %v\n", testID, err)
		}
		if err := writeLatencySummary(allLatencies, dir, testID, config.TargetThroughput, config.NumberOfNodes, config.F, allSendCounts); err != nil {
			fmt.Printf("  [Test %d] warning: failed to save latency summary: %v\n", testID, err)
		}
	}

	// Write per-bid send count CSV.
	if err := saveSendCountsCSV(allSendCounts, dir, testID); err != nil {
		fmt.Printf("  [Test %d] warning: failed to save send count CSV: %v\n", testID, err)
	}

	// Write per-epoch observation CSV files.
	if len(allObservations) > 0 {
		if err := saveObservationCSVs(allObservations, dir, testID); err != nil {
			fmt.Printf("  [Test %d] warning: failed to save observation CSVs: %v\n", testID, err)
		}
	}

	// Collect and save Docker network stats (snapshot taken at top of saveLogs,
	// before graceful stop, so docker stats had a running container to query).
	if statsErr != nil {
		fmt.Printf("  [Test %d] warning: failed to collect network stats: %v\n", testID, statsErr)
	} else if err := saveNetStatsCSV(netStats, dir, testID); err != nil {
		fmt.Printf("  [Test %d] warning: failed to save network stats CSV: %v\n", testID, err)
	}

	// Extract per-process *_obs.csv files from each container. Containers are
	// already stopped by gracefulStopContainers above, so the destructor has
	// flushed any pending observation epochs to /app/<process>_obs.csv.
	extractObservationCSVs(nodes, dir, testID)

	return nil
}

// gracefulStopContainers sends SIGTERM to each container with a 15s grace
// period so the C++ binary's signal handler can call pec.stop(), unwind, run
// OptiBRB::~OptiBRB() (which flushes pending observation epochs), and let
// quill's CsvWriter destructor flush queued rows to disk. After this returns
// every container is stopped (or force-killed if it ignored SIGTERM), but the
// filesystem is preserved so docker logs / docker cp still work.
func gracefulStopContainers(nodes []Node, testID int) {
	type result struct {
		name string
		err  error
		out  []byte
	}
	results := make(chan result, len(nodes))
	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		go func(name string) {
			out, err := exec.Command("docker", "stop", "--time=15", name).CombinedOutput()
			results <- result{name: name, err: err, out: out}
		}(container)
	}
	for i := 0; i < len(nodes); i++ {
		r := <-results
		if r.err != nil {
			fmt.Printf("  [Test %d] note: docker stop %s failed: %v\n%s\n", testID, r.name, r.err, string(r.out))
		}
	}
}

// extractObservationCSVs runs `docker cp <container>:/app/<process>_obs.csv ...`
// for every node, copying each container's per-process observation CSV to
// runs/<timestamp>/test_<id>_observations_raw/<process>.csv on the host.
// Best-effort: failures (e.g. for non-OptiBRB modes that don't write the file)
// are logged but do not abort the run.
func extractObservationCSVs(nodes []Node, dir string, testID int) {
	obsRawDir := filepath.Join(dir, fmt.Sprintf("test_%d_observations_raw", testID))
	if err := os.MkdirAll(obsRawDir, 0755); err != nil {
		fmt.Printf("  [Test %d] warning: mkdir %s failed: %v\n", testID, obsRawDir, err)
		return
	}
	testPrefix := fmt.Sprintf("t%d-", testID)
	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		src := fmt.Sprintf("%s:/app/%s_obs.csv", container, node.Name)
		displayName := strings.TrimPrefix(node.Name, testPrefix)
		dst := filepath.Join(obsRawDir, fmt.Sprintf("%s.csv", displayName))
		if out, err := exec.Command("docker", "cp", src, dst).CombinedOutput(); err != nil {
			fmt.Printf("  [Test %d] note: docker cp %s failed (likely non-OptiBRB mode): %v\n%s\n", testID, src, err, string(out))
		}
	}
}

// saveNetStatsCSV writes per-container network I/O bytes to a CSV file,
// with a TOTAL row at the end summing all containers.
func saveNetStatsCSV(stats []NetStats, dir string, testID int) error {
	if len(stats) == 0 {
		return nil
	}
	latencyDir := filepath.Join(dir, fmt.Sprintf("test_%d_latency", testID))
	if err := os.MkdirAll(latencyDir, 0755); err != nil {
		return err
	}
	csvPath := filepath.Join(latencyDir, fmt.Sprintf("test_%d_netstats.csv", testID))
	f, err := os.Create(csvPath)
	if err != nil {
		return err
	}
	defer f.Close()

	fmt.Fprintln(f, "container,bytes_in,bytes_out,bytes_total")
	var totalIn, totalOut uint64
	for _, s := range stats {
		fmt.Fprintf(f, "%s,%d,%d,%d\n", s.ContainerName, s.BytesIn, s.BytesOut, s.BytesIn+s.BytesOut)
		totalIn += s.BytesIn
		totalOut += s.BytesOut
	}
	fmt.Fprintf(f, "TOTAL,%d,%d,%d\n", totalIn, totalOut, totalIn+totalOut)
	return nil
}
