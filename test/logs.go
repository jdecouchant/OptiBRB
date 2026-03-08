package main

import (
	"bytes"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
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
	BroadcastID string
	SentSend    []logEntry
	RecvSend    []logEntry
	SentEcho    []logEntry
	RecvEcho    []logEntry
	SentReady   []logEntry
	RecvReady   []logEntry
	Deliveries  []deliveryEntry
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

var logTemplate = template.Must(template.New("logs").Parse(
	`{{ range . }}== Broadcast {{ .BroadcastID }} ==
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
{{ if or .RecvEcho .SentReady }}  -- READY phase --
{{ if .RecvEcho }}    [RECV]
{{ range .RecvEcho }}      [{{ .Timestamp }}] <{{ .Phase }}, "{{ .Message }}"> from {{ .Peer }}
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
{{ end }}{{ end }}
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

func parseLogs(rawLogs string, testID int) []broadcastGroup {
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
			msg := m[3]
			bid := m[4]
			peer := m[6]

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
			BroadcastID: bid,
			SentSend:    filter(entries, "SEND", "SENT"),
			RecvSend:    filter(entries, "SEND", "RECV"),
			SentEcho:    filter(entries, "ECHO", "SENT"),
			RecvEcho:    filter(entries, "ECHO", "RECV"),
			SentReady:   filter(entries, "READY", "SENT"),
			RecvReady:   filter(entries, "READY", "RECV"),
			Deliveries:  bidDeliveries[bid],
		})
	}

	return groups
}

func formatLogs(rawLogs string, testID int) string {
	groups := parseLogs(rawLogs, testID)

	var buf bytes.Buffer
	if err := logTemplate.Execute(&buf, groups); err != nil {
		return fmt.Sprintf("ERROR rendering logs: %v", err)
	}
	return buf.String()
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
