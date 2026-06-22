package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"text/template"
)

var composeTemplate = template.Must(template.New("compose").Funcs(template.FuncMap{
	"peers": func(nodes []Node, excludeIdx int) string {
		var parts []string
		for j, other := range nodes {
			if j != excludeIdx {
				parts = append(parts, fmt.Sprintf("%s,%s", other.Name, other.FullAddr))
			}
		}
		return strings.Join(parts, " ")
	},
	"peersAll": func(nodes []Node) string {
		var parts []string
		for _, other := range nodes {
			parts = append(parts, fmt.Sprintf("%s,%s", other.Name, other.FullAddr))
		}
		return strings.Join(parts, " ")
	},
	// numExclSelf returns len(nodes)-1, used to embed the num_replica_peers
	// count in the replica command so main.cpp can split replica vs client peers.
	"numExclSelf": func(nodes []Node) int { return len(nodes) - 1 },
}).Parse(`version: '3.8'
services:
{{- range $i, $node := .Nodes }}
  {{ $node.Name }}:
    build:
      context: ..
      dockerfile: docker/Dockerfile
    container_name: {{ $node.Name }}-1
    command: ./main {{ $node.Name }} {{ $.Mode }} {{ $node.ByzantineType }} {{ $node.IP }} {{ $node.Port }} {{ $.F }} {{ $.NumMessages }} {{ $.Committee }} {{ $.RunConsensus }} {{ $.BroadcastIntervalMs }} {{ $.TriggerThreshold }} {{ numExclSelf $.Nodes }}{{ with peers $.Nodes $i }} {{ . }}{{ end }}{{ with peersAll $.Clients }} {{ . }}{{ end }}
    deploy:
      resources:
        limits:
          cpus: '0.5'
          memory: 512M
    cap_add:
      - NET_ADMIN
    environment:
      - NETEM_DELAY_MS={{ $node.DelayMs }}
      - NETEM_JITTER_MS={{ $node.JitterMs }}
    networks:
      salt_net_t{{ $.TestID }}:
        ipv4_address: {{ $node.IP }}
{{- end }}
{{- range $i, $client := .Clients }}
  {{ $client.Name }}:
    build:
      context: ..
      dockerfile: docker/Dockerfile
    container_name: {{ $client.Name }}-1
    command: ./main {{ $client.Name }} 4 none {{ $client.IP }} {{ $client.Port }} {{ $.F }} {{ $.NumMessages }} {{ $.Committee }} 0 {{ $.BroadcastIntervalMs }} {{ $.TriggerThreshold }} {{ len $.Nodes }}{{ with peersAll $.Nodes }} {{ . }}{{ end }}
    deploy:
      resources:
        limits:
          cpus: '0.5'
          memory: 256M
    networks:
      salt_net_t{{ $.TestID }}:
        ipv4_address: {{ $client.IP }}
{{- end }}

networks:
  salt_net_t{{ .TestID }}:
    driver: bridge
    ipam:
      config:
        - subnet: {{ .Subnet }}
`))

type composeData struct {
	Nodes               []Node
	Clients             []Node
	Mode                int
	F                   int
	NumMessages         int
	Committee           string
	RunConsensus        int
	TestID              int
	Subnet              string
	BroadcastIntervalMs int
	TriggerThreshold    int
}

func generateDockerCompose(nodes []Node, clients []Node, mode int, fileName, subnet string, testID int, config *Config) error {
	committeeStr := "none"
	if config.Committee != nil {
		parts := make([]string, len(config.Committee))
		for i, v := range config.Committee {
			parts[i] = fmt.Sprintf("%b", v)
		}
		committeeStr = strings.Join(parts, ",")
	}

	runConsensus := 0
	if config.RunConsensus {
		runConsensus = 1
	}

	// broadcast_interval_ms = ceil(1000 * N / target_throughput).
	// Each of the N processes broadcasts at 1000/interval_ms msg/s, so the
	// aggregate cluster throughput ≈ target_throughput msg/s.
	intervalMs := (1000*config.NumberOfNodes + config.TargetThroughput - 1) / config.TargetThroughput
	if intervalMs < 1 {
		intervalMs = 1
	}

	// K = messages_per_client * number_of_nodes so each learning epoch fires
	// exactly once per run. Fall back to the compile-time default (10) if
	// NumberOfMessages is zero (shouldn't happen in practice).
	triggerThreshold := config.NumberOfMessages * config.NumberOfNodes
	if triggerThreshold <= 0 {
		triggerThreshold = 10
	}

	data := composeData{
		Nodes:               nodes,
		Clients:             clients,
		Mode:                mode,
		F:                   config.F,
		NumMessages:         config.NumberOfMessages,
		Committee:           committeeStr,
		RunConsensus:        runConsensus,
		TestID:              testID,
		Subnet:              subnet,
		BroadcastIntervalMs: intervalMs,
		TriggerThreshold:    triggerThreshold,
	}

	var buf bytes.Buffer
	if err := composeTemplate.Execute(&buf, data); err != nil {
		return fmt.Errorf("rendering compose template: %w", err)
	}

	return os.WriteFile(fileName, buf.Bytes(), 0644)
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

// NetStats holds the cumulative network I/O for a single container.
type NetStats struct {
	ContainerName string
	BytesIn       uint64
	BytesOut      uint64
}

// collectNetworkStats snapshots docker stats for all containers in the test.
// Containers must still be running when this is called.
func collectNetworkStats(nodes []Node) ([]NetStats, error) {
	args := []string{"stats", "--no-stream", "--format", "{{.Name}}\t{{.NetIO}}"}
	for _, n := range nodes {
		args = append(args, fmt.Sprintf("%s-1", n.Name))
	}
	out, err := exec.Command("docker", args...).Output()
	if err != nil {
		return nil, fmt.Errorf("docker stats: %w", err)
	}

	var stats []NetStats
	for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, "\t", 2)
		if len(parts) != 2 {
			continue
		}
		in, out, err := parseNetIO(parts[1])
		if err != nil {
			continue
		}
		stats = append(stats, NetStats{
			ContainerName: parts[0],
			BytesIn:       in,
			BytesOut:      out,
		})
	}
	return stats, nil
}

// parseNetIO parses a docker NetIO string like "1.23kB / 4.56MB" into bytes.
func parseNetIO(s string) (uint64, uint64, error) {
	parts := strings.SplitN(s, " / ", 2)
	if len(parts) != 2 {
		return 0, 0, fmt.Errorf("unexpected NetIO format: %q", s)
	}
	in, err := parseDockerSize(strings.TrimSpace(parts[0]))
	if err != nil {
		return 0, 0, err
	}
	out, err := parseDockerSize(strings.TrimSpace(parts[1]))
	if err != nil {
		return 0, 0, err
	}
	return in, out, nil
}

// parseDockerSize converts a Docker SI size string (e.g. "1.23kB", "4.56MB") to bytes.
func parseDockerSize(s string) (uint64, error) {
	units := []struct {
		suffix string
		factor float64
	}{
		{"GB", 1e9},
		{"MB", 1e6},
		{"kB", 1e3},
		{"B", 1},
	}
	for _, u := range units {
		if strings.HasSuffix(s, u.suffix) {
			numStr := strings.TrimSpace(strings.TrimSuffix(s, u.suffix))
			val, err := strconv.ParseFloat(numStr, 64)
			if err != nil {
				return 0, err
			}
			return uint64(val * u.factor), nil
		}
	}
	return 0, fmt.Errorf("unknown size unit: %q", s)
}
