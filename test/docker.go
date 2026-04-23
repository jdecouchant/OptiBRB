package main

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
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
}).Parse(`version: '3.8'
services:
{{- range $i, $node := .Nodes }}
  {{ $node.Name }}:
    build:
      context: ..
      dockerfile: docker/Dockerfile
    container_name: {{ $node.Name }}-1
    command: ./main {{ $node.Name }} {{ $.Mode }} {{ $node.ByzantineType }} {{ $node.IP }} {{ $node.Port }} {{ $.F }} {{ $.NumMessages }} {{ $.Committee }} {{ $.RunConsensus }} {{ $.BroadcastIntervalMs }}{{ with peers $.Nodes $i }} {{ . }}{{ end }}
    deploy:
      resources:
        limits:
          cpus: '0.5'
          memory: 400M
    cap_add:
      - NET_ADMIN
    networks:
      salt_net_t{{ $.TestID }}:
        ipv4_address: {{ $node.IP }}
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
	Mode                int
	F                   int
	NumMessages         int
	Committee           string
	RunConsensus        int
	TestID              int
	Subnet              string
	BroadcastIntervalMs int
}

func generateDockerCompose(nodes []Node, mode int, fileName, subnet string, testID int, config *Config) error {
	committeeStr := "none"
	if config.Committee != nil {
		parts := make([]string, len(config.Committee))
		for i, v := range config.Committee {
			parts[i] = fmt.Sprintf("%d", v)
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
	intervalMs := (1000*(config.NumberOfNodes-config.F) + config.TargetThroughput - 1) / config.TargetThroughput
	if intervalMs < 1 {
		intervalMs = 1
	}

	data := composeData{
		Nodes:               nodes,
		Mode:                mode,
		F:                   config.F,
		NumMessages:         config.NumberOfMessages,
		Committee:           committeeStr,
		RunConsensus:        runConsensus,
		TestID:              testID,
		Subnet:              subnet,
		BroadcastIntervalMs: intervalMs,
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
