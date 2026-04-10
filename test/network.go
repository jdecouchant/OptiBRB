package main

import (
	"fmt"
	"os/exec"
)

func applyNetworkConditions(nodes []Node, network []*NetworkConfig) error {
	for i, nc := range network {
		if nc == nil || nc.DelayMs == 0 {
			continue
		}
		container := fmt.Sprintf("%s-1", nodes[i].Name)
		args := []string{"exec", container, "tc", "qdisc", "add", "dev", "eth0", "root", "netem",
			"delay", fmt.Sprintf("%dms", nc.DelayMs)}
		if nc.JitterMs > 0 {
			args = append(args, fmt.Sprintf("%dms", nc.JitterMs))
		}
		cmd := exec.Command("docker", args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("tc on %s failed: %w\n%s", container, err, out)
		}
	}
	return nil
}
