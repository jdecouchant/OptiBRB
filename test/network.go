package main

import (
	"fmt"
	"os/exec"
	"sync"
)

func applyNetworkConditions(nodes []Node, network []*NetworkConfig) error {
	var (
		wg         sync.WaitGroup
		mu         sync.Mutex
		firstError error
	)

	for i, nc := range network {
		if nc == nil || nc.DelayMs == 0 {
			continue
		}
		i, nc := i, nc
		wg.Add(1)
		go func() {
			defer wg.Done()
			container := fmt.Sprintf("%s-1", nodes[i].Name)
			args := []string{"exec", container, "tc", "qdisc", "add", "dev", "eth0", "root", "netem",
				"delay", fmt.Sprintf("%dms", nc.DelayMs)}
			if nc.JitterMs > 0 {
				args = append(args, fmt.Sprintf("%dms", nc.JitterMs))
			}
			cmd := exec.Command("docker", args...)
			if out, err := cmd.CombinedOutput(); err != nil {
				err = fmt.Errorf("tc on %s failed: %w\n%s", container, err, out)
				mu.Lock()
				if firstError == nil {
					firstError = err
				}
				mu.Unlock()
			}
		}()
	}

	wg.Wait()
	return firstError
}
