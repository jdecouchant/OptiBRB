package main

import (
	"fmt"
	"os/exec"
	"sort"
	"strings"
)

func verifyLogs(nodes []Node, config *Config) (bool, string) {
	var honestNodes []Node
	honestSet := make(map[string]bool)
	for _, node := range nodes {
		if node.IsByzantine == 0 {
			honestNodes = append(honestNodes, node)
			honestSet[node.Name] = true
		}
	}

	// deliveries[bid][nodeName] = delivered message
	deliveries := make(map[string]map[string]string)
	// allBids tracks every broadcast ID seen in any protocol message.
	allBids := make(map[string]bool)

	for _, node := range honestNodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()
		if err != nil {
			return false, fmt.Sprintf("could not read logs for %s: %v", node.Name, err)
		}
		clean := ansiRegex.ReplaceAllString(string(out), "")
		for _, line := range strings.Split(clean, "\n") {
			// Collect bids from protocol messages (SEND, ECHO, READY, etc.)
			if m := msgRegex.FindStringSubmatch(line); m != nil {
				allBids[m[5]] = true
			}
			if m := deliveryRegex.FindStringSubmatch(line); m != nil {
				bid, msg := m[3], m[2]
				allBids[bid] = true
				if deliveries[bid] == nil {
					deliveries[bid] = make(map[string]string)
				}
				deliveries[bid][node.Name] = msg
			}
		}
	}

	// bid format is "nodeName:counter" — extract broadcaster from bid.
	broadcasterOf := func(bid string) string {
		i := strings.LastIndex(bid, ":")
		if i < 0 {
			return ""
		}
		return bid[:i]
	}

	var bids []string
	for bid := range allBids {
		bids = append(bids, bid)
	}
	sort.Strings(bids)

	var report []string
	failure := false

	for _, bid := range bids {
		broadcaster := broadcasterOf(bid)
		byzantineBroadcaster := !honestSet[broadcaster]
		delivered := len(deliveries[bid])
		total := len(honestNodes)

		var missing []string
		for _, node := range honestNodes {
			if _, ok := deliveries[bid][node.Name]; !ok {
				missing = append(missing, node.Name)
			}
		}

		switch {
		case delivered == total:
			report = append(report, fmt.Sprintf("    bid=%s: All honest processes BRB-delivered", bid))
		case delivered == 0:
			// Nobody delivered.
			if byzantineBroadcaster {
				report = append(report, fmt.Sprintf("    bid=%s: No process BRB-delivered. Broadcaster is Byzantine.", bid))
			} else {
				report = append(report, fmt.Sprintf("    bid=%s: No process BRB-delivered. To be investigated.", bid))
				failure = true
			}
		default:
			// Partial delivery.
			report = append(report, fmt.Sprintf("    bid=%s: Only %d/%d processes BRB-delivered. To be investigated.", bid, delivered, total))
			failure = true
		}
	}

	summary := strings.Join(report, "\n")
	return !failure, fmt.Sprintf("\n%s", summary)
}
