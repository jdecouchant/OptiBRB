package main

import (
	"fmt"
	"os/exec"
	"sort"
	"strconv"
	"strings"
)

func verifyLogs(nodes []Node, config *Config) (bool, string) {
	var honestNodes []Node
	honestSet := make(map[string]bool)
	for _, node := range nodes {
		if node.ByzantineType == "none" {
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
		byzantineBroadcaster := !honestSet[broadcaster] && !strings.Contains(broadcaster, "client")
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
			// var deliveredMsg string
			// for _, msg := range deliveries[bid] {
			// 	deliveredMsg = msg
			// 	break
			// }
			// Don't log the positive cases.
			// report = append(report, fmt.Sprintf("    bid=%s: All honest processes BRB-delivered message %q", bid, deliveredMsg))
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

// verifyConsensus checks that all honest processes agreed on the same ordering
// of observations within each epoch.
func verifyConsensus(nodes []Node, config *Config) (bool, string) {
	var honestNodes []Node
	for _, node := range nodes {
		if node.ByzantineType == "none" {
			honestNodes = append(honestNodes, node)
		}
	}

	// epochOrders[epoch][nodeName] = ordered list of "message" strings
	type observation struct {
		Message string
		Hash    string
	}
	epochOrders := make(map[int]map[string][]observation)

	for _, node := range honestNodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()
		if err != nil {
			return false, fmt.Sprintf("could not read logs for %s: %v", node.Name, err)
		}
		clean := ansiRegex.ReplaceAllString(string(out), "")
		for _, line := range strings.Split(clean, "\n") {
			if m := consensusRegex.FindStringSubmatch(line); m != nil {
				epoch, _ := strconv.Atoi(m[1])
				msg := m[2]
				hash := m[3]
				if epochOrders[epoch] == nil {
					epochOrders[epoch] = make(map[string][]observation)
				}
				epochOrders[epoch][node.Name] = append(epochOrders[epoch][node.Name], observation{Message: msg, Hash: hash})
			}
		}
	}

	if len(epochOrders) == 0 {
		return true, "\n    [CONSENSUS] No consensus logs found."
	}

	var epochs []int
	for e := range epochOrders {
		epochs = append(epochs, e)
	}
	sort.Ints(epochs)

	var report []string
	failure := false

	for _, epoch := range epochs {
		nodeOrders := epochOrders[epoch]

		// Build a reference ordering from the first honest node that has entries.
		var refNode string
		var refOrder []observation
		for _, node := range honestNodes {
			if order, ok := nodeOrders[node.Name]; ok {
				refNode = node.Name
				refOrder = order
				break
			}
		}

		// Check which nodes participated and whether they agree.
		var missing []string
		var disagreeing []string
		for _, node := range honestNodes {
			order, ok := nodeOrders[node.Name]
			if !ok {
				missing = append(missing, node.Name)
				continue
			}
			if len(order) != len(refOrder) {
				disagreeing = append(disagreeing, fmt.Sprintf("%s (got %d observations, expected %d)", node.Name, len(order), len(refOrder)))
				continue
			}
			for i := range order {
				if order[i].Message != refOrder[i].Message {
					disagreeing = append(disagreeing, fmt.Sprintf("%s (differs at position %d: got %q, expected %q)", node.Name, i, order[i].Message, refOrder[i].Message))
					break
				}
			}
		}

		if len(disagreeing) == 0 && len(missing) == 0 {
			// Show the agreed-upon order.
			var msgs []string
			for _, obs := range refOrder {
				msgs = append(msgs, obs.Message)
			}
			report = append(report, fmt.Sprintf("    [CONSENSUS] Epoch %d: All honest processes agree on order (ref=%s): [%s]",
				epoch, refNode, strings.Join(msgs, ", ")))
		} else {
			failure = true
			if len(disagreeing) > 0 {
				report = append(report, fmt.Sprintf("    [CONSENSUS] Epoch %d: DISAGREEMENT: %s", epoch, strings.Join(disagreeing, "; ")))
			}
			if len(missing) > 0 {
				report = append(report, fmt.Sprintf("    [CONSENSUS] Epoch %d: Missing consensus from: %s", epoch, strings.Join(missing, ", ")))
			}
		}
	}

	summary := strings.Join(report, "\n")
	return !failure, fmt.Sprintf("\n%s", summary)
}
