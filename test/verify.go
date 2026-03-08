package main

import (
	"fmt"
	"os/exec"
	"strings"
)

// TODO: Improve the assertions. This function should be able to detect the following scenarios:
// 1. If at least one node delivered a message that was not initially broadcast.
// 2. If the sender is malicious, either all nodes commit or none do.
// 3. If only a subset of nodes delivered the message (i.e. all nodes should deliver the message or none do).
// 4. TBC

const attack_ = "ATTACK!"
const my_message_ = "My message."

func verifyLogs(nodes []Node, config *Config) (bool, string) {
	required := []string{
		"Message",
		"was delivered",
		"node-0",
	}

	m := make(map[string][]string)
	allNodesDelivered := true
	for _, node := range nodes {
		container := fmt.Sprintf("%s-1", node.Name)
		out, err := exec.Command("docker", "logs", "--timestamps", container).CombinedOutput()
		if err != nil {
			return false, fmt.Sprintf("Logs for %s could not be read. Error: %v\n", node.Name, err)
		}

		logs := string(out)
		lines := strings.Split(logs, "\n")
		matchedString := ""
		for _, line := range lines {
			foundAll := true
			for _, marker := range required {
				if !strings.Contains(line, marker) {
					foundAll = false
					break
				}
			}
			if foundAll {
				if strings.Contains(line, attack_) {
					matchedString = attack_
				} else if strings.Contains(line, my_message_) {
					matchedString = my_message_
				}
				m[node.Name] = append(m[node.Name], matchedString)
			}
		}
		if len(m[node.Name]) == 0 {
			allNodesDelivered = false
		}
	}

	// Check if any node delivered more than once
	var nodesThatDeliveredMoreThanOnce []string
	for k, v := range m {
		if len(v) > 1 {
			nodesThatDeliveredMoreThanOnce = append(nodesThatDeliveredMoreThanOnce, k)
		}
	}
	if len(nodesThatDeliveredMoreThanOnce) > 0 {
		return false, fmt.Sprintf("A subset of nodes delivered multiple times. The list: %v. This should be investigated.", nodesThatDeliveredMoreThanOnce)
	}

	// If not all nodes delivered, check if a subset did deliver or no node did.
	if !allNodesDelivered {
		var nodesThatDeliveredOnce []string
		for k, v := range m {
			if len(v) > 0 {
				nodesThatDeliveredOnce = append(nodesThatDeliveredOnce, k)
			}
		}
		if len(nodesThatDeliveredOnce) == 0 {
			// this is acceptable only if the sender was byzantine
			// (i.e. it only sent the SEND message to a subset of nodes,
			// not all of them).
			for _, byzIdx := range config.ByzantineNodes {
				// TODO: this assumes that only node-0 sent message(s).
				if byzIdx == 0 {
					return true, "No nodes delivered the message, but broadcaster was byzantine."
				}
			}
			return false, "No nodes delivered the message. This should be investigated."
		} else {
			return false, fmt.Sprintf("Only a subset of nodes delivered a message. The list: %v. This should be investigated.", nodesThatDeliveredOnce)
		}
	}

	// We know that all nodes delivered a single message.
	// We should check that all of them delivered the SAME message.
	deliveredMessage := ""
	for _, v := range m {
		if deliveredMessage == "" {
			deliveredMessage = v[0]
		} else if v[0] != deliveredMessage {
			return false, "All nodes delivered a message, but the message is different. Check the logs."
		}
	}
	return true, fmt.Sprintf("All nodes delivered the same message ('%s').", deliveredMessage)
}
