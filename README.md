# Details
This section discusses some important aspects of this project.

## Byzantine behavior
The byzantine behavior consists of sending messages only to a subset of nodes (even not sending any messages at all). To ensure a deterministic evaluation, we define this subset as the first `m` nodes, where `m < n`, based on the ascending lexicographical order of their names.

While probabilistic approaches, where processes decide to send messages based on a fixed probability (e.g., `P = 0.5`), may touch a broader state space, they make reproducibility harder.

# Run the test

To run the test, follow these steps:
1. `cd test`
2. `go run .`
3. check the logs. It is expected to see:

```
Starting the protocol using docker-compose.generated.yml...
⏳ Timer started: Waiting 20 seconds for nodes to process messages...

🛑 Time's up. Stopping containers to verify logs...
🔍 Verifying logs...

--- Verification Details ---
[✔] node-0: Delivered the message.
[✔] node-1: Delivered the message.
[✔] node-2: Delivered the message.
[✔] node-3: Delivered the message.

✅ TEST PASSED: All nodes delivered the message.
🧹 Cleaning up containers...
```

# Installation

To install the salticidae library, follow these steps - at least if you are running the project from an Apple Silicon CPU:
1. cd salticidae
2. export CPATH="/opt/homebrew/include"
3. export LIBRARY_PATH="/opt/homebrew/lib"
4. cmake .
5. make
6. make install (you might need to sudo this command)
