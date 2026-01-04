To run the test:
1. cd test
2. go run .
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

To install the salticidae library, follow these steps - at least if you are running the project from an Apple Silicon:
1. cd salticidae
2. export CPATH="/opt/homebrew/include"
3. export LIBRARY_PATH="/opt/homebrew/lib"
4. cmake .
5. make
6. make install (you might need to sudo this command)
