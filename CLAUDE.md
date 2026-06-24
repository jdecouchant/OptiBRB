# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## WHY

Bracha's Byzantine Reliable Broadcast (BRB) has been the literature's go-to for implementing the reliable broadcast primitve within a byzantine environment. Bracha's protocol expects at most one third of processes to be byzantine (N >= 3f+1).

Brahca's protocol suffers from large message complexity as it has 2 all-to-all communication phases and then one more one to all comunication phase.

This has two downsides - high network usage and processes process usually messages that are not actually needed to BRB-deliver a payload.

We want to improve by reducing the number of messages aiming for a better throughput (higher number of messages brb-delivered per second).

## WHAT

We propose OptiBRB. This is an optimistic and adaptive BRB protocol. Unlike Bracha, it uses streamlined committees - for each phase of the protocol, each process sends messages only to the processes in the committee for the next phase (e.g., a protocol sends ECHO only to processes corresponding to the ECHO phase). The optimistic part comes from the fact that these committees have the smallest possible number of processes such that the committee for sending the next phase message is met (e.g., to send READY, ceil((n+f + 1) / 2) echoes. Thus, there are ceil((n+f + 1) / 2) processes in the ECHO committee). It implements a recovery protocol that will be activated if any of the selected processes is misbehaving. The adaptive part comes from the fact that processes record the behavior of the other processes and at the end of an epoch (e.g., after delivering K messages), the processes share and agree on the same set of observations which is then used by each process to derive the committee for the next epoch. In other words, we build a reputation system based on these observations with the goal that processes only select honest processes in the committees.

To further reduce the message complexity, the protocol adds a new phase, Q-ECHO, which sits between Bracha's ECHO and READY phases. This new phase comes with the downside of higher latency, but with lower message complexity when N is significantly larger than 3f+1.

## HOW

The code is structured in three main parts:
1. The client - it sends messages to the OptiBRB processes. It selects the committee for that message and passes it in the message payload. It's implementation is in src/client.h and src/client.cpp.
2. The OptiBRB process - it processes messages received from the cliets or other OptiBRB processes and follows the protocol to BRB deliver the messages. It's implementation is starting from src/main.cpp, goes through the src/handler.h and src/handler.cpp and then the actual OptiBRB is implemented in src/protocols/OptiBRB.h and src/protocols/OptiBRB.cpp.
3. The adaptive part - it takes the agreed upon observations, builds a reputation system for each process in OptiBRB and then generates the committee for each process for the next epoch. It's implementation is in learning/final_learning.py.

To run an experiment - you have to run this:
```
bash das5/build.sh
bash das5/submit.sh --n 13 --f 3 --byz-nodes 1,2,3 --byz-type silent --delay-ms 0 --time 00:15:00
```

The latter script will write you a message: `Submitted batch job <id>`. You can find information about this run in `das5_runs/<id>` (logs and other stuff). Use that for debugging. If you are told to investigate what happened for job <id>, you open `das5_runs/<id>` and start with the `<id>_optibrb.txt` file. It usually contains all the necessary data. Otherwise, you can check the reputation of each process under `das5_runs/<id>/learning/trust_scores.csv` or the observations agreed on in `das5_runs/<id>/learning/observations_<epoch>`.