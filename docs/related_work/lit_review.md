# Literature Search Report — OptiBRB Related Work

Produced with the ARS `academic-paper lit-review` mode (intake → literature_strategist).
All bibliographic entries below were verified against publisher pages / DOIs / arXiv via
web search on 2026-07-05. BibTeX entries are in `related_work.bib` (keys match the ones
already used in the comparison table, e.g. `bracha1987asynchronous`).

## Paper Configuration Record (assumed defaults)

| Field | Value |
|---|---|
| Paper type | Systems/conference paper (related-work section, not a standalone survey) |
| Discipline | CS — distributed computing / dependable systems |
| RQ served | (1) BRB with lower message complexity via optimistic streamlined committees + recovery; (2) observation-driven reputation that steers committee selection per epoch |
| Citation format | Numeric (BibTeX/LaTeX), IEEE-style |
| Language | English |
| Domain evidence profile | `cs_ml` (archival preprints and proceedings admissible; relevance/methodology gates unchanged) |

## Search Strategy

- **Databases / engines**: ACM DL, arXiv, DROPS (LIPIcs: DISC/OPODIS/PODC), IEEE/Computer Journal via publisher pages, Springer (FC/CRYPTO), Semantic Scholar & dblp for metadata confirmation — all reached through general web search.
- **Core search strings** (Layer 1, Boolean-style): `("byzantine reliable broadcast") AND (message complexity | communication complexity | optimistic | committee | sampling | witness)`; `("reputation" | "leader reputation" | "accountability") AND ("BFT" | "byzantine fault tolerance" | "state machine replication")`; plus targeted author/title queries for the seven protocols in the existing comparison table.
- **Layer 2/3 (citation chaining / forward tracking)**: from Bracha (1987) forward to erasure-coded BRB (Cachin–Tessaro, ADD, Balanced BRB, Locher) and good-case-latency work (Abraham et al., Shrestha et al.); from PeerReview forward to reputation-driven leader selection (Carousel, Shoal, AWARE).
- **Date range**: no lower bound (seminal works included); emphasis on 2019–2026 for the state of the art.
- **Inclusion**: peer-reviewed proceedings/journals or archival preprints (cs_ml profile), directly relevant to (a) BRB message/communication complexity, latency, committees, or (b) behavior observation, reputation, adaptive selection in Byzantine settings. **Exclusion**: blockchain-application papers without a protocol contribution, synchronous-only broadcast work, and generic trust-management surveys.

## Coverage Distribution Advisory

DISTRIBUTIONAL_SKEW_ADVISORY:
- Dimension: methodological distribution
- Concentration: protocol design + proof papers ≈ 21/29 (72%)
- Advisory: expected for a systems related-work section; the remaining sources are deliberately drawn from ML/reputation methods (Beta reputation, Thompson sampling, XGBoost, concept drift, robust aggregation) to cover the paper's second contribution. No expansion needed; scope is user-requested.

No other dimension (time, geography, venue family) reaches the 70% threshold.

## Screening Results

- Initial hits scanned (19 queries): ≈ 95 unique results
- After title/abstract screening: 41
- After full-text/abstract assessment + citation verification: **29 included sources**

---

## Annotated Bibliography

### Theme 1 — Quorum-based BRB and its message/communication cost

**Bracha (1987). Asynchronous Byzantine agreement protocols.** *Information and Computation* 75(2):130–143.
- **Key findings**: Defines the double-echo reliable broadcast: SEND, all-to-all ECHO (quorum ⌈(n+f+1)/2⌉), all-to-all READY (2f+1 to deliver, f+1 amplification). Signature-free, f < n/3, 3 good-case steps, Θ(n²) messages.
- **Relevance**: The baseline OptiBRB streamlines. Every OptiBRB phase (ECHO/Q-ECHO/READY quorums, READY amplification, delivery rule) is a committee-restricted counterpart of a Bracha phase.
- **Quality/Use**: Seminal (must-cite). Related work §opening; also Background.

**Cachin, Kursawe, Petzold, Shoup (2001). Secure and efficient asynchronous broadcast protocols.** CRYPTO 2001, LNCS 2139, 524–541.
- **Key findings**: Formal cryptographic treatment of reliable/atomic broadcast; hash- and signature-based variants reduce bit complexity relative to plain Bracha.
- **Relevance**: Representative of the *cryptographic* route to cheaper BRB; OptiBRB stays signature-free and instead cuts the number of messages.
- **Quality/Use**: High. Related work §1 (one sentence contrast).

**Cachin, Tessaro (2005). Asynchronous verifiable information dispersal.** SRDS 2005, 191–202.
- **Key findings**: AVID: erasure-code the payload, disperse fragments; yields reliable broadcast with an order-of-magnitude better communication for large messages.
- **Relevance**: Founder of the erasure-coding line that reduces *bits*, orthogonal to OptiBRB, which reduces *messages* (per-message processing cost and network packets).
- **Quality/Use**: High. Related work §1.

**Imbs, Raynal (2016). Trading off t-resilience for efficiency in asynchronous Byzantine reliable broadcast.** *Parallel Processing Letters* 26(4).
- **Key findings**: 2-step, (n²−1)-message signature-free BRB at the price of resilience f < n/5.
- **Relevance**: Shows the classic trade-off axis (resilience vs. steps/messages). OptiBRB keeps f < n/3 and instead trades an extra phase (Q-ECHO) plus optimism for fewer messages.
- **Quality/Use**: High. Already in comparison table.

**Bonomi, Decouchant, Farina, Rahli, Tixeuil (2021). Practical Byzantine reliable broadcast on partially connected networks.** ICDCS 2021.
- **Key findings**: Optimizes Bracha (and Bracha–Dolev composition) with layer-specific/cross-layer message-suppression rules (the MBD variants), −25% information transmitted, −50% latency.
- **Relevance**: Closest deterministic "prune Bracha's redundant messages" work; OptiBRB goes further by not sending phase messages outside the next phase's committee at all.
- **Quality/Use**: High. Already in comparison table (MBD.11).

**Das, Xiang, Ren (2021). Asynchronous data dissemination and its applications.** CCS 2021, 2705–2721.
- **Key findings**: ADD primitive; signature-free, hash-free BRB extension with O(n|M| + n²) communication, best-paper runner-up.
- **Relevance**: State of the art in communication-optimal deterministic BRB for long messages; complements the message-count focus of OptiBRB.
- **Quality/Use**: High. Related work §1.

**Alhaddad, Das, Duan, Ren, Varia, Xiang, Zhang (2022). Balanced Byzantine reliable broadcast with near-optimal communication and improved computation.** PODC 2022, 399–417.
- **Key findings**: Balanced BRB — every node, including the broadcaster, sends O(|M| + n log n) bits; variants under none/hash/threshold-signature assumptions (EFBRB/CCBRB/SigBRB).
- **Relevance**: Communication *balance* across nodes; OptiBRB's committee rotation across epochs pursues load distribution in time rather than within one instance.
- **Quality/Use**: High. Already in comparison table.

**Locher (2024). Byzantine reliable broadcast with low communication and time complexity.** OPODIS 2024, LIPIcs 324.
- **Key findings**: Overhead factor 2 with 3 steps under an honest sender; optimal 2 steps absent equivocation.
- **Relevance**: Recent evidence that the community optimizes for the failure-free path — same optimism OptiBRB exploits, but Locher optimizes bits/steps, not the number of message exchanges.
- **Quality/Use**: High (single-author, rigorous). Related work §1 or §2.

### Theme 2 — Optimistic protocols and good-case latency

**Abraham, Nayak, Ren, Xiang (2021). Good-case latency of Byzantine broadcast: a complete categorization.** PODC 2021, 331–341.
- **Key findings**: Tight bounds on latency when the broadcaster is honest; formalizes "good-case" as a first-class metric.
- **Relevance**: Gives the vocabulary (good-case/bad-case) used in the OptiBRB comparison table and justifies designing for the optimistic path.
- **Quality/Use**: High. Related work §2.

**Shrestha, Yu, Kate, Losa, Nayak, Wang (2025). Optimistic, signature-free reliable broadcast and its applications.** CCS 2025 (DOI 10.1145/3719027.3765220).
- **Key findings**: Signature-free RBC that terminates in 2 steps when all parties behave and are timely, 3–4 otherwise; f < n/3 preserved; applied to AVSS and the Sailfish++ consensus.
- **Relevance**: The nearest *optimistic* relative: optimism buys latency but message complexity stays Θ(n²) (3N²−2N−1 in your table). OptiBRB's optimism instead buys message reduction via minimal committees, at the cost of one extra step.
- **Quality/Use**: High. Already in comparison table; key contrast in §2.

### Theme 3 — Committee-, sample-, and witness-based scaling (probabilistic guarantees)

**Guerraoui, Kuznetsov, Monti, Pavlovic, Seredinschi (2019). Scalable Byzantine reliable broadcast.** DISC 2019, LIPIcs 146, 22:1–22:16.
- **Key findings**: Murmur/Sieve/Contagion replace quorums with random samples of size O(log n); per-node communication logarithmic; all BRB properties hold except with probability ε.
- **Relevance**: The canonical "shrink the recipient set" BRB. Differences: static randomness vs. OptiBRB's behavior-driven committee choice, and probabilistic vs. deterministic guarantees (OptiBRB restores determinism through its recovery path).
- **Quality/Use**: High. Already in comparison table.

**Anikina, Bezerra, Kuznetsov, Schiff, Schmid (2023/2024). Dynamic probabilistic reliable broadcast.** OPODIS 2024, LIPIcs 31; arXiv:2306.04221.
- **Key findings**: Message validation by a small witness set; O(n log n) optimistic message complexity with O(n²) fallback; probabilistic guarantees; supports dynamic membership.
- **Relevance**: Structurally the closest ancestor to OptiBRB's optimistic/recovery split (cheap common path + expensive fallback), but witnesses are chosen via randomness and guarantees are probabilistic; no reputation feedback loop.
- **Quality/Use**: High. Already in comparison table — note it has now appeared at OPODIS 2024, so cite the LIPIcs version rather than only arXiv.

**Avelãs, Heydari, Alchieri, Distler, Bessani (2024). Probabilistic Byzantine fault tolerance.** PODC 2024.
- **Key findings**: ProBFT: leader-based consensus with O(n√n) messages using probabilistic quorums + VRFs; safety/liveness w.h.p.
- **Relevance**: Shows the sampling idea migrating from broadcast to consensus; same guarantee relaxation OptiBRB avoids.
- **Quality/Use**: High. Related work §3 (brief).

**Gilad, Hemo, Micali, Vlachos, Zeldovich (2017). Algorand: scaling Byzantine agreements for cryptocurrencies.** SOSP 2017, 51–68.
- **Key findings**: Cryptographic sortition via VRFs privately selects per-step committees; committee members are replaceable every step.
- **Relevance**: The best-known committee-selection mechanism; selection is *uniform at random* (stake-weighted), deliberately ignoring observed behavior — exactly the dimension OptiBRB's reputation system adds.
- **Quality/Use**: High. Related work §3.

**Zamani, Movahedi, Raykova (2018). RapidChain: scaling blockchain via full sharding.** CCS 2018, 931–948.
- **Key findings**: Sharding into committees with periodic reconfiguration (Cuckoo rule) to keep each committee honest-majority.
- **Relevance**: Epoch-based committee reconfiguration precedent; reconfiguration is randomness-driven for security, not performance-driven.
- **Quality/Use**: High. Related work §3 (brief).

**Guerraoui, Komatovic, Kuznetsov, Pignolet, Seredinschi, Tonkikh (2020). Dynamic Byzantine reliable broadcast.** OPODIS 2020, LIPIcs 184, 23:1–23:18.
- **Key findings**: First BRB specification allowing processes to join/leave asynchronously (DBRB).
- **Relevance**: "Dynamic" in the membership sense; distinguishes OptiBRB's *adaptive* sense (fixed membership, changing committees). Useful to disambiguate terminology.
- **Quality/Use**: Medium-high. Related work §3, one sentence.

### Theme 4 — Accountability, fault detection, and behavior observation

**Haeberlen, Kouznetsov, Druschel (2007). PeerReview: practical accountability for distributed systems.** SOSP 2007, 175–188.
- **Key findings**: Tamper-evident signed logs + witness auditing make Byzantine faults (whose effects a correct node observes) eventually detectable and irrefutably attributable; correct nodes can always defend themselves.
- **Relevance**: The classical machinery for turning misbehavior into evidence. OptiBRB's per-phase expected/actual observations are a lightweight, signature-free analogue whose output feeds committee selection instead of exposure/eviction; unlike PeerReview, OptiBRB tolerates *lying observers* via 2f+1 evidence thresholds and f-trimmed aggregation.
- **Quality/Use**: Seminal. Related work §4 anchor.

**Kihlstrom, Moser, Melliar-Smith (2003). Byzantine fault detectors for solving consensus.** *The Computer Journal* 46(1):16–35.
- **Key findings**: Extends unreliable failure detectors to Byzantine faults (detectable omission/commission classes; muteness).
- **Relevance**: Theoretical foundation for "observing" Byzantine behavior at all; OptiBRB's observations (missing expected phase messages, wrong content, equivocation) map onto omission/commission fault classes.
- **Quality/Use**: High. Related work §4.

### Theme 5 — Reputation- and measurement-driven selection in BFT/blockchain

**Cohen, Gelashvili, Kokoris-Kogias, Li, Malkhi, Sonnino, Spiegelman (2022). Be aware of your leaders.** FC 2022, 279–295.
- **Key findings**: Carousel: leader-rotation that uses signed votes in the committed chain prefix as a free reputation signal to skip crashed/slow leaders; big latency/throughput wins under faults.
- **Relevance**: Reputation used *inside* a BFT protocol from protocol-endogenous observations — same philosophy as OptiBRB, but confined to choosing 1 leader rather than entire per-phase committees, and no explicit reputation state across epochs.
- **Quality/Use**: High. Related work §5 anchor.

**Spiegelman, Arun, Gelashvili, Li (2024). Shoal: improving DAG-BFT latency and robustness.** FC 2024.
- **Key findings**: Leader-reputation + pipelining framework for DAG-BFT (Bullshark); removes timeouts in practice; up to 80% latency reduction under failures.
- **Relevance**: Demonstrates reputation-driven selection is production-relevant (Aptos); again leader-only, DAG-consensus-specific.
- **Quality/Use**: High. Related work §5.

**Berger, Reiser, Sousa, Bessani (2022). AWARE: adaptive wide-area replication for fast and resilient Byzantine consensus.** IEEE TDSC 19(3):1605–1620.
- **Key findings**: Self-monitoring of link latencies drives dynamic voting-weight tuning and leader placement in WAN BFT.
- **Relevance**: Measurement-driven *adaptivity* of a BFT protocol's configuration; adapts weights/leader for latency, whereas OptiBRB adapts communication topology (committees) for message load and Byzantine exclusion.
- **Quality/Use**: High. Related work §5.

**Yu, Kozhaya, Decouchant, Esteves-Verissimo (2019). RepuCoin: your reputation is your power.** IEEE Trans. Computers 68(8):1225–1237.
- **Key findings**: Integrated (time-accumulated) reputation as voting power; resists flash 51% attacks.
- **Relevance**: Reputation as a first-class security resource in a Byzantine setting; blockchain-level, not broadcast-level.
- **Quality/Use**: High. Related work §5 (brief).

**Bahsoun, Guerraoui, Shoker (2015). Making BFT protocols really adaptive.** IPDPS 2015.
- **Key findings**: ADAPT switches among whole BFT protocols at runtime using machine learning over workload/environment signals.
- **Relevance**: Early ML-in-BFT precedent; adaptation granularity is the whole protocol, versus OptiBRB's per-epoch, per-process committee granularity.
- **Quality/Use**: Medium-high. Related work §5 (brief).

### Theme 6 — Methods: reputation models, bandits, robust aggregation, drift

**Jøsang, Ismail (2002). The beta reputation system.** 15th Bled Electronic Commerce Conference, 41–55.
- **Key findings**: Beta-distribution (α/β) evidence accumulation for reputation with natural uncertainty and forgetting factors.
- **Relevance**: OptiBRB's per-target α/β accumulators with LAMBDA_DECAY / LAMBDA_IDLE are exactly a decayed beta reputation; must-cite for the model.
- **Quality/Use**: Seminal for reputation. Related work §5/§6.

**Kamvar, Schlosser, Garcia-Molina (2003). The EigenTrust algorithm for reputation management in P2P networks.** WWW 2003, 640–651.
- **Key findings**: Global trust via power iteration over local trust, weighting reports by the reporter's own reputation.
- **Relevance**: Precedent for discounting untrustworthy *observers* — OptiBRB instead uses f-trimming + previous-reputation weighting in `aggregateScoresForTarget`.
- **Quality/Use**: Seminal. Related work §6 (brief).

**Russo, Van Roy, Kazerouni, Osband, Wen (2018). A tutorial on Thompson sampling.** *Foundations and Trends in Machine Learning* 11(1):1–96.
- **Key findings**: Bayesian exploration/exploitation by sampling from the posterior; Bernoulli-bandit case uses Beta posteriors.
- **Relevance**: OptiBRB samples θ ~ Beta(α, β) per committee draw — literal Thompson sampling over processes; cite when describing committee generation.
- **Quality/Use**: High (standard reference). Design section + related work §6.

**Yin, Chen, Ramchandran, Bartlett (2018). Byzantine-robust distributed learning: towards optimal statistical rates.** ICML 2018, PMLR 80:5636–5645.
- **Key findings**: Coordinate-wise median and trimmed mean give order-optimal robustness against Byzantine workers.
- **Relevance**: Statistical backing for OptiBRB's f-trimmed median aggregation of per-observer scores/latency references under up to f lying observers.
- **Quality/Use**: High. Related work §6.

**Gama, Žliobaitė, Bifet, Pechenizkiy, Bouchachia (2014). A survey on concept drift adaptation.** *ACM Computing Surveys* 46(4), art. 44.
- **Key findings**: Taxonomy of drift detection and window-management strategies for evolving data.
- **Relevance**: Grounds the drift-detection / effective-window logic in the learning pipeline (processes changing behavior across epochs, e.g. runtime Byzantine-type switches).
- **Quality/Use**: High. Related work §6 (brief) or Design.

**Chen, Guestrin (2016). XGBoost: a scalable tree boosting system.** KDD 2016, 785–794.
- **Key findings**: Gradient-boosted trees system; standard regressor.
- **Relevance**: Used for the (optional) per-process latency performance model; method citation only.
- **Quality/Use**: High. Implementation/Design section, not related work.

---

## Literature Matrix

Themes: **T1** message/communication cost · **T2** optimistic/good-case · **T3** committees/sampling · **T4** accountability/observation · **T5** reputation/adaptive selection · **T6** learning methods. (main = primary theme, x = touches)

| Source | T1 | T2 | T3 | T4 | T5 | T6 | Guarantees | Quality |
|---|---|---|---|---|---|---|---|---|
| bracha1987asynchronous | main | | | | | | Det. | High (seminal) |
| cachin2001secure | main | | | | | | Det. (crypto) | High |
| cachin2005asynchronous | main | | | | | | Det. | High |
| imbs2016trading | main | x | | | | | Det. | High |
| bonomi2021practical | main | | | | | | Det. | High |
| das2021asynchronous | main | | | | | | Det. | High |
| alhaddad2022balanced | main | | | | | | Det. | High |
| locher2024byzantine | main | x | | | | | Det. | High |
| abraham2021goodcase | | main | | | | | bounds | High |
| shrestha2025optimistic | x | main | | | | | Det. | High |
| guerraoui2019scalable | x | | main | | | | Prob. | High |
| anikina2023dynamic | x | x | main | | | | Prob. | High |
| avelas2024probabilistic | | | main | | | | Prob. | High |
| gilad2017algorand | | | main | | x | | Prob. | High |
| zamani2018rapidchain | | | main | | | | Prob. | High |
| guerraoui2020dynamic | | | main | | | | Det. | Med-High |
| haeberlen2007peerreview | | | | main | x | | — | High (seminal) |
| kihlstrom2003byzantine | | | | main | | | — | High |
| cohen2022beaware | | x | | x | main | | Det. | High |
| spiegelman2024shoal | | x | | | main | | Det. | High |
| berger2022aware | | | | x | main | | Det. | High |
| yu2019repucoin | | | | | main | | Prob. | High |
| bahsoun2015making | | | | | main | x | Det. | Med-High |
| josang2002beta | | | | | x | main | — | High (seminal) |
| kamvar2003eigentrust | | | | x | | main | — | High (seminal) |
| russo2018tutorial | | | | | | main | — | High |
| yin2018byzantine | | | | x | | main | — | High |
| gama2014survey | | | | | | main | — | High |
| chen2016xgboost | | | | | | main | — | High |

## Identified Gaps (→ OptiBRB's positioning)

1. **Deterministic guarantees + sub-all-to-all optimistic messaging, signature-free.** Everything that shrinks the recipient set today (Contagion, witness-based DPRB, ProBFT, Algorand committees) pays with probabilistic guarantees and/or signatures/VRFs. Deterministic message-count reductions (Imbs–Raynal, MBD) either lose resilience or keep the all-to-all pattern. No prior signature-free BRB keeps f < n/3 determinism while sending optimistic-phase messages only to minimal committees, backed by a deterministic recovery path.
2. **Committee selection is behavior-blind.** Sortition/sharding selects committees uniformly (or stake-weighted) at random precisely to *avoid* bias; reputation-aware selection exists only for single leaders (Carousel, Shoal). No BRB selects entire per-phase committees from accumulated behavioral evidence.
3. **No closed observation → agreement → selection loop for broadcast.** PeerReview-style accountability produces evidence but feeds eviction/human action; AWARE adapts weights from self-measurements without a Byzantine-robust cross-validation of observations. Aggregating per-observer evidence robustly (f-trimmed medians, reputation-weighted observers) and feeding it back into next-epoch committees is unexplored for BRB.
4. **Latency/omission observations under lying observers.** Robust-aggregation theory (median/trimmed mean) exists for distributed learning, but its use to sanitize *protocol telemetry* produced partly by Byzantine observers is new territory.
5. **Empirical throughput evidence.** The probabilistic-scaling line evaluates mostly analytically or by simulation; deterministic BRB papers rarely report sustained throughput under active attack across epochs. A DAS-cluster evaluation with runtime-switching adversaries fills an evaluation gap.

## Recommended Related-Work Structure

Two subsections mirroring the two contributions, each ending with a positioning paragraph:

**§A. Byzantine reliable broadcast and its cost** — flow: Bracha baseline → deterministic message-reduction (Imbs–Raynal trade-off; Bonomi et al. pruning) → communication-oriented line for long messages (CKPS01, AVID, ADD, Balanced BRB, Locher) → optimistic/good-case latency (Abraham et al., Shrestha et al.) → probabilistic committee/sample-based scaling (Guerraoui et al.; Anikina et al.; ProBFT; one sentence on Algorand/RapidChain committees and DBRB for the "dynamic membership" disambiguation). Position OptiBRB: deterministic, signature-free, f < n/3, optimistic minimal committees + Q-ECHO phase + recovery; keep the comparison table here.

**§B. Adaptive and reputation-driven Byzantine protocols** — flow: observing misbehavior (Kihlstrom fault classes; PeerReview accountability) → reputation models (beta reputation; EigenTrust observer-weighting) → reputation/measurement-driven selection in BFT (Carousel, Shoal leaders; AWARE weights; RepuCoin power; ADAPT protocol switching) → methods OptiBRB composes (Thompson sampling for exploration/exploitation; trimmed-median robust aggregation; drift-aware windows). Position OptiBRB: first to close the loop for BRB — protocol-endogenous per-phase observations, Byzantine-robust aggregation, per-epoch committee synthesis.

### Recommended Sources by Paper Section

| Section | Key sources |
|---|---|
| Introduction | bracha1987asynchronous, guerraoui2019scalable, gilad2017algorand |
| Related work §A | bracha1987asynchronous, cachin2001secure, cachin2005asynchronous, imbs2016trading, bonomi2021practical, das2021asynchronous, alhaddad2022balanced, locher2024byzantine, abraham2021goodcase, shrestha2025optimistic, guerraoui2019scalable, anikina2023dynamic, avelas2024probabilistic, gilad2017algorand, zamani2018rapidchain, guerraoui2020dynamic |
| Related work §B | kihlstrom2003byzantine, haeberlen2007peerreview, josang2002beta, kamvar2003eigentrust, cohen2022beaware, spiegelman2024shoal, berger2022aware, yu2019repucoin, bahsoun2015making, russo2018tutorial, yin2018byzantine, gama2014survey |
| Design (learning) | josang2002beta, russo2018tutorial, yin2018byzantine, gama2014survey, chen2016xgboost |
| Evaluation | shrestha2025optimistic, guerraoui2019scalable (baselines/metrics framing) |

---

## Addendum (2026-07-05): user-corpus screening for §B

The author supplied a Zotero corpus (38 entries) plus arXiv:2606.16740. Screened with the same
inclusion criteria as the original review; every entry has a verdict below (no silent skips).
§B of `related_work_section.tex` was rewritten accordingly, and 19 verified entries were added
to `related_work.bib`.

PRE-SCREENED FROM USER CORPUS:
- Adapter: zotero-export (implicit; obtained_via not declared)
- Snapshot date: unspecified (entry `urldate` fields span 2026-02-18 – 2026-06-11)
- Total entries scanned: 39 (38 Zotero + 1 arXiv link)
- Pre-screening result: Included 23 (19 new + 4 already in bibliography), Excluded 13, Duplicates 3

### Included — new, load-bearing (full annotations)

**Chotkan, Nasrulin, Pouwelse, Decouchant (2026). Robust and automated reconfiguration of Byzantine wide-area replication.** DSN 2026 (verified; the arXiv link the author supplied).
- **Key findings**: "Beware" framework: replicas monitor link latencies, filter *falsified latency reports* with robust statistics, and recompute weight distributions/leader placement automatically; shows Byzantine nodes can exploit naive measurement-driven reconfiguration.
- **Relevance**: The most direct evidence that the measurement channel must be defended, in the AWARE lineage. Forces a rewrite of the earlier claim that no adaptive BFT system defends its measurement channel.
- **Use**: §B (configuration-adaptation paragraph + positioning paragraph).

**Jehl (2019). Quorum selection for Byzantine fault tolerance.** ICDCS 2019, 2168–2177.
- **Key findings**: Selects *quorums* (not leaders) so that processes exhibiting omission/timing faults stop being waited on, reducing the cost of masking them.
- **Relevance**: Nearest precedent for selecting a *set* of processes rather than a single role from observed behavior; still consensus-side, not broadcast.
- **Use**: §B.

**Wu, Qin, Amiri, Loo, Malkhi, Marcus (2025). BFTBrain: adaptive BFT consensus with reinforcement learning.** NSDI 2025 (verified; Zotero entry lacked venue and 3 of 6 authors).
- **Key findings**: RL-driven runtime switching among BFT protocols; nodes agree on shared metering data by consensus so Byzantine nodes cannot poison the learner; 18–119% throughput gains under dynamic conditions.
- **Relevance**: Closest in spirit to OptiBRB's loop (protocol-endogenous metrics → robust agreement on them → reconfiguration), at protocol-switching granularity for consensus.
- **Use**: §B.

**Gogada, Berger, Jehl, Reiser, Meling (2026). OptiLog: assigning roles in Byzantine consensus.** EuroSys 2026 (verified; Zotero entry said arXiv).
- **Key findings**: Replicated logging framework for measurements; consistent role assignment (leader, tree overlays in Kauri, weights in AWARE) and accountability for replicas whose behavior contradicts their reported measurements.
- **Relevance**: Role assignment from agreed-upon measurements with accountability; consensus-side counterpart of OptiBRB's observation agreement.
- **Use**: §B.

**Aublin, Guerraoui, Knežević, Quéma, Vukolić (2015). The next 700 BFT protocols.** ACM TOCS 32(4).
- **Key findings**: Abstract framework: BFT protocols as compositions of abortable instances, enabling safe runtime switching (AZyzzyva, Aliph).
- **Relevance**: Foundation of the protocol-switching line (with ADAPT, BFTBrain).
- **Use**: §B (one clause).

**Huang, Liu, Chen, Shi (2026). Byzantine-resilient consensus via active reputation learning.** arXiv:2605.11357 (preprint; admissible under cs_ml profile).
- **Key findings**: Embeds reputation learning in a multi-agent (control-theoretic) consensus loop; reputations weight local updates; agreement quality and adversary identification improve each other.
- **Relevance**: Same closed-loop philosophy, different model (continuous-valued multi-agent consensus, not message-passing BFT/BRB). Cite to delimit the claim of novelty precisely.
- **Use**: §B (one sentence).

**Buchegger, Le Boudec (2004). A robust reputation system for P2P and mobile ad-hoc networks.** P2PEcon 2004 (verified; the corpus contained this paper twice, once with mangled metadata).
- **Key findings**: Bayesian (Beta) reputation robust to false second-hand reports: only reports compatible with first-hand evidence are accepted; reputation fading prevents exploiting old good behavior.
- **Relevance**: Direct ancestor of OptiBRB's lying-observer problem and decay; OptiBRB replaces compatibility filtering with f-trimmed aggregation backed by the 2f+1 observer bound.
- **Use**: §B.

**Wang, Chen (2018). Thompson sampling for combinatorial semi-bandits.** ICML 2018, PMLR 80:5114–5122.
- **Key findings**: First distribution-dependent regret bound for TS in combinatorial semi-bandits (selecting a subset of arms per round).
- **Relevance**: Committee selection is literally a combinatorial semi-bandit; stronger theoretical anchor than the plain TS tutorial.
- **Use**: §B (methods sentence) + Design.

**Auer, Gajane, Ortner (2019). Adaptively tracking the best bandit arm with an unknown number of distribution changes.** COLT 2019, PMLR 99:138–158.
- **Key findings**: AdSwitch: near-optimal regret for non-stationary bandits without knowing the number of changes.
- **Relevance**: The non-stationary bandit view of processes that change behavior (e.g., runtime Byzantine-type switches); complements drift-detection windows.
- **Use**: §B (methods sentence) + Design.

**Karimireddy, He, Jaggi (2021). Learning from history for Byzantine robust optimization.** ICML 2021, PMLR 139:5311–5319.
- **Key findings**: Round-local robust aggregators can be defeated by attacks coupled across time; history (momentum) restores provable robustness.
- **Relevance**: Justifies scoring over epochs/history rather than trusting per-epoch aggregation alone.
- **Use**: §B.

### Included — grouped citations (one sentence each in §B)

- **xiong2004peertrust** (TKDE 2004): feedback-credibility weighting; grouped with EigenTrust.
- **josang2007survey** (DSS 2007): survey anchor for reputation systems.
- **buchegger2002confidant** (MobiHoc 2002) and **ganeriwal2008reputation** (ACM TOSN 2008): observation-based misbehavior handling in ad-hoc/sensor networks (CONFIDANT; Beta-reputation framework on motes).
- **qin2026practical, he2023improved, wang2022hierarchy, xu2023optimized**: recent reputation-augmented PBFT variants (primary election, hierarchies). Medium-quality venues; cited as one bracketed group to document the trend, not individually discussed.
- **efraimidis2006weighted** (IPL 2006): weighted reservoir sampling; *design-section* citation for committee sampling, not cited in §B.

### Already in bibliography (Zotero duplicates of prior review)

`bahsoun_making_2015`, `berger_aware_2022`, `kamvar_eigentrust_2003`, `gama_survey_2014` — kept as-is; `cohen_be_2021` is the arXiv version of the already-cited FC 2022 paper (cite the FC version); `josang_beta_nodate` duplicates `josang2002beta`; `boudec_sonja_nodate` duplicates `buchegger_robust_nodate` (same paper, broken metadata).

### Excluded (with reasons)

| Entry | Reason |
|---|---|
| hubert_minimum_2018 (MCD) | Robust-statistics method paper; it is what *Beware* uses for filtering, not what OptiBRB uses (f-trimmed medians). Cite only if you discuss Beware's mechanism in detail or adopt MCD. |
| baptista_bayesian_2018, hvarfner_bo_2022 | Bayesian optimization of expensive black-box functions; committee selection is a bandit problem, not BO. No claim in the paper needs them. |
| vedaldi_topology-preserving_2020 | Class-incremental learning for vision (catastrophic forgetting); no connection to reputation or broadcast. Likely a stray Zotero import. |
| zhang_efficient_2024 (LRBP) | Single-hop wireless PHY-specific consensus (SNR model, network coding); credit-based proposer selection is tangential and the setting is far from the asynchronous message-passing model. |
| su_fault-tolerant_2016 | Byzantine multi-agent optimization theory; the robust-aggregation story is already carried by yin2018byzantine + karimireddy2021learning. Optional add if a reviewer asks for aggregation theory breadth. |
| li_multi-dimensional_2011 | Multi-dimensional P2P trust; superseded by the grouped trust citations (PeerTrust, survey). |
| karabulut_continuous_2008 | Continuous ratings in Bayesian reputation systems; conceptually matches mapping latency measurements to scores. Optional *design-section* citation, not related work. |
| bao_hierarchical_2012 | WSN trust-based routing/intrusion detection; the ad-hoc/sensor slot is already filled by CONFIDANT + Ganeriwal. |
| mu_towards_2026 | Reputation-guided relay selection for embodied agents (MDPI Sensors); off-domain, weak venue, marginal per quality gates. |
| buterin_casper_2019 | PoS finality + slashing; economic penalties, not observation-driven reputation. RepuCoin already covers "reputation as power". |
| raza_reputation-aware_2026 | Federated-learning client incentives (MDPI Smart Cities); off-topic for BRB committee selection. |
| wang_adaptive_2022 | Dempster–Shafer trust for multi-agent systems; alternative uncertainty formalism you do not use. |
| cohen_be_2021, josang_beta_nodate, boudec_sonja_nodate | Duplicates (see above). |
