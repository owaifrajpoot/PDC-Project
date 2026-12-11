# MarketScale — Viva and Team Study Guide

This guide explains the whole project in plain words: what the problem is, how the solution works, what
each file does, what we measured, and how to answer the teacher's questions. Read it from top to bottom
once, then use Section 13 (questions and answers) to practise.

> Be honest in the viva. The code for Parts 2 and 3 was written with help from an AI assistant, and
> the course rules say we must acknowledge that. Marks come from **understanding**, so make sure that
> every member can explain every section below in their own words.

---

## 1. The project in one minute

A supermarket has millions of past orders. It wants to know **which products are often bought
together**, for example "people who buy Bread usually also buy Eggs". The program that finds this runs
too slowly on one computer.

We built **MarketScale**. It finds every product pair and product triple that appears in enough orders,
and turns them into rules like "Bread → Eggs (80% of the time)". It works in three ways:

1. **Sequential**: one CPU core. This version is the reference answer and the baseline for speed.
2. **OpenMP**: all the cores of one PC work together. This is Part 2.
3. **Distributed**: three PCs on the lab network share the work, each PC also uses all its cores,
   and the job still finishes with the **exact same answer** if one PC dies. This is Part 3.

The answer is **exactly** the same in all three versions. We check this byte for byte.

---

## 2. The problem in simple words

**Dataset.** It has the format of the Instacart 2017 grocery data: about 32 million rows like this:

```
order_id,product_id,add_to_cart_order,reordered
1,24852,1,1        <- order 1 contains product 24852 (Banana)
1,13176,2,0        <- order 1 also contains product 13176
2,21137,1,1        <- order 2 starts
```

All the rows of one order form one **basket**, which is the set of products in that order.

**Words you must know:**

| Term | Meaning | Example (8 baskets) |
|---|---|---|
| itemset | a set of products | {Bread, Eggs} |
| support count | in how many baskets the itemset appears | {Bread, Eggs} is in 4 baskets |
| min support *s* | the fraction of baskets an itemset must appear in to count as "frequent" | s = 0.5 → at least ceil(0.5 × 8) = 4 baskets |
| frequent itemset | support count ≥ the threshold | {Bread, Eggs} with 4 ≥ 4 is frequent |
| rule A → B | "if A is in the basket, B often is too" | Bread → Eggs |
| confidence | support(A and B) / support(A) | 4 / 6 = 0.67 |
| lift | confidence / (share of baskets that contain B); above 1 means A really makes B more likely | 0.67 / (5/8) = 1.07 |

**Output.** Two CSV files:
* `*_itemsets.csv` lists every frequent single item, pair and triple (k = 1, 2, 3) with its count.
* `*_rules.csv` lists every rule with confidence ≥ c, sorted by lift.

The settings are s = 0.001 (0.1% of orders) and c = 0.20.

**Why it is hard.** There are 49,688 products, which gives about **1.23 billion possible pairs** and
**20 trillion possible triples**. Counting them all is impossible. We need a smart algorithm, and
then we need to parallelise it.

---

## 3. The algorithm: Apriori and SON

### 3.1 The Apriori idea (prunes the search)

If a pair is frequent, then **each of its items must also be frequent**. If a triple is frequent, then
**all three of its pairs must also be frequent**. So the counting is done in steps:

1. Count single items and keep the frequent ones (F1).
2. Count only pairs made of F1 items and keep the frequent ones (F2).
3. Count only triples whose 3 pairs are all in F2 (F3).

This removes almost every impossible combination before it is ever counted.

### 3.2 SON: how to split the work and still get the exact answer

SON (Savasere, Omiecinski and Navathe, 1995) is why our parallel answer is **exact**, not
approximate.

* **Pass 1 (local).** Cut the data into pieces (chunks). Each piece runs Apriori **on its own**, with a
  threshold scaled to its size: `floor(s × baskets_in_chunk)`. Every itemset that is frequent in
  **at least one** chunk becomes a **candidate**. The union of all chunks' results is called C_G.
* **Pass 2 (global).** Count **only the candidates**, exactly, over **all** the data. Keep those with
  count ≥ `ceil(s × N)`.

**Why nothing is missed (one-line proof).** Suppose an itemset is globally frequent but was below
s × size in **every** chunk. Then its total count would be below s × N, which contradicts it being
frequent. So every truly frequent itemset is a candidate. Pass 2 then counts the candidates exactly,
which removes the false candidates. So the result has no false negatives (from Pass 1) and no false
positives (thanks to Pass 2).

### 3.3 Worked example (computed, not invented)

There are 8 baskets, s = 0.5, so the global threshold is 4. We use 2 chunks of 4 baskets, so each
local threshold is floor(0.5 × 4) = 2.

```
Chunk 1: {Milk,Bread,Eggs} {Milk,Bread} {Bread,Eggs} {Milk,Bread,Eggs,Jam}
Chunk 2: {Milk,Eggs} {Bread,Jam} {Milk,Bread,Eggs} {Milk,Jam}
```

**Pass 1, chunk 1.**
* Items: Bread 4, Eggs 3, Milk 3, Jam 1. Jam is dropped.
* Pairs: Bread-Eggs 3, Bread-Milk 3, Eggs-Milk 2. All three are kept.
* Triple: Bread-Eggs-Milk 2. Kept.

**Pass 1, chunk 2.**
* Items: Milk 3, Eggs 2, Bread 2, Jam 2. All are kept.
* Pairs: only Eggs-Milk has 2, so only it is kept.
* Triple: none is kept.

**Candidates C_G.**
* Items: {Bread, Eggs, Milk, Jam}
* Pairs: {Bread-Eggs, Bread-Milk, Eggs-Milk}
* Triple: {Bread-Eggs-Milk}

**Pass 2, exact counts over all 8 baskets.**
* Items: Bread 6, Eggs 5, Milk 6 are frequent. **Jam 3 < 4, so it is removed** (a false candidate).
* Pairs: Bread-Eggs 4, Bread-Milk 4 and Eggs-Milk 4 are all frequent.
* Triple: **Bread-Eggs-Milk 3 < 4, so it is removed.**

**Rules.**
* Bread → Eggs: confidence 4/6 = 0.67, lift 1.07.
* Eggs → Bread: confidence 4/5 = 0.80, lift 1.07.

This is exactly the result a slow brute-force count gives. Our tests check that.

---

## 4. The big picture: three levels of parallelism

```
           data file (32M rows)
                 |
     split into K = 32 "order-aligned" byte chunks   (an order is never cut in half)
                 |
  +--------------+--------------+          <- LEVEL 1: distributed (TCP between PCs)
  |              |              |
 PC1           PC2            PC3          PC1 also runs the COORDINATOR
 worker 1      worker 2       worker 3
  |              |              |
 4 threads     4 threads     4 threads     <- LEVEL 2: shared memory (OpenMP inside each PC)
  |
 each thread counts its own share of the baskets in a chunk   <- LEVEL 3: data parallel loops
```

* **Coordinator (the "manager").** It cuts the file into 32 chunks, hands chunks to workers, collects
  their results, builds the candidate list, and writes the final answer. It does **no** heavy counting.
* **Worker (the "labourer").** It receives "please do chunk 7, bytes 1,000,000 to 2,000,000", reads
  those bytes from **its own copy** of the file, counts with all its CPU cores, and sends back a small
  result.
* **Messages are small.** Only the chunk's byte range is sent, never the data. That is why the
  network cost stays below 1% of the run time.

---

## 5. What we built: every file explained

| File | What it does, in plain words |
|---|---|
| `src/son_core.hpp` | The "engine" that every program shares. It reads the CSV into memory, cuts the file into order-aligned chunks, runs the Pass 1 counting (`mine_local`) and the Pass 2 counting (`count_candidates`), and writes the rules and CSV files (`finalize_and_write`). |
| `src/marketscale.cpp` | The single-PC program. It is compiled **twice**: without `-fopenmp` it is `marketscale_seq` (one core, the baseline), and with `-fopenmp` it is `marketscale_omp` (all cores). |
| `src/net.hpp` | The network toolbox. It opens TCP connections, sends and receives "frames" (4-byte length + 1-byte type + data), and works on both Linux and Windows. |
| `src/coordinator.cpp` | The manager program (`marketscale_coord`). It keeps the **lease table** (which chunk is with which worker), sends the work, detects dead workers, re-assigns their chunks, saves checkpoints, and writes the final answer. |
| `src/worker.cpp` | The labourer program (`marketscale_worker`). It connects to the coordinator, sends a heartbeat every second from a separate thread, processes leased chunks with OpenMP, and can **pretend to crash or freeze** for fault testing. |
| `tests/test_correctness.py` | The 112 automatic tests (Section 10). |
| `scripts/generate_sample_dataset.py` | Rayyan's Part 1 data generator (unchanged). It makes realistic Instacart-like data of any size. |
| `scripts/run_local_cluster.py` | Starts the coordinator and 1 to 3 workers on **one** computer, and can kill or freeze a worker at, for example, 50% progress. Used by the tests and the container benchmarks. |
| `scripts/bench_omp.py` | The Part 2 experiments: 1, 2, 4 and 8 threads × static, dynamic and guided × 5 repeats, plus the before/after fix experiments. Writes `omp_raw.csv`. |
| `scripts/bench_dist.py` | The Part 3 experiments: strong scaling, weak scaling and fault runs × 5 repeats. Writes `dist_raw.csv`. Works on one PC or on the real lab cluster. |
| `scripts/analyze.py` | Reads the raw CSVs, computes medians, speedup, efficiency and Karp-Flatt, compares them with the Part 1 predictions, and draws the figures and `RESULTS.md`. |
| `cluster/*` | Lab scripts: the config file, copying the code to the PCs (`deploy.sh`), starting the coordinator and workers (bash and PowerShell versions), and killing a worker for the demo. |
| `Makefile`, `build.sh`, `build.ps1` | Compile everything into `bin/`. |
| `results/container/` | Raw CSVs, summaries, figures and `RESULTS.md` measured on the 4-core cloud machine (not the lab). |

---

## 6. How a single-PC run works (sequential and OpenMP), step by step

`marketscale_omp data.csv 0.001 0.2 --threads 4 --schedule guided`

1. **Ingest (read the file).**
   * The file is cut into 16 order-aligned pieces. Each thread reads and parses pieces **in parallel**.
   * The baskets are stored in a compact **CSR layout**: one long array of product ids plus an array
     of "where each basket starts". That is much faster than millions of small vectors.
   * Each basket is sorted and de-duplicated, so a pair is always written as (smaller, bigger).
2. **Pass 1.** The baskets are split into P = 8 partitions. Each partition is mined (L1 → L2 → L3) by
   all threads together:
   * **L1:** each thread counts products in **its own array**. The arrays are then summed.
   * **L2:** each thread counts pairs in its own **triangle array** (one slot per pair of frequent
     items). The arrays are then summed in parallel.
   * **L3:** each thread counts triples in its own **hash map**. The maps are merged in parallel by
     "sharding": thread t merges only the keys whose hash % T = t.
   * The results of all partitions are combined into the candidates C_G.
3. **Pass 2.** All threads count the candidates over all baskets. Each thread has its **own counter
   block**, 64-byte aligned and padded, and the blocks are added up at the end.
4. **Rules and output.** These steps are serial and tiny, about 1% of the time.

**Why there are no race conditions.** During counting, no two threads ever write to the same memory.
Every thread has private counters, and they are added up only **after** the parallel loop ends (the
implicit barrier). There are no locks on the hot path, so no lock contention and no deadlock is
possible.

**Scheduling (static, dynamic, guided).** All the counting loops use `schedule(runtime)`, so the
schedule can be changed from the command line.

| Schedule | How the work is handed out |
|---|---|
| static | each thread gets one fixed, equal block of baskets |
| dynamic | threads grab small batches as they finish (good for uneven baskets, but more overhead) |
| guided | big batches first, smaller ones at the end (a balance of the two) |

---

## 7. The two performance problems we found and fixed (Part 2, task 4)

### Fix 1: false sharing in the Pass 2 counters (the one planned in Part 1)

* **What a cache line is.** The CPU moves memory in 64-byte blocks called cache lines. If two cores
  write to **different** variables that sit in the **same** 64-byte line, the line keeps bouncing
  between the cores. This is called **false sharing**, and it makes the program slow even though the
  threads never share data logically.
* **Before (`--p2mode interleaved`).** Each thread had its own counter, but the counters were laid out
  as `counts[candidate*T + thread]`. That puts all 4 threads' counters for the same candidate in one
  cache line, which is false sharing. The other bad version, `--p2mode atomic`, has one shared
  counter updated with atomic increments, so the threads fight over the same memory.
* **After (`--p2mode padded`).** Each thread has its own block, starting on a 64-byte boundary and
  padded to whole cache lines, so no cache line is ever shared.
* **Measured at 4 threads.** Pass 2 counting took 608 ms with interleaved counters, 618 ms with atomic,
  and **481 ms with padded** counters, which is **21% faster**. At 1 thread all three are the same.
  That proves the gain comes from removing contention between threads.

### Fix 2: per-thread pair hash maps (found while profiling)

* **The problem.** The Part 1 prototype counted pairs in hash maps. With 4 threads, **each** thread's
  map ended up holding almost every pair, which was 4 times the memory traffic. The maps also had
  to be merged by one thread, which is a serial bottleneck.
* **The fix.** Count pairs in a dense triangle array instead, using one slot per pair of locally
  frequent items. The arrays are summed in parallel.
* **Measured at 4 threads.** The pair stage went from 862 ms plus a 258 ms merge to **71 ms plus a
  26 ms merge**. The total speedup went from 2.02x to 3.03x.
* We recorded this as a **design change**, with the reason and the evidence, as the brief allows.

---

## 8. How a distributed run works (Part 3), step by step

Start the coordinator on PC1 and a worker on PC1, PC2 and PC3.

1. **Join.** Each worker connects to the coordinator's TCP port and sends `HELLO` (its name, its
   thread count and its file size). The coordinator replies `CONFIG` (worker id, support value). If
   the worker's file has a different size, it is rejected, because a wrong copy of the data would
   give a wrong answer.
2. **Chunking.** The coordinator cuts the file into **K = 32 order-aligned chunks**. It only needs the
   byte offsets.
3. **Pass 1.**
   * The coordinator sends `LEASE(pass=1, chunk=7, epoch=0, begin, end)` to each **idle** worker.
   * The worker reads those bytes from its local disk, mines them with OpenMP, and replies
     `P1_RESULT` with the chunk's local frequent itemsets.
   * The coordinator marks the chunk DONE and gives that worker another chunk. This is a **pull
     queue**: fast PCs automatically get more chunks, which is how the load is balanced.
4. **Union and broadcast.** When all 32 chunks are DONE, the coordinator builds C_G and sends it once
   to each worker (`CANDS`), together with a fingerprint (a checksum) of the list.
5. **Pass 2.** The coordinator sends `LEASE(pass=2, ...)`.
   * It prefers to give each worker the chunks that worker already holds in memory from Pass 1. This
     is **locality**, and it means no re-reading.
   * The worker counts the candidates and replies `P2_RESULT`: one number per candidate.
   * The coordinator adds each chunk's numbers **exactly once**.
6. **Finish.** The coordinator applies the global threshold, makes the rules, writes the CSVs, and
   sends `SHUTDOWN`.

**Computation vs communication.** For every lease, the coordinator measures the round-trip time and
the worker reports how long it computed. The difference is the communication and waiting time. On
the cloud machine it was about **0.4%** of the total, because only byte ranges and small result lists
cross the network.

**Why TCP sockets and not MPI.** A standard MPI job **aborts when one process dies**, and the brief
requires the job to survive a dead worker. With our own coordinator, a dead worker is just a closed
connection, so we can detect it and re-assign its work. This was decided in Part 1 (Design B vs
Design A).

---

## 9. Fault tolerance, step by step

**Failure model.** One worker crashes (process killed, PC switched off, or cable pulled) or freezes.
It stops and does not send wrong data (this is called "crash-stop").

**Detection.** There are two signals, and whichever comes first wins:

| Signal | How it works | How fast |
|---|---|---|
| **TCP connection closed** | when a process is killed, its operating system closes the socket | about 2 ms (opportunistic signal) |
| **Heartbeat timeout** | every worker sends a heartbeat every 1 s from a separate thread; 3 s of silence means dead | about 3.1 s (the guaranteed signal; covers frozen PCs and pulled cables) |

**Recovery.**
1. The worker is marked dead.
2. Every chunk it was working on goes from IN_PROGRESS back to **PENDING**, and its **epoch number is
   increased by 1**.
3. Those chunks are leased to the healthy workers like any other chunk.
4. The job finishes normally, with the **same exact answer**.

**Exactly-once commits (why counts are never doubled).** The coordinator throws a result away if:
* the chunk is already DONE (a duplicate),
* the result's epoch is old (a "zombie" reply from a revoked lease), or
* the result is for a pass that is already finished.

So every chunk's counts are added exactly once. Pass 1 is a set union, so duplicates would be
harmless there anyway.

**Coordinator crash.** Each committed chunk result is saved to the `ckpt/` folder. If the coordinator
dies, restart it with `--resume`. It reloads the saved chunks and continues. The workers reconnect
automatically when they run in `--persistent` mode.

**Measured on the cloud machine** (3 workers, 5 runs each). All runs gave byte-exact output.

| What happened | Extra time | Detection |
|---|---:|---:|
| worker killed at 50% of Pass 1 | +31.6% | 2 ms |
| worker killed at 50% of Pass 2 | +7.7% | 3 ms |
| worker frozen at 50% of Pass 1 | +48.1% | 3.08 s |

**Why +31.6% is more than the Part 1 target of 15%.** After one of the 3 workers dies at the halfway
point, the second half of the job is done by **2** workers instead of 3. Even with zero detection
time, that alone costs about 0.5 × (3/2 − 1) = **25%**. The survivors also have to re-read the dead
worker's chunks. The frozen case adds the 3 s detection wait on top. So the target was too
optimistic. The fix would be to restart a replacement worker, and `--persistent` workers can already
rejoin a running job.

---

## 10. How we know the answer is correct (the tests)

`tests/test_correctness.py` runs **112 tests, and all pass**. There are four groups:

* **Oracle tests.** A very slow but obviously correct Python program counts **every** combination in
  small datasets: the Part 1 dataset plus 3 random ones. The sequential, OpenMP (1, 2, 4 and 8
  threads × 3 schedules × every counter type) and distributed (K = 1, 5 and 32) programs must give
  identical itemsets, counts and rules.
* **Equivalence.** On a 1-million-row dataset, the OpenMP and distributed outputs, and **Rayyan's
  original Part 1 prototype**, all have the **same SHA-256 hash** as the new sequential baseline.
* **Edge cases.** These cover an empty file, a single order, Windows line endings, garbage rows, and
  more chunks than orders.
* **Live faults.** A worker is killed or frozen halfway through Pass 1 and Pass 2, and the coordinator
  is killed and resumed. The output must still match exactly.

**Floating-point note.** Confidence and lift are computed with the same formulas, in the same order,
in every version, so the printed 6-decimal values are identical. No tolerance is needed: the match
is exact.

---

## 11. Results and how to explain them

All the numbers below are from the **4-core cloud machine**, not the lab. Re-run on the lab PCs for
the final report.

### Part 2 (10.4 million rows, median of 5 runs)

| Threads | Speedup | Efficiency |
|---:|---:|---:|
| 2 | about 1.8x | 87–91% |
| 4 | 3.15–3.34x (guided is best) | 79–84% |
| 8 | about 3.0x | 37% |

The sequential baseline took 4.8 s.

**Where scaling stops, and why.**
1. The machine has only **4 cores**, so 8 threads take turns on the same cores (oversubscription).
2. Some parts stay serial: merging thread results, the candidate union, the rules and the output.
3. Memory bandwidth: hash lookups wait on memory, not on the CPU.

**Karp-Flatt metric.** e = (1/S − 1/p) / (1 − 1/p) estimates the "serial fraction" from the measured
speedup. It is about 0.07 at 4 threads, so roughly 7% behaves as serial. It jumps to about 0.23 at
8 threads, which shows the oversubscription overhead.

**Amdahl's law.** S = 1 / (f + (1 − f)/p). With the Part 1 estimate f = 0.05, the prediction at
4 threads is 3.48x and we measured 3.34x, which is close. At 8 threads the prediction is 5.93x, but
we cannot reach it with only 4 cores.

### Part 3 (33 million rows, single-machine simulation, 1 thread per worker)

* **Strong scaling (fixed data, more workers).**
  * 2 workers: 1.98x
  * 3 workers: 2.85x (95% efficiency)
  * Part 1 predicted 1.70x and 2.23x for real PCs. The simulation beats the prediction because there
    is no real network.
* **Weak scaling (more data per worker).** With about 10M rows per worker, the time stays flat
  (5.7 s → 5.5 s → 5.5 s), so the scaled efficiency is about 100%.
* **Communication** was about 0.4% of the time.
* **Gustafson's law** predicts how speedup grows when the problem grows with the machine. It matches
  the weak-scaling result.

**What to say about the difference from the Part 1 predictions.**
* On one machine, "the network" is a memory copy, so communication is almost free. On the lab LAN
  (1 Gbps) it will cost more.
* Each lab PC will also use 4 threads, so the per-node work finishes faster, and the coordinator's
  serial steps then become a bigger share of the time.
* So the lab results will probably fall **between** the simulation numbers and the Part 1
  predictions.

---

## 12. Who explains what (follows the Part 1 roles)

| Member | Owns in the viva | Should be able to demo |
|---|---|---|
| **Owaif (233586)** | the sequential baseline, the OpenMP version (Sections 6–7), the scheduling comparison, the performance fixes, speedup, efficiency and Karp-Flatt (Section 11) | `bench_omp.py` and the Part 2 figures |
| **Rayyan (233532)** | the SON algorithm and why it is exact (Section 3), the architecture (Section 4), the coordinator, leases, epochs and checkpoints (Sections 8–9) | the live kill of a worker during a run |
| **Danish (233606)** | the dataset and generator (Section 2), the TCP message format (`net.hpp`), the tests (Section 10), the lab deployment scripts | `make test` and the cluster start-up |

The viva is individual, so **everyone** must also know Sections 1, 3.2, 8 and 9 well.

### A 5 to 7 minute demo script

1. (30 s) Explain the problem with Bread → Eggs.
2. (60 s) Run `marketscale_seq` and then `marketscale_omp --threads 4`, and show both times. Show that
   `sha256sum` of the outputs is equal.
3. (60 s) Start the coordinator on PC1 and the workers on all 3 PCs. Show the `WORKER_JOINED` and
   `PROGRESS` lines.
4. (90 s) At about 16/32 chunks, kill Worker 2 (`taskkill /F` or `kill_worker.sh`). Show `WORKER_DEAD
   ... requeued chunks`, then let the job finish, and show that the SHA-256 equals the sequential one.
5. (60 s) Show the speedup figure and the fault overhead table, and explain one limitation.

---

## 13. Likely viva questions, with short answers

1. **What problem does your project solve?** It finds products that are often bought together
   (frequent itemsets and association rules) in about 32 million order rows, fast and exactly, on
   ordinary lab PCs, and it survives a PC failure.
2. **Why is the parallel answer exactly the same as the sequential one?** SON. Any globally frequent
   itemset must be locally frequent in at least one chunk, so it becomes a candidate. Pass 2 then
   counts the candidates exactly over all the data. Integer counts are summed, and the rules use the
   same formulas, so the output is byte-identical.
3. **What is the serial part of your program?** Combining the candidates, generating the rules,
   writing the output, and merging per-thread results. On one core these take about 1–2% of the
   time, but they limit scaling (Amdahl).
4. **Why did you split the file at order boundaries?** A basket that is cut in two would lose pairs
   that span both halves and would give wrong counts. Each chunk boundary is moved forward to where
   the order_id changes.
5. **What is a race condition, and how did you avoid one?** Two threads writing to the same memory
   without coordination. Every thread writes only to its own counters, and they are combined after
   the parallel loop's barrier. There are no shared writes and no locks in the hot loops.
6. **What is false sharing? Show it.** Different variables in one 64-byte cache line, written by
   different cores. The interleaved counters caused it. Padding each thread's block to 64 bytes made
   Pass 2 21% faster at 4 threads.
7. **Static vs dynamic vs guided: which was best and why?** Guided was best at 4 threads (3.34x).
   It has fewer scheduling calls than dynamic and a better end balance than static. The differences
   are small because the baskets have similar sizes.
8. **Why does speedup drop at 8 threads?** The machine has only 4 cores, so the threads time-share,
   and the serial parts and memory bandwidth do not scale.
9. **What is the Karp-Flatt metric?** The serial fraction estimated from the measured speedup. If it
   stays constant as p grows, the limit is truly serial work. If it grows, the limit is overhead
   (here, oversubscription at 8 threads).
10. **Amdahl vs Gustafson?** Amdahl fixes the problem size, so speedup is capped by the serial
    fraction. Gustafson grows the problem with the machine, which is weak scaling, and the scaled
    speedup stays close to p.
11. **Why not MPI?** A standard MPI job aborts if one rank dies. Live recovery would need ULFM, which
    is complex and fragile. TCP with our own coordinator lets us detect a failure and re-assign the
    work. We compared the two designs in Part 1.
12. **Why not Spark?** It needs a JVM and a cluster manager. It is heavy for 3 PCs and gives no
    control over OpenMP and padding. It would win only on much bigger clusters.
13. **How do you detect a dead worker?** A heartbeat every 1 s, with 3 s of silence meaning dead
    (this covers freezes and pulled cables). A closed TCP connection catches a killed process at once.
14. **What happens to a dead worker's work?** Its leased chunks go back to PENDING with a new epoch
    and are given to the other workers.
15. **What if the "dead" worker comes back and sends an old result?** Its connection was already
    closed. Even if a result did arrive, it would have an old epoch or be for a chunk that is already
    DONE, so it is discarded. Each chunk is counted exactly once.
16. **What if the coordinator dies?** That is outside live recovery (a single point of failure).
    But it checkpoints every committed chunk, and `--resume` continues from there. We tested this.
17. **How is the load balanced?** There are 32 chunks for 3 workers (over-decomposition) and a pull
    queue, so a faster or less busy PC simply takes more chunks. Inside a PC, OpenMP scheduling
    balances the threads.
18. **How did you measure communication separately?** Per chunk: the round-trip time on the
    coordinator minus the compute time the worker reports. We also time the candidate broadcast and
    count the bytes.
19. **How much data goes over the network?** Only byte ranges, candidate lists and count arrays,
    about 7 MB in total for 33M rows (about 560 MB of CSV). The raw data never moves, because every PC has its own copy.
20. **Why is the recovery overhead 32% when you targeted 15%?** After the failure, the rest of the
    job runs on 2 of 3 workers, which costs about 25% on its own, plus re-reading the dead worker's
    chunks. Killing during Pass 2 cost only 7.7%. A fix would be to restart a replacement worker.
21. **How did you test correctness?** A brute-force oracle on small data, byte-equality with the
    Part 1 prototype and the sequential version on large data, edge cases, and live fault runs:
    112 tests in total.
22. **How many times did you repeat each measurement, and what did you report?** 5 runs each, with
    the runs interleaved, and we report the median, the inter-quartile range (IQR) and min/max.
23. **What would you improve?** A backup coordinator, speculative re-execution of slow chunks,
    sending chunks to workers that lack the file, and dense triple counting.
24. **What did you change from the Part 1 design, and why?** Dense pair counting instead of hash maps
    (2.02x → 3.03x speedup at 4 threads), parallel file parsing, a sharded merge, and leases that
    expire when the worker is declared dead. All are recorded in the README with evidence.
25. **Did you use AI?** Yes, an AI assistant (Claude) helped write the Part 2 and 3 code, and we
    acknowledge it as the course requires. We have studied, tested and can explain every part.

---

## 14. Mini glossary

* **Speedup S = T_seq / T_parallel.** How many times faster the parallel version is.
* **Efficiency E = S / p.** How well each core or node is used (100% is perfect).
* **Strong scaling.** Same problem, more processors. Does it get faster?
* **Weak scaling.** The problem grows with the processors. Does the time stay the same?
* **Lease.** Temporary permission for one worker to process one chunk. It can be taken back if the worker dies.
* **Epoch.** A version number on a lease. It increases each time the chunk is re-assigned, so old replies can be recognised.
* **Heartbeat.** An "I'm alive" message sent every second.
* **Checkpoint.** Saved progress that allows a restart without starting over.
* **CSR.** A compact layout with one flat array of items plus an offsets array.
* **OpenMP.** A C++ library and compiler feature that runs loops on several threads (`#pragma omp parallel for`).
* **Crash-stop.** A failure model in which a failed process just stops; it does not send wrong data.
