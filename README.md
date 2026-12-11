# MarketScale — Parts 2 and 3 (CS-426 Parallel and Distributed Computing, CCP)

**Scalable and Fault-Tolerant Data Processing on a Commodity Cluster** — Domain A, Retail / POS analytics.
Exact frequent-itemset mining (k = 1, 2, 3) and association rules over Instacart-schema order data,
using the two-pass **SON** algorithm with **OpenMP** inside each PC and a **binary TCP
coordinator/worker** protocol across PCs. This is Design B, the design selected in Part 1.

| Member | Roll No | Part 1 role (from the design report) |
|---|---|---|
| Owaif Aamir | 233586 | Sequential baseline, OpenMP, profiling and scaling benchmarks |
| Muhammad Rayyan Javed | 233532 | SON architecture, lease manager, fault tolerance, report (group leader) |
| Danish Butt | 233606 | Dataset verification, oracle tests, TCP framing, fault-injection tests |

* **Part 1 (design):** everything is in [`part1/`](part1/). That folder holds:
  * the design report, `MarketScale_Part1_Formatted_v2.pdf`
  * the sequential prototype
  * the dataset generator
  * the diagrams and the profiling evidence
  * the submitted ZIP, in `part1/submission/`

  The Part 1 files are kept exactly as they were submitted. The tests compile the Part 1 prototype
  unchanged (`make prototype`) and use it as a reference.
* **Parts 2 and 3 (implementation):** the rest of this repository.
* **Viva and team study guide:** [`VIVA_GUIDE.md`](VIVA_GUIDE.md). It is a plain-language explanation of the whole project.

## Quick start: run it in 5 commands (Linux, or the MSYS2 shell on Windows)

```bash
git clone https://github.com/owaifrajpoot/PDC-Project.git && cd PDC-Project
bash build.sh                                                     # compiles bin/marketscale_{seq,omp,coord,worker}
pip install numpy matplotlib                                      # only needed by the Python scripts
python3 scripts/generate_sample_dataset.py --output data/s1m.csv --orders 1000000 --seed 42   # 10.4M rows
bin/marketscale_seq data/s1m.csv 0.001 0.2 --out out_seq                     # sequential baseline
bin/marketscale_omp data/s1m.csv 0.001 0.2 --threads 4 --out out_omp         # OpenMP, 4 threads
python3 scripts/run_local_cluster.py --input data/s1m.csv --workers 3 --fault kill:2:1:0.5   # 3 workers, one killed at 50%
make test                                                         # 112 correctness and fault tests
```
To compare the outputs, run `sha256sum out_seq_* out_omp_*`. The files are identical. The datasets
are not stored in Git because they are too large; the generator above recreates them.

> **Where the numbers come from.** Every number in `results/container/` was measured on one cloud
> container: 4 vCPUs (KVM, Intel Xeon @ 2.10 GHz) with 16 GB RAM. The "distributed" runs there are
> a **single-host simulation**: 1 to 3 worker processes on one machine, talking over loopback TCP. They
> show that the protocol, recovery and load balancing work, but they are **not** multi-node
> measurements. The Part 2 numbers you submit should come from a lab PC (state its physical core
> count). The Part 3 numbers must come from 3 or more lab PCs, using the scripts in `cluster/`
> (see §6). Never copy or edit numbers into the CSVs by hand: the brief treats fabricated results as
> misconduct.

---

## 1. Folder layout

```
src/son_core.hpp      shared SON core: CSV -> CSR baskets, order-aligned chunking, Pass 1 / Pass 2 kernels, rules + CSV output
src/marketscale.cpp   single-node driver; built twice: marketscale_seq (no -fopenmp) and marketscale_omp
src/net.hpp           portable sockets (POSIX + Winsock2) and the binary frame protocol
src/coordinator.cpp   distributed coordinator: lease table, heartbeats, recovery, checkpoint/--resume
src/worker.cpp        distributed worker: OpenMP kernels on leased chunks, heartbeat thread, fault injection
Makefile, build.sh, build.ps1      builds (Linux / MSYS2 / Windows PowerShell; run .sh files with `bash`, since copying through some drives drops the executable bit)
tests/test_correctness.py          112 automated correctness + fault tests
scripts/generate_sample_dataset.py Part 1 generator (copied unchanged)
scripts/run_local_cluster.py       coordinator + N workers on one machine, with fault injection
scripts/bench_omp.py               Part 2 benchmark -> omp_raw.csv
scripts/bench_dist.py              Part 3 benchmark (local or real cluster) -> dist_raw.csv
scripts/analyze.py                 medians, speedup, efficiency, Karp-Flatt, Part 1 comparison, figures
cluster/                           lab scripts: config, deploy, run coordinator/worker (bash + PowerShell), kill a worker
part1/                             Part 1 design report, prototype, generator, diagrams, evidence (unchanged)
VIVA_GUIDE.md                      plain-language explanation and viva Q&A
results/container/                 raw CSVs, summaries, figures and RESULTS.md measured in the container
```

## 2. Build

Requirements: g++ 9 or later with OpenMP (Linux, or MSYS2/MinGW-w64 on Windows), and Python 3.8+ with
`numpy` (generator) and `matplotlib` (figures only).

```bash
bash build.sh         # or: make            -> bin/marketscale_{seq,omp,coord,worker}
make prototype        # optional: builds the untouched Part 1 prototype as bin/part1_prototype
```
On Windows with MSYS2: run `make` in the UCRT64 shell, or `powershell -ExecutionPolicy Bypass -File build.ps1`.
The Windows build was cross-compiled with MinGW-w64 here but has **not been run on Windows**, so test
it on the lab PCs before the demo.

## 3. Dataset

* **Real data (preferred for the final runs):** Instacart `order_products__prior.csv`, 32,434,489 rows. Download steps are in
  `part1/CS426_New_Project_Dataset_Instructions/`. The file must be sorted by `order_id`
  (Part 1 assumption A1). The programs count every place where `order_id` goes down and print a warning if they find any.
* **Generated data (used here):** `scripts/generate_sample_dataset.py` is the Part 1 generator and is unchanged.
  ```bash
  python3 scripts/generate_sample_dataset.py --output data/s1m.csv    --orders 1000000 --seed 42   # 10.39M rows, 168 MB
  python3 scripts/generate_sample_dataset.py --output data/s3200k.csv --orders 3200000 --seed 42   # 33.26M rows, 563 MB
  bash cluster/make_weak_datasets.sh      # 1M / 2M / 3M orders (~10M rows per node) for weak scaling
  ```
  Both datasets meet the "at least 10 million records" rule.
* Parameters: s = 0.001, c = 0.20 (the Part 1 full-run values). The 100k test sample uses s = 0.005.

## 4. Running

```bash
# sequential baseline
bin/marketscale_seq data/s1m.csv 0.001 0.2 --out out/seq
# OpenMP: threads, schedule (static|dynamic|guided), chunk, Pass-2 counter layout, L2 counting method
bin/marketscale_omp data/s1m.csv 0.001 0.2 --threads 4 --schedule guided --out out/omp
# distributed on one machine (3 workers x 1 thread), optionally killing worker 2 halfway through Pass 1
python3 scripts/run_local_cluster.py --input data/s1m.csv --workers 3 --threads 1 --fault kill:2:1:0.5
```
Each program prints a JSON record with per-stage timings and writes `PREFIX_itemsets.csv` and
`PREFIX_rules.csv`. The format is the same as the Part 1 prototype and the files are byte-identical
to it.

## 5. Tests

```bash
make test    # or: python3 tests/test_correctness.py --bin bin --data data/s100k.csv --prototype bin/part1_prototype
```
The suite covers four groups. The current result is **112 / 112 passed**
(`results/container/correctness_report.json`).

* **A. Oracle tests.** The Part 1 ground-truth dataset and 3 random skewed datasets are mined by an
  independent Python brute-force oracle. The program outputs are compared with it under these
  settings:
  * sequential with P = 1, 3 and 8;
  * OpenMP with 1, 2, 4 and 8 threads under each of the static, dynamic and guided schedules;
  * every counter layout;
  * distributed with K = 1, 5 and 32.
* **B. Equivalence.** The OpenMP and distributed (1, 2 and 3 workers) outputs, and the untouched
  **Part 1 prototype**, are all SHA-256-identical to the new sequential baseline on the 100k sample.
* **C. Edge cases.** These cover a header-only file, a single order, CRLF line endings, malformed rows,
  and more chunks than orders.
* **D. Live faults.** Four cases are tested, and every one must finish with output byte-identical
  to the sequential run:
  * a worker is SIGKILLed at 50% of Pass 1;
  * a worker is SIGKILLed at 50% of Pass 2;
  * a worker is SIGSTOPped (frozen) at 50% of Pass 1, so only the heartbeat timeout can catch it;
  * the coordinator is SIGKILLed at 50% of Pass 2 and restarted with `--resume`.

## 6. Running on the lab cluster (Part 3, the students' step)

Topology follows Part 1 Option A: PC1 runs the coordinator and Worker 1, and PC2 and PC3 each run one
worker. Every PC needs the same dataset file at the same relative path, because workers read their
chunks from local disk.

```bash
cp cluster/cluster.conf.example cluster/cluster.conf     # set COORD_HOST, hosts, DATA, THREADS=4
bash cluster/deploy.sh --data                                 # Linux + ssh: copy code/data, build on each PC
# PC1:            bash cluster/run_coordinator.sh 3
# PC1, PC2, PC3:  bash cluster/run_worker.sh
```
Windows PCs: `cluster\run_coordinator.ps1 -Nodes 3` on PC1, then
`cluster\run_worker.ps1 -Coord <PC1-IP>:5555` on each PC. Allow TCP port 5555 through the PC1 firewall first.

**Fault demo (live):** at about 50% progress (watch the `PROGRESS pass=1 done=16/32` lines), stop
Worker 2 with any of these:
* `bash cluster/kill_worker.sh <PC2-IP>` (crash);
* `bash cluster/kill_worker.sh <PC2-IP> STOP` (freeze, caught by the 3 s heartbeat timeout);
* `taskkill /F /IM marketscale_worker.exe`;
* unplug PC2's network cable.

The coordinator prints `WORKER_DEAD ... requeued chunks [...]`, and the job still finishes. Then show
`sha256sum` of the output files against the sequential run. You can also kill the coordinator and restart it with
`bash cluster/run_coordinator.sh 3 --resume`; it continues from `ckpt/`.

**Benchmarks on the cluster.** Start workers with `--persistent` on all three PCs, then on PC1 run:
```bash
python3 scripts/bench_omp.py  --bin bin --data data/s1m.csv --threads 1,2,4,8 --reps 5 --out results/lab/part2 --label "<lab PC model>, N physical cores"
python3 scripts/bench_dist.py --mode cluster --port 5555 --bin bin --strong-data data/s3200k.csv \
   --weak-data 1:data/w1.csv,2:data/w2.csv,3:data/w3.csv --nodes 1,2,3 --reps 5 --out results/lab/part3 \
   --faults cmd:1:0.5,cmd:2:0.5 --fault-cmd "ssh <PC2> pkill -9 -f marketscale_worker" \
   --restart-cmd "ssh <PC2> 'cd ~/marketscale && nohup bash cluster/run_worker.sh --persistent >/dev/null 2>&1 &'"
python3 scripts/analyze.py --part2 results/lab/part2 --part3 results/lab/part3 --md results/lab/RESULTS.md
```
Without ssh, for example on Windows PCs, run the fault experiment by hand: start a job with
`run_coordinator.ps1`, kill the worker at about 50%, and repeat 5 times. Each run's `*_stats.json`
in `results/runs/` holds the timings and the recovery events.

## 7. How the implementation follows the Part 1 design

| Part 1 design item | Implementation |
|---|---|
| Order-aligned chunking, K = 32 | `order_aligned_bounds()`: each boundary moves past the end of an order, so no basket is ever split; the coordinator sends byte ranges, not data |
| Pass 1 local mining, scaled support floor(s·n_p) | `mine_local()`: L1 dense counters, L2 pairs, L3 triples whose 3 sub-pairs are locally frequent |
| Candidate union and broadcast of C_G | coordinator `build_candidates()`; `MSG_CANDS` is sent once per worker, with an FNV fingerprint that every Pass 2 result must echo |
| Pass 2 exact counts, ceil(s·N) | `count_candidates()`; the coordinator sums each chunk's counts once (chunk state DONE) |
| No locks on the hot path; barrier merge | each thread uses private tables, merged after the implicit barrier of `omp for` |
| 64-byte padded per-thread counters | `AlignedU64` with a stride rounded up to whole cache lines (`--p2mode padded`, the default) |
| schedule(dynamic) | every hot loop uses `schedule(runtime)`; `--schedule/--chunk` choose static, dynamic or guided |
| Dynamic pull queue across PCs | an idle worker gets the next PENDING chunk; in Pass 2 a worker gets the chunks it already parsed first (locality), then takes any remaining chunk |
| 1 s heartbeats, 3 missed beats = dead, TCP EOF as an extra signal | worker heartbeat thread; coordinator `--hb-timeout 3.0`; EOF/RST is detected immediately |
| Lease revocation, new epoch, exactly-once commits | a dead worker's IN_PROGRESS chunks go back to PENDING with epoch+1; results with a stale epoch, for the wrong pass, or for a chunk already DONE are discarded and counted |
| Coordinator checkpoint log | `--checkpoint DIR` stores each committed chunk result and `checkpoint.log`; `--resume` reloads them |

**Recorded design changes** (allowed by the brief when the reasons and evidence are recorded):
1. **Dense pair counting in Pass 1 L2.** Pass 1 now counts pairs in a per-thread upper-triangle array
   over the locally frequent items, instead of per-thread hash maps. Every thread's hash map ended up
   holding almost every pair, and merging them was serial. Evidence (`fix_l2`, 4 threads): L2 + merge
   went from 862 + 258 ms to 71 + 26 ms, and total speedup rose from 2.02x to 3.03x. Hash maps remain
   the fallback when more than 6,000 items are locally frequent (`--l2 hash` forces them).
2. **Parallel ingestion.** The file is split into order-aligned pieces that are read and parsed in
   parallel into a compact CSR store. Part 1 measured ingestion as about 17% of the serial runtime;
   it is now a parallel stage.
3. **L3 merge is sharded.** Thread t merges only the keys whose hash mod T equals t, so the merge needs no locks and runs in parallel.
4. **Lease expiry tied to the heartbeat.** A lease ends when its owner is declared dead (after 3 s
   without a heartbeat, or at once on a TCP close), instead of a separate 10 s timer. Heartbeats
   renewed leases in the Part 1 design anyway, so this is the same rule with a shorter, measured
   detection time.

## 8. Results measured in this container (single host, 4 vCPUs)

Full tables: `results/container/RESULTS.md`. Figures: `results/container/part2/*.png`, `results/container/part3/*.png`.

**Part 2**
* Setup: 10.39M rows, 5 runs per setting, medians. The sequential baseline took **4813 ms**.
* Best result: **3.34x at 4 threads (guided)**, efficiency 83.5% and Karp-Flatt e = 0.066. Static gave 3.30x and dynamic 3.15x.
* Scaling stops at 4 threads because the container has only 4 vCPUs. At 8 threads the speedup falls
  to 3.08x and e rises to about 0.23: the extra threads time-share cores, and the merge, union, rules
  and write steps stay serial.
* Schedules differ by less than 6%. Baskets in this data are independent and similar in size, so
  static scheduling is not badly imbalanced. Guided scheduling is fastest because it combines low
  scheduling overhead with a balanced finish.
* **False-sharing fix (`fix_p2`).** At 4 threads, Pass 2 counting took 608 ms with interleaved per-thread counters
  (false sharing), 618 ms with atomic shared counters, and **481 ms with 64-byte padded counters**, which is 21% faster.
  At 1 thread all three layouts are the same within noise, so the gain comes from removing
  cache-line contention.

**Part 3 (single-host simulation, 1 thread per worker)**
* Setup: 33.26M rows, K = 32, 5 runs per setting.

| Worker processes | Speedup vs 1 worker | Part 1 prediction | Efficiency |
|---:|---:|---:|---:|
| 2 | 1.98x | 1.70x | 99.1% |
| 3 | 2.85x | 2.23x | 95.1% |

* Estimated communication was about 0.4% of the wall time.
* Weak scaling (about 10.4M rows per worker): scaled efficiency was 103% at 2 workers and 104% at 3.
  The worker compute time summed over all workers stays near 16.5 s at 1, 2 and 3 workers, so the
  work divides almost perfectly.
* These numbers beat the Part 1 model because loopback TCP costs almost nothing and there is only
  one thread per worker. On real PCs the 1 Gbps LAN and 4 threads per node will lower them.
* **Faults** (3 workers, 5 runs each):

| Fault | Extra time | Detection time |
|---|---:|---:|
| Kill at 50% of Pass 1 | +31.6% | 2 ms (TCP close) |
| Kill at 50% of Pass 2 | +7.7% | 3 ms (TCP close) |
| Freeze (SIGSTOP) at 50% of Pass 1 | +48.1% | 3.08 s, within the ≤ 3.5 s target |

  Every faulty run produced byte-exact output.
* The Part 1 target was ≤ 15% extra time. It is met only in the Pass 2 kill case, and here is why.
  Once one of three workers dies halfway through, the remaining half of the job runs on 2 workers.
  That alone costs about 0.5 × (3/2 − 1) = 25% even if detection took no time. The survivors also
  have to re-read the dead worker's chunks. Explain this in the final report rather than hiding it.
  One improvement worth discussing is a replacement worker, which `--persistent` already supports:
  a restarted worker rejoins and gets leases.

## 9. Still to do by the team

* **Part 2 (due 14 Dec):** run `bench_omp.py` on a lab PC and state its physical core count. Write
  the 4-page progress report: Times New Roman 12 pt, title page listing all members.
* **Part 3 (due 21 Dec):** do the 3-PC runs (§6), the strong and weak scaling, and the live fault demo. Optionally use the real
  Instacart file. Then write the final report (≤ 12 pages), the contribution statement and the viva preparation.
* Keep committing to Git. The history is on GitHub at `owaifrajpoot/PDC-Project`, and teammates can be added as collaborators.

## 10. Limitations

* The coordinator is a single point of failure. A coordinator crash is handled only by restarting it with `--resume`, not live.
* Slow workers (stragglers) are not re-executed speculatively. Load balance comes only from over-decomposition (K = 32).
* Every node needs its own full copy of the dataset, since chunks are read from local disk.
* Byte order is little-endian on the wire, which suits x86 lab PCs. Messages are not authenticated, so use this only on a trusted lab LAN.

## 11. Acknowledgements

* **Dataset:** The Instacart Online Grocery Shopping Dataset 2017 (non-commercial research terms). The synthetic data comes from the Part 1 generator.
* **Algorithm:** A. Savasere, E. Omiecinski and S. Navathe, "An efficient algorithm for mining association rules in large databases", VLDB 1995 (SON).
  Karp-Flatt metric: A. H. Karp and H. P. Flatt, CACM 1990.
* **Libraries:** C++17 standard library, OpenMP, and POSIX sockets / Winsock2. Python uses numpy and matplotlib.
* **AI assistance:** The Part 2/3 code, scripts and this README were written with help from an AI
  assistant, Claude by Anthropic. The course rules require you to acknowledge this in your reports.
  Every member must be able to explain every part of the submitted code in the individual viva.
