#!/usr/bin/env python3
"""
MarketScale — Part 3 distributed benchmark (raw timing CSV).

Experiments (each repeated --reps times, interleaved rep by rep):
  baseline : sequential baseline on every dataset used (for speedup / Karp-Flatt)
  strong   : fixed dataset, 1..N worker nodes
  weak     : dataset grows with the node count (e.g. 10M rows per node)
  fault    : N nodes, one worker stopped mid-run; recovery overhead is compared with
             the fault-free strong run on the same node count
Every run's output is checked against the sequential SHA-256.

Two modes:
  --mode local    coordinator + worker processes on THIS machine (functional
                  single-host simulation; numbers are not multi-node results)
  --mode cluster  run on lab PC 1; workers were started on the PCs with
                  cluster/run_worker.sh --persistent; faults run --fault-cmd

Examples:
  # container / one PC
  python3 scripts/bench_dist.py --mode local --bin bin --strong-data data/s3200k.csv \
     --weak-data 1:data/s1m.csv,2:data/s2m.csv,3:data/s3m.csv --nodes 1,2,3 --threads 1 --reps 5
  # lab (on PC 1)
  python3 scripts/bench_dist.py --mode cluster --port 5555 --bin bin --strong-data data/order_products__prior.csv \
     --weak-data 1:data/w1.csv,2:data/w2.csv,3:data/w3.csv --nodes 1,2,3 --threads 4 --reps 5 \
     --faults cmd:1:0.5,cmd:2:0.5 --fault-cmd "ssh pc2 pkill -9 -f marketscale_worker" \
     --restart-cmd "ssh pc2 'cd ~/marketscale && nohup bash cluster/run_worker.sh --persistent >/dev/null 2>&1 &'"
"""
import argparse
import csv
import json
import os
import platform
import subprocess
import sys
import tempfile
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from run_local_cluster import run_cluster, sha256, exe  # noqa: E402

FIELDS = ["label", "mode", "experiment", "dataset", "total_rows", "nodes", "threads_per_worker", "rep", "fault",
          "total_ms", "chunking_ms", "pass1_wall_ms", "union_ms", "broadcast_ms", "pass2_wall_ms", "finalize_ms",
          "sum_worker_compute_ms", "sum_comm_overhead_ms", "sum_rtt_ms", "bytes_to_workers", "bytes_from_workers",
          "failures", "leases_reassigned", "stale_results_ignored", "detection_latency_s", "driver_wall_s",
          "output_matches_seq"]


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["local", "cluster"], default="local")
    ap.add_argument("--bin", default="bin")
    ap.add_argument("--strong-data", required=True)
    ap.add_argument("--weak-data", default="", help="nodes:path,... e.g. 1:w1.csv,2:w2.csv,3:w3.csv")
    ap.add_argument("--nodes", default="1,2,3")
    ap.add_argument("--threads", type=int, default=1, help="OpenMP threads per worker (local mode)")
    ap.add_argument("--support", type=float, default=0.001)
    ap.add_argument("--conf", type=float, default=0.2)
    ap.add_argument("--chunks", type=int, default=32)
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--faults", default="kill:2:1:0.5,kill:2:2:0.5,stop:2:1:0.5")
    ap.add_argument("--fault-nodes", type=int, default=3)
    ap.add_argument("--fault-cmd", default=None)
    ap.add_argument("--restart-cmd", default=None, help="cluster mode: command that restarts the killed worker")
    ap.add_argument("--port", type=int, default=5555)
    ap.add_argument("--experiments", default="baseline,strong,weak,fault")
    ap.add_argument("--out", default="results/part3")
    ap.add_argument("--label", default=platform.node())
    a = ap.parse_args()

    nodes = [int(x) for x in a.nodes.split(",")]
    weak = []
    if a.weak_data:
        for item in a.weak_data.split(","):
            n, p = item.split(":", 1)
            weak.append((int(n), p))
    exps = a.experiments.split(",")
    external = a.mode == "cluster"
    os.makedirs(a.out, exist_ok=True)

    datasets = [a.strong_data] + [p for _, p in weak]
    refs = {}
    with tempfile.TemporaryDirectory() as td:
        raw_path = os.path.join(a.out, "dist_raw.csv")
        f = open(raw_path, "w", newline="")
        w = csv.DictWriter(f, fieldnames=FIELDS)
        w.writeheader()

        def seq_run(ds, rep):
            pref = os.path.join(td, "seq")
            p = subprocess.run([exe(a.bin, "marketscale_seq"), ds, str(a.support), str(a.conf), "--out", pref],
                               capture_output=True, text=True, check=True)
            j = json.loads(p.stdout)
            shas = (sha256(pref + "_itemsets.csv"), sha256(pref + "_rules.csv"))
            if ds not in refs:
                refs[ds] = (shas, j["total_rows"])
            w.writerow({"label": a.label, "mode": a.mode, "experiment": "baseline", "dataset": os.path.basename(ds),
                        "total_rows": j["total_rows"], "nodes": 0, "threads_per_worker": 1, "rep": rep,
                        "total_ms": j["timings_ms"]["total_ms"], "output_matches_seq": shas == refs[ds][0]})
            f.flush()
            print(f"rep {rep} baseline {os.path.basename(ds)} {j['timings_ms']['total_ms']:.0f} ms", flush=True)

        def dist_run(exp, ds, n, rep, fault=None):
            if ds not in refs:
                seq_run(ds, 0)  # reference output (rep 0 = not a timing sample)
            info = run_cluster(a.bin, ds, a.support, a.conf, workers=n, threads=a.threads, chunks=a.chunks,
                               fault=fault, workdir=os.path.join(td, "run"), external=external,
                               port=a.port if external else None, fault_cmd=a.fault_cmd)
            s = info["stats"]
            row = {"label": a.label, "mode": a.mode, "experiment": exp, "dataset": os.path.basename(ds),
                   "total_rows": s["total_rows"], "nodes": n,
                   "threads_per_worker": (s["workers"][0]["threads"] if s["workers"] else a.threads),
                   "rep": rep, "fault": fault or "", "detection_latency_s": info["detection_latency_s"],
                   "driver_wall_s": round(info["driver_wall_s"], 4),
                   "output_matches_seq": (info["itemsets_sha256"], info["rules_sha256"]) == refs[ds][0]}
            row.update({k: v for k, v in s["timings_ms"].items() if k in FIELDS})
            row.update({k: v for k, v in s["lease_summary"].items() if k in FIELDS})
            row.update({k: v for k, v in s["fault_tolerance"].items() if k in FIELDS})
            w.writerow(row)
            f.flush()
            print(f"rep {rep} {exp:6s} {os.path.basename(ds)} nodes={n} fault={fault or '-':14s} "
                  f"{row['total_ms']:.0f} ms match={row['output_matches_seq']}", flush=True)
            if fault and external and a.restart_cmd:
                subprocess.run(a.restart_cmd, shell=True)
                time.sleep(3)

        for rep in range(1, a.reps + 1):
            if "baseline" in exps:
                for ds in dict.fromkeys(datasets):
                    seq_run(ds, rep)
            if "strong" in exps:
                for n in nodes:
                    dist_run("strong", a.strong_data, n, rep)
            if "weak" in exps:
                for n, ds in weak:
                    dist_run("weak", ds, n, rep)
            if "fault" in exps:
                for fault in a.faults.split(","):
                    if fault:
                        dist_run("fault", a.strong_data, a.fault_nodes, rep, fault)
        f.close()
    env = {"label": a.label, "mode": a.mode, "platform": platform.platform(), "logical_cpus": os.cpu_count(),
           "threads_per_worker": a.threads, "chunks": a.chunks, "support": a.support, "conf": a.conf,
           "reps": a.reps, "finished": time.strftime("%Y-%m-%d %H:%M:%S"),
           "note": ("single-host simulation: all workers share one machine's CPUs, memory bus and loopback network"
                    if a.mode == "local" else "multi-node lab cluster")}
    with open(os.path.join(a.out, "environment.json"), "w") as fe:
        json.dump(env, fe, indent=2)
    print("raw data ->", raw_path)


if __name__ == "__main__":
    main()
