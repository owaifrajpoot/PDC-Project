#!/usr/bin/env python3
"""
MarketScale — correctness test suite (Parts 2 and 3)

  A. Oracle tests: the Part 1 ground-truth dataset plus random small datasets are
     mined by an independent Python brute-force oracle (all k-combinations), and
     the sequential, OpenMP (every thread count / schedule / counter layout) and
     distributed (3 localhost workers, several chunk counts) outputs must match it
     exactly: same itemsets, same support counts, same rules (conf/lift to 6 dp).
  B. Equivalence on a generated dataset: sequential, OpenMP, distributed and the
     untouched Part 1 prototype must produce byte-identical CSV files (SHA-256).
  C. Edge cases: header-only file, a single order, CRLF line endings, malformed
     rows, more chunks than orders.
  D. Fault tolerance: worker crash (SIGKILL) and freeze (SIGSTOP) at 50% of
     Pass 1 / Pass 2, and a coordinator crash + --resume; output must still be
     byte-identical to the sequential baseline.

Usage:
  python3 tests/test_correctness.py --bin bin --data data/s100k.csv \
      [--prototype bin/part1_prototype] [--report results/correctness_report.json] [--skip-faults]
"""
import argparse
import csv
import itertools
import json
import math
import os
import random
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, "..", "scripts"))
from run_local_cluster import run_cluster, sha256, exe  # noqa: E402


# --------------------------------------------------------------------------- oracle
def read_baskets(csv_path):
    baskets, cur, cur_set = [], None, set()
    with open(csv_path, newline="") as f:
        for line in f:
            parts = line.strip().split(",")
            if len(parts) < 2 or not parts[0].isdigit() or not parts[1].isdigit():
                continue
            oid, pid = int(parts[0]), int(parts[1])
            if oid != cur:
                if cur_set:
                    baskets.append(sorted(cur_set))
                cur, cur_set = oid, {pid}
            else:
                cur_set.add(pid)
    if cur_set:
        baskets.append(sorted(cur_set))
    return baskets


def brute_force_oracle(csv_path, s, min_conf):
    baskets = read_baskets(csv_path)
    N = len(baskets)
    min_sup = max(1, math.ceil(s * N))
    counts = {1: {}, 2: {}, 3: {}}
    for b in baskets:
        for k in (1, 2, 3):
            for comb in itertools.combinations(b, k):
                counts[k][comb] = counts[k].get(comb, 0) + 1
    freq = {k: {c: n for c, n in counts[k].items() if n >= min_sup} for k in (1, 2, 3)}
    rules = []
    for (a, b), sab in freq[2].items():
        for ant, cons in (((a,), b), ((b,), a)):
            conf = sab / freq[1][ant]
            lift = conf / (freq[1][(cons,)] / N)
            if conf >= min_conf:
                rules.append((ant, cons, sab, round(conf, 6), round(lift, 6)))
    for (a, b, c), sabc in freq[3].items():
        for ant, cons in (((a, b), c), ((a, c), b), ((b, c), a)):
            conf = sabc / freq[2][ant]
            lift = conf / (freq[1][(cons,)] / N)
            if conf >= min_conf:
                rules.append((ant, cons, sabc, round(conf, 6), round(lift, 6)))
    return freq, sorted(rules)


def load_output(prefix):
    freq = {1: {}, 2: {}, 3: {}}
    with open(prefix + "_itemsets.csv") as f:
        for row in csv.DictReader(f):
            freq[int(row["k"])][tuple(int(x) for x in row["items"].split(";"))] = int(row["support_count"])
    rules = []
    with open(prefix + "_rules.csv") as f:
        for row in csv.DictReader(f):
            rules.append((tuple(int(x) for x in row["antecedent"].split(";")), int(row["consequent"]),
                          int(row["support_count"]), round(float(row["confidence"]), 6), round(float(row["lift"]), 6)))
    return freq, sorted(rules)


# --------------------------------------------------------------------------- helpers
def write_csv(path, orders, crlf=False, junk=False):
    nl = "\r\n" if crlf else "\n"
    with open(path, "w", newline="") as f:
        f.write("order_id,product_id,add_to_cart_order,reordered" + nl)
        for oid, items in enumerate(orders, start=1):
            for pos, pid in enumerate(items, start=1):
                f.write(f"{oid},{pid},{pos},1{nl}")
                if junk and pos == 1 and oid % 7 == 0:
                    f.write("garbage,row,without,numbers" + nl + nl)


def run_single(binary, csv_path, s, c, prefix, extra=()):
    cmd = [binary, csv_path, str(s), str(c), "--out", prefix] + list(extra)
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)} failed: {p.stderr}")
    return json.loads(p.stdout)


class Report:
    def __init__(self):
        self.tests = []

    def add(self, group, name, passed, **extra):
        self.tests.append({"group": group, "test": name, "passed": bool(passed), **extra})
        print(f"[{'PASS' if passed else 'FAIL'}] {group}: {name}" + (f"  {extra}" if extra and not passed else ""))

    @property
    def all_passed(self):
        return all(t["passed"] for t in self.tests)


def single_node_configs():
    cfgs = [("seq", "marketscale_seq", ["--partitions", str(p)]) for p in (1, 3, 8)]
    for t in (1, 2, 4, 8):
        for sch in ("static", "dynamic", "guided"):
            cfgs.append((f"omp T={t} {sch}", "marketscale_omp", ["--threads", str(t), "--schedule", sch]))
    for mode in ("interleaved", "atomic"):
        cfgs.append((f"omp T=4 p2mode={mode}", "marketscale_omp", ["--threads", "4", "--p2mode", mode]))
    cfgs.append(("omp T=4 l2=hash", "marketscale_omp", ["--threads", "4", "--l2", "hash"]))
    cfgs.append(("omp T=4 dynamic,1 P=5", "marketscale_omp", ["--threads", "4", "--schedule", "dynamic", "--chunk", "1", "--partitions", "5"]))
    return cfgs


def oracle_group(rep, args, td, name, csv_path, s, c, dist_chunks=(1, 5, 32)):
    ofreq, orules = brute_force_oracle(csv_path, s, c)
    exp = {"F1": len(ofreq[1]), "F2": len(ofreq[2]), "F3": len(ofreq[3]), "rules": len(orules)}
    for label, b, extra in single_node_configs():
        pref = os.path.join(td, "o")
        run_single(exe(args.bin, b), csv_path, s, c, pref, extra)
        f, r = load_output(pref)
        rep.add("A-oracle", f"{name} | {label}", f == ofreq and r == orules, **exp)
    for K in dist_chunks:
        info = run_cluster(args.bin, csv_path, s, c, workers=3, threads=2, chunks=K, workdir=os.path.join(td, f"c{K}"))
        f, r = load_output(info["out_prefix"])
        rep.add("A-oracle", f"{name} | distributed 3 workers K={K}", f == ofreq and r == orules, **exp)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="bin")
    ap.add_argument("--data", required=True, help="generated dataset for equivalence + fault tests")
    ap.add_argument("--support", type=float, default=0.005)
    ap.add_argument("--conf", type=float, default=0.2)
    ap.add_argument("--prototype", default=None, help="compiled Part 1 prototype (optional)")
    ap.add_argument("--report", default="results/correctness_report.json")
    ap.add_argument("--skip-faults", action="store_true")
    args = ap.parse_args()
    rep = Report()
    t0 = time.time()

    with tempfile.TemporaryDirectory() as td:
        # ---------------- A. oracle tests
        gt = [[1, 2, 3, 4], [1, 2, 3], [1, 2, 5], [2, 3, 4], [1, 3, 4], [1, 2, 3, 6], [1, 2, 4], [2, 3, 5],
              [1, 2, 3], [1, 4, 5], [1, 2, 3, 5], [2, 3, 6], [1, 2, 3], [3, 4, 5], [1, 2, 4], [1, 2, 3, 4],
              [2, 4, 5], [1, 3, 5], [1, 2, 3], [2, 3, 4], [1, 2, 6], [1, 2, 3], [2, 3, 4], [1, 2, 3, 5]]
        p = os.path.join(td, "gt.csv")
        write_csv(p, gt)
        oracle_group(rep, args, td, "Part1 ground truth s=0.25", p, 0.25, 0.60)

        rng = random.Random(426)
        for i, (n, items, s) in enumerate([(400, 25, 0.05), (1500, 60, 0.02), (900, 15, 0.10)]):
            orders = []
            for _ in range(n):
                k = rng.randint(1, 12)
                # skewed item popularity + an occasional duplicate item inside a basket
                b = [min(items, int(rng.paretovariate(1.2))) for _ in range(k)]
                orders.append(b)
            p = os.path.join(td, f"rand{i}.csv")
            write_csv(p, orders)
            oracle_group(rep, args, td, f"random#{i} n={n} s={s}", p, s, 0.3)

        # ---------------- C. edge cases (vs oracle)
        edge = {
            "header only": [],
            "single order": [[5, 3, 9, 3]],
            "CRLF line endings": gt,
            "malformed rows skipped": gt,
        }
        for name, orders in edge.items():
            p = os.path.join(td, "edge.csv")
            write_csv(p, orders, crlf=(name == "CRLF line endings"), junk=(name == "malformed rows skipped"))
            ofreq, orules = brute_force_oracle(p, 0.25, 0.6)
            ok = True
            for label, b, extra in [("seq", "marketscale_seq", []), ("omp T=4", "marketscale_omp", ["--threads", "4"])]:
                pref = os.path.join(td, "e")
                run_single(exe(args.bin, b), p, 0.25, 0.6, pref, extra)
                ok &= load_output(pref) == (ofreq, orules)
            info = run_cluster(args.bin, p, 0.25, 0.6, workers=3, threads=1, chunks=8, workdir=os.path.join(td, "edge"))
            ok &= load_output(info["out_prefix"]) == (ofreq, orules)
            rep.add("C-edge", f"{name} (seq, omp, distributed K=8 > orders)", ok)

        # ---------------- B. equivalence on the generated dataset
        ref = os.path.join(td, "ref")
        seq_json = run_single(exe(args.bin, "marketscale_seq"), args.data, args.support, args.conf, ref)
        ref_sha = (sha256(ref + "_itemsets.csv"), sha256(ref + "_rules.csv"))
        if args.prototype:
            pref = os.path.join(td, "proto")
            subprocess.run([args.prototype, args.data, str(args.support), str(args.conf), "8", pref],
                           capture_output=True, check=True)
            rep.add("B-equivalence", "Part 1 prototype (unchanged) == new sequential baseline",
                    (sha256(pref + "_itemsets.csv"), sha256(pref + "_rules.csv")) == ref_sha)
        for t in (1, 2, 4, 8):
            for sch in ("static", "dynamic", "guided"):
                pref = os.path.join(td, "x")
                run_single(exe(args.bin, "marketscale_omp"), args.data, args.support, args.conf, pref,
                           ["--threads", str(t), "--schedule", sch])
                rep.add("B-equivalence", f"omp T={t} {sch} == sequential",
                        (sha256(pref + "_itemsets.csv"), sha256(pref + "_rules.csv")) == ref_sha)
        for w in (1, 2, 3):
            info = run_cluster(args.bin, args.data, args.support, args.conf, workers=w, threads=1, chunks=32,
                               workdir=os.path.join(td, f"eq{w}"))
            rep.add("B-equivalence", f"distributed {w} worker(s) == sequential",
                    (info["itemsets_sha256"], info["rules_sha256"]) == ref_sha)

        # ---------------- D. fault tolerance
        if not args.skip_faults:
            for fault, label in [("kill:2:1:0.5", "SIGKILL worker 2 at 50% of Pass 1"),
                                 ("kill:2:2:0.5", "SIGKILL worker 2 at 50% of Pass 2"),
                                 ("stop:2:1:0.5", "SIGSTOP (freeze) worker 2 at 50% of Pass 1 -> heartbeat timeout"),
                                 ("coord:2:0.5", "SIGKILL coordinator at 50% of Pass 2 -> restart with --resume")]:
                info = run_cluster(args.bin, args.data, args.support, args.conf, workers=3, threads=1, chunks=32,
                                   fault=fault, workdir=os.path.join(td, "f" + fault.replace(":", "_")))
                ft = info["stats"]["fault_tolerance"]
                same = (info["itemsets_sha256"], info["rules_sha256"]) == ref_sha
                recovered = fault.startswith("coord") or (ft["failures"] == 1 and ft["leases_reassigned"] >= 1)
                rep.add("D-fault", label, same and recovered,
                        detection_latency_s=info["detection_latency_s"], failures=ft["failures"],
                        leases_reassigned=ft["leases_reassigned"], output_identical=same)

    out = {"all_passed": rep.all_passed, "n_tests": len(rep.tests),
           "n_failed": sum(not t["passed"] for t in rep.tests), "duration_s": round(time.time() - t0, 1),
           "dataset": args.data, "support": args.support, "conf": args.conf,
           "reference_sha256": {"itemsets": ref_sha[0], "rules": ref_sha[1]},
           "baseline_counts": {k: seq_json[k] for k in ("total_rows", "total_baskets", "frequent_k1", "frequent_k2",
                                                         "frequent_k3", "association_rules")},
           "tests": rep.tests}
    os.makedirs(os.path.dirname(os.path.abspath(args.report)), exist_ok=True)
    with open(args.report, "w") as f:
        json.dump(out, f, indent=2)
    print(f"\n{len(rep.tests) - out['n_failed']}/{len(rep.tests)} tests passed in {out['duration_s']} s -> {args.report}")
    sys.exit(0 if rep.all_passed else 1)


if __name__ == "__main__":
    main()
