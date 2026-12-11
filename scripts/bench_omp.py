#!/usr/bin/env python3
"""
MarketScale — Part 2 single-node benchmark (raw timing CSV).

Experiments (each configuration repeated --reps times, default 5; runs are
interleaved rep by rep so that slow drift of the machine affects all configs alike):
  baseline   : marketscale_seq (sequential baseline)
  scaling    : marketscale_omp, threads x schedule (static / dynamic / guided)
  fix_p2     : Pass 2 counter layout: atomic shared / interleaved (false sharing) / padded (fix)
  fix_l2     : Pass 1 pair counting: per-thread hash maps (prototype) / dense triangle (fix)
Every run's output is checked against the sequential SHA-256.

Usage:
  python3 scripts/bench_omp.py --bin bin --data data/s1m.csv --support 0.001 --conf 0.2 \
      --threads 1,2,4,8 --reps 5 --out results/part2 --label "container-4vCPU"
"""
import argparse
import csv
import hashlib
import json
import os
import platform
import subprocess
import sys
import tempfile
import time

FIELDS = ["label", "experiment", "program", "threads", "schedule", "chunk", "p2mode", "l2", "rep",
          "total_ms", "ingest_ms", "pass1_total_ms", "pass1_l1_ms", "pass1_l2_ms", "pass1_l3_ms", "pass1_merge_ms",
          "pass1_union_ms", "pass2_total_ms", "pass2_count_ms", "pass2_reduce_ms", "rules_ms", "write_ms",
          "peak_rss_mb", "total_rows", "total_baskets", "candidates", "association_rules", "output_matches_seq"]


def sha(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        h.update(f.read())
    return h.hexdigest()


def environment(bin_dir):
    env = {"platform": platform.platform(), "python": sys.version.split()[0], "logical_cpus": os.cpu_count()}
    try:
        env["compiler"] = subprocess.run(["g++", "--version"], capture_output=True, text=True).stdout.splitlines()[0]
    except Exception:
        env["compiler"] = "unknown"
    if sys.platform.startswith("linux"):
        try:
            out = subprocess.run(["lscpu"], capture_output=True, text=True).stdout
            for line in out.splitlines():
                k, _, v = line.partition(":")
                if k.strip() in ("Model name", "CPU(s)", "Thread(s) per core", "Core(s) per socket", "Socket(s)",
                                 "Hypervisor vendor", "L2 cache", "L3 cache"):
                    env[k.strip()] = v.strip()
        except Exception:
            pass
        try:
            with open("/proc/meminfo") as f:
                env["MemTotal"] = f.readline().split(":")[1].strip()
        except Exception:
            pass
    return env


def run(binary, data, s, c, prefix, extra):
    cmd = [binary, data, str(s), str(c), "--out", prefix] + extra
    p = subprocess.run(cmd, capture_output=True, text=True)
    if p.returncode != 0:
        raise RuntimeError(f"{' '.join(cmd)}\n{p.stderr}")
    return json.loads(p.stdout)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--bin", default="bin")
    ap.add_argument("--data", required=True)
    ap.add_argument("--support", type=float, default=0.001)
    ap.add_argument("--conf", type=float, default=0.2)
    ap.add_argument("--threads", default="1,2,4,8")
    ap.add_argument("--schedules", default="static,dynamic,guided")
    ap.add_argument("--fix-threads", default=None, help="thread counts for the fix experiments (default: --threads)")
    ap.add_argument("--reps", type=int, default=5)
    ap.add_argument("--experiments", default="baseline,scaling,fix_p2,fix_l2")
    ap.add_argument("--out", default="results/part2")
    ap.add_argument("--label", default=platform.node())
    a = ap.parse_args()

    ext = ".exe" if os.name == "nt" else ""
    seq_bin = os.path.join(a.bin, "marketscale_seq" + ext)
    omp_bin = os.path.join(a.bin, "marketscale_omp" + ext)
    threads = [int(x) for x in a.threads.split(",")]
    fix_threads = [int(x) for x in (a.fix_threads or a.threads).split(",")]
    exps = a.experiments.split(",")
    os.makedirs(a.out, exist_ok=True)

    configs = []  # (experiment, program, binary, threads, schedule, chunk, p2mode, l2)
    if "baseline" in exps:
        configs.append(("baseline", "seq", seq_bin, 1, "none", 0, "padded", "dense"))
    if "scaling" in exps:
        for t in threads:
            for sch in a.schedules.split(","):
                configs.append(("scaling", "omp", omp_bin, t, sch, 0, "padded", "dense"))
    if "fix_p2" in exps:
        for t in fix_threads:
            for m in ("atomic", "interleaved", "padded"):
                configs.append(("fix_p2", "omp", omp_bin, t, "dynamic", 0, m, "dense"))
    if "fix_l2" in exps:
        for t in fix_threads:
            for l2 in ("hash", "dense"):
                configs.append(("fix_l2", "omp", omp_bin, t, "dynamic", 0, "padded", l2))

    env = environment(a.bin)
    env.update({"label": a.label, "dataset": os.path.abspath(a.data), "support": a.support, "conf": a.conf,
                "reps": a.reps, "started": time.strftime("%Y-%m-%d %H:%M:%S")})
    with tempfile.TemporaryDirectory() as td:
        ref = os.path.join(td, "ref")
        run(seq_bin, a.data, a.support, a.conf, ref, [])
        ref_sha = (sha(ref + "_itemsets.csv"), sha(ref + "_rules.csv"))
        env["reference_sha256"] = {"itemsets": ref_sha[0], "rules": ref_sha[1]}
        raw_path = os.path.join(a.out, "omp_raw.csv")
        with open(raw_path, "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=FIELDS)
            w.writeheader()
            total = len(configs) * a.reps
            done = 0
            for rep in range(1, a.reps + 1):
                for (exp, prog, b, t, sch, ch, p2, l2) in configs:
                    extra = [] if prog == "seq" else ["--threads", str(t), "--schedule", sch, "--p2mode", p2, "--l2", l2]
                    if ch:
                        extra += ["--chunk", str(ch)]
                    pref = os.path.join(td, "run")
                    j = run(b, a.data, a.support, a.conf, pref, extra)
                    tm = j["timings_ms"]
                    row = {"label": a.label, "experiment": exp, "program": prog, "threads": t, "schedule": sch,
                           "chunk": ch, "p2mode": p2, "l2": l2, "rep": rep,
                           "peak_rss_mb": j["peak_rss_mb"], "total_rows": j["total_rows"],
                           "total_baskets": j["total_baskets"],
                           "candidates": j["candidates_k1"] + j["candidates_k2"] + j["candidates_k3"],
                           "association_rules": j["association_rules"],
                           "output_matches_seq": (sha(pref + "_itemsets.csv"), sha(pref + "_rules.csv")) == ref_sha}
                    for k in FIELDS:
                        if k in tm:
                            row[k] = tm[k]
                    w.writerow(row)
                    f.flush()
                    done += 1
                    print(f"[{done}/{total}] rep {rep} {exp:8s} {prog} T={t} {sch:7s} p2={p2:11s} l2={l2:5s} "
                          f"{tm['total_ms']:9.1f} ms  match={row['output_matches_seq']}", flush=True)
    env["finished"] = time.strftime("%Y-%m-%d %H:%M:%S")
    with open(os.path.join(a.out, "environment.json"), "w") as f:
        json.dump(env, f, indent=2)
    print("raw data ->", raw_path)


if __name__ == "__main__":
    main()
