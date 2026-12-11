#!/usr/bin/env python3
"""
MarketScale — analysis of the raw timing CSVs (Parts 2 and 3).

Reads omp_raw.csv (Part 2) and/or dist_raw.csv (Part 3), computes medians over
the repetitions, speedup, efficiency and the Karp-Flatt metric, compares them
with the Part 1 predictions, and writes summary CSVs, a Markdown summary and
PNG figures. Nothing is invented: every number comes from the raw CSV.

Usage:
  python3 scripts/analyze.py --part2 results/part2 [--part3 results/part3]

Metrics
  speedup  S(p) = T_seq / T_p           (T_seq = median of the sequential baseline)
  efficiency E(p) = S(p) / p
  Karp-Flatt e(p) = (1/S - 1/p) / (1 - 1/p),  p > 1  (experimentally determined serial fraction)
  weak scaling: scaled efficiency E_w(n) = T(1 node, 1 unit) / T(n nodes, n units)
  communication estimate (Part 3): T_comm ~ sum over leases of (round-trip - worker time) / nodes
                                    + candidate broadcast time
"""
import argparse
import csv
import json
import os
import statistics as st
from collections import defaultdict

# Part 1 predictions (CCP_Part1 .../performance_predictions.json, report Section 7)
PART1 = {
    "amdahl_fs_seq_io": 0.1759,
    "amdahl_fs_par_io": 0.05,
    "node_speedup_pred": {1: 1.0, 2: 1.70, 3: 2.23},
    "gustafson_node_pred": {1: 1.0, 2: 1.95, 3: 2.90},
    "targets": {"omp_4T_speedup": 3.0, "omp_4T_eff": 0.75, "nodes3_vs_1node": 2.1, "weak_eff": 0.75,
                "comm_pct": 5.0, "detect_s": 3.5, "recovery_overhead_pct": 15.0},
}

BLUE, ORANGE, AQUA, YELLOW, GRAY, INK, GRID = "#257de0", "#f47230", "#00b894", "#f2a600", "#8a8a8a", "#1f1f1f", "#e7e7e7"


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def med(v):
    v = [x for x in v if x is not None]
    return st.median(v) if v else None


def iqr(v):
    v = sorted(x for x in v if x is not None)
    if len(v) < 4:
        return (v[0], v[-1]) if v else (None, None)
    q = st.quantiles(v, n=4)
    return q[0], q[2]


def karp_flatt(S, p):
    if S is None or p <= 1:
        return None
    return (1.0 / S - 1.0 / p) / (1.0 - 1.0 / p)


def amdahl(fs, p):
    return 1.0 / (fs + (1.0 - fs) / p)


def read_csv(path):
    with open(path, newline="") as f:
        return list(csv.DictReader(f))


def write_csv(path, rows):
    if not rows:
        return
    keys = list(rows[0].keys())
    with open(path, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys)
        w.writeheader()
        for r in rows:
            w.writerow({k: (round(v, 4) if isinstance(v, float) else v) for k, v in r.items()})


def setup_mpl():
    import matplotlib
    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.edgecolor": "#c2c2c2",
                         "axes.linewidth": 0.8, "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.6,
                         "axes.spines.top": False, "axes.spines.right": False, "xtick.color": INK,
                         "ytick.color": INK, "axes.labelcolor": INK, "legend.frameon": False,
                         "figure.dpi": 150, "savefig.bbox": "tight"})
    return plt


# =========================================================================== Part 2
def analyze_part2(d, md):
    rows = read_csv(os.path.join(d, "omp_raw.csv"))
    env = {}
    if os.path.exists(os.path.join(d, "environment.json")):
        env = json.load(open(os.path.join(d, "environment.json")))
    rows = [r for r in rows if int(r["rep"]) >= 1]
    groups = defaultdict(list)
    for r in rows:
        key = (r["experiment"], r["program"], int(r["threads"]), r["schedule"], r["p2mode"], r["l2"])
        groups[key].append(r)
    seq = med([fnum(r["total_ms"]) for r in rows if r["experiment"] == "baseline"])
    stage_keys = ["ingest_ms", "pass1_l1_ms", "pass1_l2_ms", "pass1_l3_ms", "pass1_merge_ms", "pass1_union_ms",
                  "pass2_count_ms", "pass2_reduce_ms", "rules_ms", "write_ms"]
    summary = []
    for key, rs in sorted(groups.items(), key=lambda kv: (kv[0][0], kv[0][2], kv[0][3], kv[0][4], kv[0][5])):
        exp, prog, t, sch, p2, l2 = key
        tot = [fnum(r["total_ms"]) for r in rs]
        m = med(tot)
        q1, q3 = iqr(tot)
        S = seq / m if seq and m else None
        row = {"experiment": exp, "program": prog, "threads": t, "schedule": sch, "p2mode": p2, "l2": l2,
               "reps": len(rs), "median_total_ms": m, "min_ms": min(tot), "max_ms": max(tot), "iqr_q1_ms": q1,
               "iqr_q3_ms": q3, "speedup_vs_seq": S, "efficiency": (S / t if S else None),
               "karp_flatt": karp_flatt(S, t), "all_outputs_match": all(r["output_matches_seq"] == "True" for r in rs)}
        for k in stage_keys + ["pass1_total_ms", "pass2_total_ms"]:
            row["median_" + k] = med([fnum(r.get(k)) for r in rs])
        summary.append(row)
    write_csv(os.path.join(d, "omp_summary.csv"), summary)

    # ---------------- markdown
    md.append("## Part 2 — single-node results\n")
    md.append(f"Machine: {env.get('label', '?')} — {env.get('Model name', '?')}, {env.get('CPU(s)', env.get('logical_cpus', '?'))} logical CPUs "
              f"({env.get('Core(s) per socket', '?')} cores/socket x {env.get('Socket(s)', '?')} socket, {env.get('Thread(s) per core', '?')} thread/core"
              f"{', hypervisor ' + env['Hypervisor vendor'] if env.get('Hypervisor vendor') else ''}), {env.get('MemTotal', '?')} RAM, {env.get('compiler', '?')}.  ")
    first = rows[0]
    md.append(f"Dataset: `{os.path.basename(env.get('dataset', '?'))}` — {int(first['total_rows']):,} rows, {int(first['total_baskets']):,} baskets; "
              f"s = {env.get('support')}, c = {env.get('conf')}; {env.get('reps')} repetitions per configuration, median reported.  ")
    md.append(f"Sequential baseline median: **{seq:.1f} ms**. All {len(rows)} runs produced output identical to the baseline: "
              f"**{all(r['output_matches_seq'] == 'True' for r in rows)}**.\n")
    md.append("### Scaling and scheduling (Pass 2 padded counters, dense L2)\n")
    md.append("| threads | schedule | median ms | IQR ms | speedup | efficiency | Karp-Flatt e | Amdahl (Part 1, f=0.05) |")
    md.append("|---:|---|---:|---|---:|---:|---:|---:|")
    for r in summary:
        if r["experiment"] != "scaling":
            continue
        kf = f"{r['karp_flatt']:.3f}" if r["karp_flatt"] is not None else "–"
        md.append(f"| {r['threads']} | {r['schedule']} | {r['median_total_ms']:.1f} | {r['iqr_q1_ms']:.0f}–{r['iqr_q3_ms']:.0f} | "
                  f"{r['speedup_vs_seq']:.2f}x | {r['efficiency'] * 100:.1f}% | {kf} | {amdahl(0.05, r['threads']):.2f}x |")
    for exp, title, field in (("fix_p2", "Performance fix 1 — Pass 2 counters (false sharing / contention)", "p2mode"),
                              ("fix_l2", "Performance fix 2 — Pass 1 pair counting (per-thread hash maps vs dense triangle)", "l2")):
        sel = [r for r in summary if r["experiment"] == exp]
        if not sel:
            continue
        md.append(f"\n### {title}\n")
        md.append(f"| threads | {field} | median total ms | median Pass 2 count ms | median Pass 1 L2 ms | median merge ms | speedup vs seq |")
        md.append("|---:|---|---:|---:|---:|---:|---:|")
        for r in sel:
            md.append(f"| {r['threads']} | {r[field]} | {r['median_total_ms']:.1f} | {r['median_pass2_count_ms']:.1f} | "
                      f"{r['median_pass1_l2_ms']:.1f} | {r['median_pass1_merge_ms']:.1f} | {r['speedup_vs_seq']:.2f}x |")
    md.append("")

    # ---------------- figures
    plt = setup_mpl()
    sc = [r for r in summary if r["experiment"] == "scaling"]
    ts = sorted({r["threads"] for r in sc})
    fig, ax = plt.subplots(figsize=(6.4, 4.2))
    ax.plot(ts, ts, color=GRAY, lw=1.2, ls=":", label="ideal")
    ax.plot(ts, [amdahl(0.05, t) for t in ts], color=GRAY, lw=1.2, ls="--", label="Amdahl, Part 1 f=0.05")
    ax.plot(ts, [amdahl(0.1759, t) for t in ts], color=GRAY, lw=1.2, ls="-.", label="Amdahl, Part 1 f=0.176")
    for sch, col, mk in (("static", BLUE, "o"), ("dynamic", ORANGE, "s"), ("guided", AQUA, "^")):
        pts = sorted((r["threads"], r["speedup_vs_seq"]) for r in sc if r["schedule"] == sch)
        if pts:
            ax.plot([p[0] for p in pts], [p[1] for p in pts], color=col, lw=2, marker=mk, ms=7,
                    markeredgecolor="white", markeredgewidth=1.5, label=sch)
    ax.set_xlabel("OpenMP threads")
    ax.set_ylabel("speedup vs sequential baseline")
    ax.set_xticks(ts)
    ax.set_title(f"Part 2 strong scaling (median of {env.get('reps', 5)} runs)\n{env.get('label', '')}", fontsize=10, color=INK)
    ax.legend(loc="upper left", fontsize=8)
    fig.savefig(os.path.join(d, "fig_part2_speedup.png"))
    plt.close(fig)

    # stage breakdown per thread count (dynamic schedule)
    dyn = sorted((r for r in sc if r["schedule"] == "dynamic"), key=lambda r: r["threads"])
    seqrow = next((r for r in summary if r["experiment"] == "baseline"), None)
    bars = ([("seq", seqrow)] if seqrow else []) + [(f"{r['threads']}T", r) for r in dyn]
    if bars:
        comps = [("ingest", ["median_ingest_ms"], BLUE), ("Pass 1 mining", ["median_pass1_l1_ms", "median_pass1_l2_ms", "median_pass1_l3_ms"], ORANGE),
                 ("Pass 2 counting", ["median_pass2_count_ms"], AQUA),
                 ("serial: merge+union+reduce+rules+write", ["median_pass1_merge_ms", "median_pass1_union_ms", "median_pass2_reduce_ms", "median_rules_ms", "median_write_ms"], YELLOW)]
        fig, ax = plt.subplots(figsize=(6.4, 4.0))
        x = range(len(bars))
        bottom = [0.0] * len(bars)
        for name, ks, col in comps:
            vals = [sum((r.get(k) or 0) for k in ks) for _, r in bars]
            ax.bar(x, vals, bottom=bottom, color=col, edgecolor="white", linewidth=1.5, width=0.6, label=name)
            bottom = [b + v for b, v in zip(bottom, vals)]
        ax.set_xticks(list(x))
        ax.set_xticklabels([b[0] for b in bars])
        ax.set_ylabel("median time (ms)")
        ax.set_title("Where the time goes (dynamic schedule)", fontsize=10, color=INK)
        ax.legend(fontsize=8)
        ax.grid(axis="x", visible=False)
        fig.savefig(os.path.join(d, "fig_part2_breakdown.png"))
        plt.close(fig)

    # before/after fixes
    for exp, field, order, cols, fname, ylab in (
            ("fix_p2", "p2mode", ["atomic", "interleaved", "padded"], [ORANGE, YELLOW, BLUE], "fig_part2_fix_p2.png", "median Pass 2 counting time (ms)"),
            ("fix_l2", "l2", ["hash", "dense"], [ORANGE, BLUE], "fig_part2_fix_l2.png", "median Pass 1 L2 + merge time (ms)")):
        sel = [r for r in summary if r["experiment"] == exp]
        if not sel:
            continue
        tsel = sorted({r["threads"] for r in sel})
        fig, ax = plt.subplots(figsize=(6.4, 3.8))
        wbar = 0.8 / len(order)
        for i, (mode, col) in enumerate(zip(order, cols)):
            vals = []
            for t in tsel:
                r = next((r for r in sel if r["threads"] == t and r[field] == mode), None)
                if r is None:
                    vals.append(0)
                elif exp == "fix_p2":
                    vals.append(r["median_pass2_count_ms"])
                else:
                    vals.append((r["median_pass1_l2_ms"] or 0) + (r["median_pass1_merge_ms"] or 0))
            ax.bar([j + (i - (len(order) - 1) / 2) * wbar for j in range(len(tsel))], vals, width=wbar * 0.92,
                   color=col, edgecolor="white", linewidth=1.5, label=mode)
        ax.set_xticks(range(len(tsel)))
        ax.set_xticklabels([f"{t} thread{'s' if t > 1 else ''}" for t in tsel])
        ax.set_ylabel(ylab)
        ax.grid(axis="x", visible=False)
        ax.legend(fontsize=8)
        ax.set_title("Before / after: " + ("Pass 2 counter layout" if exp == "fix_p2" else "Pass 1 pair counting"), fontsize=10, color=INK)
        fig.savefig(os.path.join(d, fname))
        plt.close(fig)
    return summary


# =========================================================================== Part 3
def analyze_part3(d, md):
    rows = [r for r in read_csv(os.path.join(d, "dist_raw.csv")) if int(r["rep"]) >= 1]
    env = json.load(open(os.path.join(d, "environment.json"))) if os.path.exists(os.path.join(d, "environment.json")) else {}
    seq = defaultdict(list)
    for r in rows:
        if r["experiment"] == "baseline":
            seq[r["dataset"]].append(fnum(r["total_ms"]))
    seq_med = {k: med(v) for k, v in seq.items()}

    def summarize(exp):
        g = defaultdict(list)
        for r in rows:
            if r["experiment"] == exp:
                g[(r["dataset"], int(r["nodes"]), r["fault"])].append(r)
        out = []
        for (ds, n, fault), rs in sorted(g.items(), key=lambda kv: (kv[0][1], kv[0][2])):
            m = med([fnum(r["total_ms"]) for r in rs])
            comm = med([(fnum(r["sum_comm_overhead_ms"]) or 0) / max(1, n) + (fnum(r["broadcast_ms"]) or 0) for r in rs])
            coord_serial = med([(fnum(r["chunking_ms"]) or 0) + (fnum(r["union_ms"]) or 0) + (fnum(r["finalize_ms"]) or 0) for r in rs])
            out.append({"experiment": exp, "dataset": ds, "nodes": n, "fault": fault, "reps": len(rs),
                        "threads_per_worker": rs[0]["threads_per_worker"], "total_rows": int(rs[0]["total_rows"]),
                        "median_total_ms": m, "seq_median_ms": seq_med.get(ds),
                        "speedup_vs_seq": (seq_med.get(ds) / m if seq_med.get(ds) else None),
                        "median_pass1_wall_ms": med([fnum(r["pass1_wall_ms"]) for r in rs]),
                        "median_pass2_wall_ms": med([fnum(r["pass2_wall_ms"]) for r in rs]),
                        "median_worker_compute_ms_sum": med([fnum(r["sum_worker_compute_ms"]) for r in rs]),
                        "median_comm_est_ms": comm, "comm_pct": (100 * comm / m if m else None),
                        "median_coord_serial_ms": coord_serial,
                        "median_bytes_total": med([(fnum(r["bytes_to_workers"]) or 0) + (fnum(r["bytes_from_workers"]) or 0) for r in rs]),
                        "median_detection_latency_s": med([fnum(r["detection_latency_s"]) for r in rs]),
                        "failures_detected": sum(int(fnum(r["failures"]) or 0) for r in rs),
                        "all_outputs_match": all(r["output_matches_seq"] == "True" for r in rs)})
        return out

    strong, weak, fault = summarize("strong"), summarize("weak"), summarize("fault")
    one = next((r for r in strong if r["nodes"] == 1), None)
    for r in strong:
        r["speedup_vs_1node"] = one["median_total_ms"] / r["median_total_ms"] if one else None
        r["node_efficiency"] = r["speedup_vs_1node"] / r["nodes"] if one else None
        r["karp_flatt_nodes"] = karp_flatt(r["speedup_vs_1node"], r["nodes"])
        r["part1_pred_speedup_vs_1node"] = PART1["node_speedup_pred"].get(r["nodes"])
    w1 = next((r for r in weak if r["nodes"] == 1), None)
    for r in weak:
        r["scaled_efficiency"] = w1["median_total_ms"] / r["median_total_ms"] if w1 else None
        r["scaled_speedup"] = r["scaled_efficiency"] * r["nodes"] if w1 else None
        r["part1_gustafson_pred"] = PART1["gustafson_node_pred"].get(r["nodes"])
    for r in fault:
        base = next((s for s in strong if s["nodes"] == r["nodes"] and s["dataset"] == r["dataset"]), None)
        r["fault_free_median_ms"] = base["median_total_ms"] if base else None
        r["recovery_overhead_pct"] = (100 * (r["median_total_ms"] / base["median_total_ms"] - 1) if base else None)
    write_csv(os.path.join(d, "dist_summary_strong.csv"), strong)
    write_csv(os.path.join(d, "dist_summary_weak.csv"), weak)
    write_csv(os.path.join(d, "dist_summary_fault.csv"), fault)

    md.append("## Part 3 — distributed results\n")
    md.append(f"Run: {env.get('label', '?')} ({env.get('mode', '?')} mode). {env.get('note', '')}. "
              f"{env.get('reps', '?')} repetitions, median reported; K = {env.get('chunks', '?')} chunks.\n")
    if strong:
        md.append("### Strong scaling\n")
        md.append("| nodes | threads/worker | rows | median ms | speedup vs seq | speedup vs 1 node | Part 1 prediction | node efficiency | Karp-Flatt e | comm est. ms (%) | outputs exact |")
        md.append("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|")
        for r in strong:
            kf = f"{r['karp_flatt_nodes']:.3f}" if r["karp_flatt_nodes"] is not None else "–"
            md.append(f"| {r['nodes']} | {r['threads_per_worker']} | {r['total_rows']:,} | {r['median_total_ms']:.0f} | {r['speedup_vs_seq']:.2f}x | "
                      f"{r['speedup_vs_1node']:.2f}x | {r['part1_pred_speedup_vs_1node']:.2f}x | {r['node_efficiency'] * 100:.1f}% | {kf} | "
                      f"{r['median_comm_est_ms']:.0f} ({r['comm_pct']:.1f}%) | {r['all_outputs_match']} |")
    if weak:
        md.append("\n### Weak scaling\n")
        md.append("| nodes | dataset | rows | median ms | scaled efficiency | scaled speedup | Part 1 Gustafson | outputs exact |")
        md.append("|---:|---|---:|---:|---:|---:|---:|---|")
        for r in weak:
            md.append(f"| {r['nodes']} | {r['dataset']} | {r['total_rows']:,} | {r['median_total_ms']:.0f} | {r['scaled_efficiency'] * 100:.1f}% | "
                      f"{r['scaled_speedup']:.2f}x | {r['part1_gustafson_pred']:.2f}x | {r['all_outputs_match']} |")
    if fault:
        md.append("\n### Fault tolerance (worker stopped mid-run)\n")
        md.append("| fault | nodes | median ms with fault | fault-free median ms | recovery overhead | median detection latency s | failures detected / runs | outputs exact |")
        md.append("|---|---:|---:|---:|---:|---:|---|---|")
        for r in fault:
            lat = f"{r['median_detection_latency_s']:.3f}" if r["median_detection_latency_s"] is not None else "–"
            md.append(f"| {r['fault']} | {r['nodes']} | {r['median_total_ms']:.0f} | {r['fault_free_median_ms']:.0f} | "
                      f"{r['recovery_overhead_pct']:.1f}% | {lat} | {r['failures_detected']}/{r['reps']} | {r['all_outputs_match']} |")
    md.append("")

    plt = setup_mpl()
    if strong:
        fig, ax = plt.subplots(figsize=(6.4, 4.0))
        ns = [r["nodes"] for r in strong]
        ax.plot(ns, ns, color=GRAY, ls=":", lw=1.2, label="ideal")
        ax.plot(ns, [PART1["node_speedup_pred"].get(n) for n in ns], color=GRAY, ls="--", lw=1.2, label="Part 1 prediction")
        ax.plot(ns, [r["speedup_vs_1node"] for r in strong], color=BLUE, lw=2, marker="o", ms=7, markeredgecolor="white",
                markeredgewidth=1.5, label="measured (strong)")
        if weak:
            ax.plot([r["nodes"] for r in weak], [r["scaled_speedup"] for r in weak], color=ORANGE, lw=2, marker="s", ms=7,
                    markeredgecolor="white", markeredgewidth=1.5, label="measured scaled speedup (weak)")
            ax.plot([r["nodes"] for r in weak], [PART1["gustafson_node_pred"].get(r["nodes"]) for r in weak], color=GRAY,
                    ls="-.", lw=1.2, label="Part 1 Gustafson")
        ax.set_xticks(ns)
        ax.set_xlabel("worker nodes")
        ax.set_ylabel("speedup vs 1 node")
        ax.set_title(f"Part 3 scaling — {env.get('label', '')} ({env.get('mode', '')})", fontsize=10, color=INK)
        ax.legend(fontsize=8, loc="upper left")
        fig.savefig(os.path.join(d, "fig_part3_scaling.png"))
        plt.close(fig)

        fig, ax = plt.subplots(figsize=(6.4, 3.8))
        labels = [f"{r['nodes']} node(s)" for r in strong]
        comp = [max(0.0, r["median_total_ms"] - r["median_comm_est_ms"] - r["median_coord_serial_ms"]) for r in strong]
        comm = [r["median_comm_est_ms"] for r in strong]
        ser = [r["median_coord_serial_ms"] for r in strong]
        x = range(len(strong))
        ax.bar(x, comp, color=BLUE, width=0.55, edgecolor="white", linewidth=1.5, label="parallel compute (incl. waiting)")
        ax.bar(x, comm, bottom=comp, color=ORANGE, width=0.55, edgecolor="white", linewidth=1.5, label="communication (est.)")
        ax.bar(x, ser, bottom=[a + b for a, b in zip(comp, comm)], color=YELLOW, width=0.55, edgecolor="white",
               linewidth=1.5, label="coordinator serial (chunking, union, rules, write)")
        ax.set_xticks(list(x))
        ax.set_xticklabels(labels)
        ax.set_ylabel("median wall time (ms)")
        ax.grid(axis="x", visible=False)
        ax.legend(fontsize=8)
        ax.set_title("Computation vs communication (strong scaling)", fontsize=10, color=INK)
        fig.savefig(os.path.join(d, "fig_part3_comm.png"))
        plt.close(fig)
    return strong, weak, fault


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--part2", default=None)
    ap.add_argument("--part3", default=None)
    ap.add_argument("--md", default=None, help="Markdown summary path (default: next to the data)")
    a = ap.parse_args()
    md = ["# MarketScale — measured results (generated by scripts/analyze.py from the raw CSVs)\n"]
    if a.part2:
        analyze_part2(a.part2, md)
    if a.part3:
        analyze_part3(a.part3, md)
    path = a.md or os.path.join(a.part3 or a.part2, "RESULTS.md")
    with open(path, "w") as f:
        f.write("\n".join(md) + "\n")
    print("\n".join(md))
    print("->", path)


if __name__ == "__main__":
    main()
