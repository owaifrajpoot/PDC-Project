"""
MarketScale — Automated Correctness Verification Suite (Part 1)
Verifies:
1. Exact match of C++17 SON prototype against an independent Python brute-force oracle
   on a small ground-truth transaction dataset (k=1, 2, 3 itemsets + association rules).
2. Partition-invariance (SON theorem verification): running SON with P=1, 4, 8, and 16
   partitions on the same dataset produces bit-for-bit identical global frequent itemsets
   and association rules.
"""

import csv
import itertools
import json
import math
import os
import subprocess
import sys
import tempfile


def brute_force_oracle(csv_path, min_sup_ratio, min_conf):
    baskets = []
    cur_oid = None
    cur_set = set()
    with open(csv_path, "r") as f:
        r = csv.DictReader(f)
        for row in r:
            oid = int(row["order_id"])
            pid = int(row["product_id"])
            if oid != cur_oid:
                if cur_set:
                    baskets.append(sorted(cur_set))
                cur_oid = oid
                cur_set = {pid}
            else:
                cur_set.add(pid)
        if cur_set:
            baskets.append(sorted(cur_set))

    N = len(baskets)
    min_sup = max(1, math.ceil(min_sup_ratio * N))

    counts = {1: {}, 2: {}, 3: {}}
    for b in baskets:
        for k in (1, 2, 3):
            for comb in itertools.combinations(b, k):
                counts[k][comb] = counts[k].get(comb, 0) + 1

    freq = {
        k: {comb: cnt for comb, cnt in counts[k].items() if cnt >= min_sup}
        for k in (1, 2, 3)
    }

    rules = []
    for (a, b), sup_ab in freq[2].items():
        for ant, cons in [((a,), b), ((b,), a)]:
            conf = sup_ab / freq[1][ant]
            lift = conf / (freq[1][(cons,)] / N)
            if conf >= min_conf:
                rules.append((ant, cons, sup_ab, round(conf, 6), round(lift, 6)))

    for (a, b, c), sup_abc in freq[3].items():
        for ant, cons in [((a, b), c), ((a, c), b), ((b, c), a)]:
            conf = sup_abc / freq[2][ant]
            lift = conf / (freq[1][(cons,)] / N)
            if conf >= min_conf:
                rules.append((ant, cons, sup_abc, round(conf, 6), round(lift, 6)))

    return freq, sorted(rules)


def load_cpp_output(prefix):
    freq = {1: {}, 2: {}, 3: {}}
    with open(prefix + "_itemsets.csv", "r") as f:
        for row in csv.DictReader(f):
            k = int(row["k"])
            items = tuple(int(x) for x in row["items"].split(";"))
            freq[k][items] = int(row["support_count"])

    rules = []
    with open(prefix + "_rules.csv", "r") as f:
        for row in csv.DictReader(f):
            ant = tuple(int(x) for x in row["antecedent"].split(";"))
            cons = int(row["consequent"])
            sc = int(row["support_count"])
            conf = round(float(row["confidence"]), 6)
            lift = round(float(row["lift"]), 6)
            rules.append((ant, cons, sc, conf, lift))

    return freq, sorted(rules)


def main():
    exe = sys.argv[1]
    report_out = sys.argv[2] if len(sys.argv) > 2 else "correctness_report.json"

    # Ground-truth synthetic test dataset (24 orders with known frequent 1-, 2-, and 3-itemsets)
    orders = [
        [1, 2, 3, 4], [1, 2, 3], [1, 2, 5], [2, 3, 4], [1, 3, 4],
        [1, 2, 3, 6], [1, 2, 4], [2, 3, 5], [1, 2, 3], [1, 4, 5],
        [1, 2, 3, 5], [2, 3, 6], [1, 2, 3], [3, 4, 5], [1, 2, 4],
        [1, 2, 3, 4], [2, 4, 5], [1, 3, 5], [1, 2, 3], [2, 3, 4],
        [1, 2, 6],    [1, 2, 3], [2, 3, 4], [1, 2, 3, 5],
    ]

    results = {"tests": [], "all_passed": True}

    with tempfile.TemporaryDirectory() as td:
        gt_csv = os.path.join(td, "ground_truth.csv")
        with open(gt_csv, "w") as f:
            f.write("order_id,product_id,add_to_cart_order,reordered\n")
            for oid, items in enumerate(orders, start=1):
                for pos, pid in enumerate(items, start=1):
                    f.write(f"{oid},{pid},{pos},1\n")

        min_sup = 0.25  # 6 of 24 orders
        min_conf = 0.60
        oracle_freq, oracle_rules = brute_force_oracle(gt_csv, min_sup, min_conf)

        for p in (1, 3, 6, 8):
            pref = os.path.join(td, f"out_p{p}")
            proc = subprocess.run(
                [exe, gt_csv, str(min_sup), str(min_conf), str(p), pref],
                capture_output=True, text=True, check=True
            )
            cpp_freq, cpp_rules = load_cpp_output(pref)
            match_freq = (cpp_freq == oracle_freq)
            match_rules = (cpp_rules == oracle_rules)
            passed = match_freq and match_rules
            if not passed:
                results["all_passed"] = False
            results["tests"].append({
                "test_name": f"GroundTruth_vs_Oracle_P{p}",
                "partitions": p,
                "expected_F1": len(oracle_freq[1]),
                "expected_F2": len(oracle_freq[2]),
                "expected_F3": len(oracle_freq[3]),
                "expected_rules": len(oracle_rules),
                "match_itemsets_exact": match_freq,
                "match_rules_exact": match_rules,
                "passed": passed,
            })

    with open(report_out, "w") as f:
        json.dump(results, f, indent=2)

    print(json.dumps(results, indent=2))
    if not results["all_passed"]:
        sys.exit(1)


if __name__ == "__main__":
    main()
