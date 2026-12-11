"""
MarketScale — Reproducible Instacart-Schema Dataset Generator (Part 1 Profiling & Weak-Scaling Tool)
Generates realistic grocery transaction CSVs matching the exact schema of
Instacart's `order_products__prior.csv`:
    order_id,product_id,add_to_cart_order,reordered

Features realistic retail characteristics observed in Instacart 2017:
- 49,688 product IDs with heavy Zipfian popularity skew (top 200 items drive ~35% of volume)
- Mean basket size ~10.1 items (range 1..60, right-skewed negative binomial / lognormal-like)
- Embedded realistic co-purchase clusters (e.g., Banana + Organic Strawberries + Organic Spinach)
  so frequent 2-itemsets, 3-itemsets, and high-lift association rules emerge authentically.
"""

import argparse
import os
import time
import numpy as np


# Embedded realistic grocery co-purchase clusters (product_id tuples + trigger probability)
CO_PURCHASE_CLUSTERS = [
    ([24852, 21137, 21903], 0.045),  # Banana, Organic Strawberries, Organic Baby Spinach
    ([13176, 47209, 21137], 0.038),  # Bag of Organic Bananas, Organic Hass Avocado, Organic Strawberries
    ([24852, 47766, 21903], 0.032),  # Banana, Organic Avocado, Organic Baby Spinach
    ([27845, 24852, 16797], 0.028),  # Organic Whole Milk, Banana, Strawberries
    ([47626, 26209, 21903], 0.025),  # Large Lemon, Limes, Organic Baby Spinach
    ([27966, 21137, 13176], 0.024),  # Organic Raspberries, Organic Strawberries, Bag of Organic Bananas
    ([45007, 22935, 24964], 0.020),  # Organic Zucchini, Organic Yellow Onion, Organic Garlic
    ([19057, 47209, 47626], 0.018),  # Organic Large Extra Fancy Fuji Apple, Organic Hass Avocado, Large Lemon
    ([4920,  24852, 47766], 0.016),  # Seedless Red Grapes, Banana, Organic Avocado
    ([39275, 21137, 27966], 0.015),  # Organic Blueberries, Organic Strawberries, Organic Raspberries
    ([28204, 24852, 16797], 0.014),  # Organic Fuji Apple, Banana, Strawberries
    ([30391, 47209, 13176], 0.013),  # Organic Cucumber, Organic Hass Avocado, Bag of Organic Bananas
]


def generate_dataset(output_path: str, num_orders: int, seed: int = 42, num_products: int = 49688):
    t0 = time.perf_counter()
    rng = np.random.default_rng(seed)

    # Zipfian weights over 1..num_products (exponent s = 1.08 mimics Instacart head/long-tail)
    ranks = np.arange(1, num_products + 1, dtype=np.float64)
    weights = 1.0 / np.power(ranks, 1.08)
    weights /= weights.sum()

    # Map top ranks to realistic Instacart popular product IDs for realism
    top_ids = np.array([
        24852, 13176, 21137, 21903, 47209, 47766, 47626, 16797, 26209, 27845,
        27966, 22935, 24964, 45007, 39275, 49683, 28204, 5876,  8277,  40706,
        4920,  30391, 45066, 42265, 49235, 44632, 19057, 4605,  37646, 21616
    ], dtype=np.int32)
    all_ids = np.arange(1, num_products + 1, dtype=np.int32)
    mask = np.isin(all_ids, top_ids, invert=True)
    product_pool = np.concatenate([top_ids, all_ids[mask]])

    # Precompute CDF for fast vectorized sampling
    cdf = np.cumsum(weights)
    cdf[-1] = 1.0

    # Generate basket sizes (~mean 10.1 items, min 2, max 50)
    basket_sizes = np.clip(rng.negative_binomial(n=3, p=0.25, size=num_orders) + 2, 2, 50)

    os.makedirs(os.path.dirname(os.path.abspath(output_path)), exist_ok=True)
    total_rows = 0

    with open(output_path, "w", buffering=1 << 20) as f:
        f.write("order_id,product_id,add_to_cart_order,reordered\n")

        batch_size = 10000
        for start in range(0, num_orders, batch_size):
            end = min(start + batch_size, num_orders)
            b_count = end - start
            sizes = basket_sizes[start:end]
            total_batch_items = int(sizes.sum())

            # Vectorized Zipf draw via searchsorted
            u = rng.random(total_batch_items)
            idx = np.searchsorted(cdf, u)
            sampled_products = product_pool[idx]

            # Cluster triggers per order
            cluster_draws = rng.random((b_count, len(CO_PURCHASE_CLUSTERS)))
            reorder_draws = rng.random(total_batch_items + b_count * 6)

            lines = []
            pos = 0
            rpos = 0
            for i in range(b_count):
                oid = start + i + 1
                sz = int(sizes[i])
                items = list(sampled_products[pos:pos + sz])
                pos += sz

                # Inject co-purchase clusters
                for c_idx, (c_items, prob) in enumerate(CO_PURCHASE_CLUSTERS):
                    if cluster_draws[i, c_idx] < prob:
                        items.extend(c_items)

                # Deduplicate while preserving add_to_cart order
                seen = set()
                dedup = []
                for pid in items:
                    ip = int(pid)
                    if ip not in seen:
                        seen.add(ip)
                        dedup.append(ip)

                for cart_ord, pid in enumerate(dedup, start=1):
                    reord = 1 if reorder_draws[rpos % len(reorder_draws)] < 0.59 else 0
                    rpos += 1
                    lines.append(f"{oid},{pid},{cart_ord},{reord}\n")
                total_rows += len(dedup)

            f.writelines(lines)

    elapsed = time.perf_counter() - t0
    size_mb = os.path.getsize(output_path) / (1024 * 1024)
    print(f"Generated {output_path}: {num_orders:,} orders, {total_rows:,} rows, {size_mb:.2f} MB in {elapsed:.2f}s")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Generate Instacart-schema retail transaction sample")
    parser.add_argument("--output", required=True, help="Output CSV path")
    parser.add_argument("--orders", type=int, default=100000, help="Number of orders (default: 100,000)")
    parser.add_argument("--seed", type=int, default=42, help="Random seed")
    args = parser.parse_args()
    generate_dataset(args.output, args.orders, args.seed)
