# MarketScale — Dataset Acquisition, Verification & Schema Guide

**Project:** MarketScale: Parallel and Fault-Tolerant Mining of Frequent Product Combinations from Large-Scale Retail Transactions  
**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII)  
**Domain:** Domain A — Retail / POS Analytics  
**Primary Dataset:** *The Instacart Online Grocery Shopping Dataset 2017*  

---

## 1. Official Dataset Sources & Verification

| Attribute | Verified Specification |
|---|---|
| **Official Name** | The Instacart Online Grocery Shopping Dataset 2017 |
| **Primary Hosting (Kaggle)** | https://www.kaggle.com/competitions/instacart-market-basket-analysis/data |
| **Public Mirror (Zenodo)** | https://zenodo.org/ (Instacart Market Basket Analysis open mirror) |
| **Primary Transaction File** | `order_products__prior.csv` — **32,434,489** data rows (~577.6 MB uncompressed) |
| **Secondary Transaction File** | `order_products__train.csv` — **1,384,617** data rows (~24.7 MB uncompressed) |
| **Combined Order-Product Records** | **33,819,106** records (3.38x the mandatory 10,000,000-record threshold) |
| **Order Metadata File** | `orders.csv` — **3,421,083** orders (~109 MB uncompressed) |
| **Product Catalog Files** | `products.csv` (**49,688** products), `aisles.csv` (134 aisles), `departments.csv` (21 departments) |
| **Total Uncompressed CSV Footprint** | ~713 MB across all 6 CSV files (33.82M order-product records + 3.42M order records) |
| **License & Terms** | Instacart Non-Commercial / Research Dataset Terms (free for academic and educational use; attribution required; no commercial redistribution) |

### Assignment Constraint Compliance Check
The CS-426 assignment mandates: *"Dataset of at least 1 GB or 10 million records (domain B: at least 10,000 images), public or produced by a generator script that you submit."*
- `order_products__prior.csv` alone contains **32,434,489 records** (3.24x the 10 million record threshold).
- Combined with `order_products__train.csv`, the full transaction corpus contains **33,819,106 records**.
- For weak-scaling experiments on 1, 2, and 3+ nodes in Part 3 (where total data volume scales proportionally with node count up to 1.5–2.0 GB / 60M–90M rows), the submitted generator `generate_sample_dataset.py` produces deterministic Instacart-schema CSV partitions matching the exact Zipfian product distribution and basket-size statistics.

---

## 2. Schema Description

### `order_products__prior.csv` (Primary Input)
| Column | Type | Description |
|---|---|---|
| `order_id` | `int32` | Unique order identifier (contiguous rows per order) |
| `product_id` | `int32` | Foreign key referencing `products.csv` (1..49,688) |
| `add_to_cart_order` | `int16` | Sequence order in which the item was added to the basket |
| `reordered` | `uint8` | `1` if previously ordered by this user, `0` otherwise |

### `products.csv` (Human-Readable Mapping for Output Rules)
| Column | Type | Description |
|---|---|---|
| `product_id` | `int32` | Unique product identifier |
| `product_name` | `string` | Product name (e.g., `Banana`, `Organic Strawberries`) |
| `aisle_id` | `int16` | Foreign key referencing `aisles.csv` |
| `department_id` | `int16` | Foreign key referencing `departments.csv` |

---

## 3. Reproducible Download Instructions (Full 32.43M-Row Dataset)

### Method A: Kaggle CLI (Recommended)
```bash
# 1. Install Kaggle CLI
pip install kaggle

# 2. Place your Kaggle API token at ~/.kaggle/kaggle.json (Windows: %USERPROFILE%\.kaggle\kaggle.json)
#    and accept the dataset rules at:
#    https://www.kaggle.com/competitions/instacart-market-basket-analysis/rules

# 3. Download and extract into data/instacart/
mkdir -p data/instacart
kaggle competitions download -c instacart-market-basket-analysis -p data/instacart
unzip data/instacart/instacart-market-basket-analysis.zip -d data/instacart
unzip data/instacart/order_products__prior.csv.zip -d data/instacart
unzip data/instacart/order_products__train.csv.zip -d data/instacart
unzip data/instacart/orders.csv.zip -d data/instacart
unzip data/instacart/products.csv.zip -d data/instacart
```

### Method B: Verify Downloaded Row Counts
```bash
python -c "
for fn in ['order_products__prior.csv', 'order_products__train.csv', 'orders.csv', 'products.csv']:
    with open('data/instacart/' + fn, 'rb') as f:
        n = sum(1 for _ in f) - 1
    print(f'{fn}: {n:,} data rows')
"
```
Expected output:
- `order_products__prior.csv`: `32,434,489` data rows
- `order_products__train.csv`: `1,384,617` data rows
- `orders.csv`: `3,421,083` data rows
- `products.csv`: `49,688` data rows

---

## 4. Reproducible Sample Generator (Used for Part 1 Prototype Profiling)

For rapid, offline-reproducible Part 1 profiling and correctness testing without requiring Kaggle authentication, run:
```bash
python generate_sample_dataset.py --output sample_50k_orders.csv  --orders 50000  --seed 42
python generate_sample_dataset.py --output sample_100k_orders.csv --orders 100000 --seed 42
python generate_sample_dataset.py --output sample_250k_orders.csv --orders 250000 --seed 42
```

---

## 5. Data Quality & Partitioning Rules

1. **Order-Boundary Integrity (Critical):** All rows sharing the same `order_id` MUST remain in the same partition. Splitting an order across two workers would corrupt co-occurrence pairs and break the SON theorem guarantee.
2. **Deduplication:** Within each order, duplicate `product_id` entries (if any) are deduplicated and sorted in ascending order so canonical pairs `(a, b)` with `a < b` and triples `(a, b, c)` with `a < b < c` are counted exactly once per basket.
3. **Zipfian Skew:** Top grocery items (e.g., *Banana* `24852`, *Bag of Organic Bananas* `13176`, *Organic Strawberries* `21137`) appear in 8%–15% of all baskets, while long-tail items appear in <0.01%. Dynamic scheduling (`schedule(dynamic)`) and chunked lease assignment are specifically designed to mitigate load imbalance caused by dense/large baskets (up to 145 items per order in the full Instacart dataset).
