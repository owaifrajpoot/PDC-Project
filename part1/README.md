# MarketScale — Scalable and Fault-Tolerant Mining of Frequent Product Combinations from Large-Scale Retail Transactions

**Course:** CS-426 Parallel and Distributed Computing (BSCS-VII)  
**Official Project Title:** Scalable and Fault-Tolerant Data Processing on a Commodity Cluster  
**Selected Domain:** Domain A — Retail / POS Analytics  
**Primary Dataset:** *The Instacart Online Grocery Shopping Dataset 2017* (32,434,489 prior / 33,819,106 combined order-product records; 3,421,083 orders; 49,688 products)  

---

## Group Members & Verified Roll Numbers

| Member Name | Roll Number | Role | Primary Ownership |
|---|---:|---|---|
| **Muhammad Rayyan Javed** | `233532` | Group Leader | SON Architecture, Coordinator Lease Manager, Fault Tolerance, Scaling Models & Report Integration |
| **Owaif Ammir** | `233586` | Member 2 | C++17 Sequential Baseline, OpenMP Parallelization, Profiling & Cluster Scaling Benchmarks |
| **Danish Butt** | `233606` | Member 3 | Dataset Verification, Brute-Force Oracle Tests, Binary TCP Framing & Live Fault-Injection Tests |

---

## Part 1 Deliverables Checklist

| Deliverable | Location |
|---|---|
| **Part 1 Design Report (PDF, 7 pages, Times New Roman 12 pt, A4)** | `CS426_New_Project_Part1_Report.pdf` |
| **Part 1 Design Report (DOCX)** | `CS426_New_Project_Part1_Report.docx` |
| **Fresh Domain Research & Weighted Selection Matrix** | `CS426_New_Project_Research_and_Selection.docx` |
| **Concise Instructor Proposal + 5 Viva Q&A** | `CS426_New_Project_Proposal_For_Instructor.pdf` |
| **Part 1 Design Review Brief** | `CS426_New_Project_Design_Review.pdf` |
| **Sequential C++17 Prototype & Oracle Verification** | `CS426_New_Project_Prototype/` |
| **Dataset Acquisition & Reproducible Generator** | `CS426_New_Project_Dataset_Instructions/` |
| **High-DPI Technical Diagrams (300 DPI)** | `CS426_New_Project_Diagrams/` |
| **Empirical Profiling & Test Evidence (CSV/JSON)** | `CS426_New_Project_Test_Evidence/` |
| **Official Part 1 Submission Archives (Zero Old Files)** | `CS426_New_Project_Part1_Submission.zip` & `CCP_Part1_233532_233586_233606.zip` |
| **Archived Backup of Rejected LogShield Project** | `Rejected_LogShield_Project_Backup.zip` (excluded from new submission ZIP) |

---

## Quick Reproduction Commands

```powershell
# 1. Compile C++17 Sequential Baseline
g++ -O3 -std=c++17 CS426_New_Project_Prototype/marketscale_seq.cpp -o CS426_New_Project_Prototype/marketscale_seq.exe

# 2. Run Ground-Truth Brute-Force Oracle Verification (P = 1, 3, 6, 8)
python CS426_New_Project_Prototype/test_correctness.py CS426_New_Project_Prototype/marketscale_seq.exe CS426_New_Project_Test_Evidence/correctness_report.json

# 3. Generate Reproducible Instacart-Schema Profiling Samples (50k, 100k, 250k orders)
python CS426_New_Project_Dataset_Instructions/generate_sample_dataset.py --output sample_100k_orders.csv --orders 100000 --seed 42

# 4. Run 5-Repetition Profiling & Partition-Invariance Benchmark
python CS426_MarketScale_CCP_Project/07_Profiling_And_Experiments/run_profiling.py CS426_New_Project_Prototype/marketscale_seq.exe CS426_MarketScale_CCP_Project/02_Dataset/samples CS426_New_Project_Test_Evidence
```

---

## Verified Empirical Profiling Highlights (5-Run Medians, `g++ -O3 -std=c++17`)

- **250,000 Orders (2,599,669 rows, 41.74 MB):** Median Total = **1,041.3 ms**
  - Pass 1 Local Mining (Parallelizable): **508.0 ms (48.78%)**
  - Pass 2 Global Verification (Parallelizable): **303.9 ms (29.18%)**
  - Combined Parallelizable Compute: **77.97%**
  - CSV Ingestion & Basket Grouping: **204.3 ms (19.62%)**
  - Serial Union + Rules + Output Write: **10.4 ms (1.00%)**
- **SON Partition Invariance (100k Orders, `P = 1, 4, 8, 12`):** 100% bit-exact match (`itemsets.csv` SHA-256: `5c78b5b51d2d0498`, `rules.csv` SHA-256: `28812bbfc3755b0f`).
