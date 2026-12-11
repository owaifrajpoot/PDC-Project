// MarketScale — Sequential Baseline Prototype (C++17) with Function-Level Profiling,
// Peak RSS, and Process CPU Utilization Instrumentation
// CS-426 Parallel and Distributed Computing (Part 1)
// Algorithm: 2-Pass SON (Savasere-Omiecinski-Navathe) Frequent Itemset Mining
//            (k = 1, 2, 3) + Association Rule Generation on Instacart CSV Schema
//
// Build (Windows/MSYS2): g++ -O3 -std=c++17 marketscale_seq.cpp -lpsapi -o marketscale_seq.exe
// Build (Linux):         g++ -O3 -std=c++17 marketscale_seq.cpp -o marketscale_seq
// Usage: marketscale_seq.exe <order_products.csv> <min_support_ratio> <min_confidence> <num_partitions> [output_prefix]

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#ifdef _WIN32
#define WIN32_LEAN_AND_MEAN
#include <windows.h>
#include <psapi.h>
#else
#include <sys/resource.h>
#endif

struct PairKey {
    int32_t a, b;
    bool operator==(const PairKey& o) const noexcept { return a == o.a && b == o.b; }
    bool operator<(const PairKey& o) const noexcept {
        return (a != o.a) ? (a < o.a) : (b < o.b);
    }
};

struct PairHash {
    size_t operator()(const PairKey& p) const noexcept {
        uint64_t k = (static_cast<uint64_t>(static_cast<uint32_t>(p.a)) << 32) |
                     static_cast<uint32_t>(p.b);
        k ^= k >> 33;
        k *= 0xff51afd7ed558ccdULL;
        k ^= k >> 33;
        k *= 0xc4ceb9fe1a85ec53ULL;
        k ^= k >> 33;
        return static_cast<size_t>(k);
    }
};

struct TripleKey {
    int32_t a, b, c;
    bool operator==(const TripleKey& o) const noexcept {
        return a == o.a && b == o.b && c == o.c;
    }
    bool operator<(const TripleKey& o) const noexcept {
        if (a != o.a) return a < o.a;
        if (b != o.b) return b < o.b;
        return c < o.c;
    }
};

struct TripleHash {
    size_t operator()(const TripleKey& t) const noexcept {
        uint64_t h = static_cast<uint64_t>(static_cast<uint32_t>(t.a)) * 0x9e3779b97f4a7c15ULL;
        h ^= static_cast<uint64_t>(static_cast<uint32_t>(t.b)) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        h ^= static_cast<uint64_t>(static_cast<uint32_t>(t.c)) + 0x9e3779b97f4a7c15ULL + (h << 6) + (h >> 2);
        return static_cast<size_t>(h);
    }
};

struct AssocRule {
    std::vector<int32_t> antecedent;
    int32_t consequent;
    uint64_t support_count;
    double support;
    double confidence;
    double lift;
};

static inline bool parse_two_ints(const char* line, int32_t& out1, int32_t& out2) {
    const char* p = line;
    if (*p < '0' || *p > '9') return false;
    int32_t v1 = 0;
    while (*p >= '0' && *p <= '9') {
        v1 = v1 * 10 + (*p - '0');
        ++p;
    }
    if (*p != ',') return false;
    ++p;
    if (*p < '0' || *p > '9') return false;
    int32_t v2 = 0;
    while (*p >= '0' && *p <= '9') {
        v2 = v2 * 10 + (*p - '0');
        ++p;
    }
    out1 = v1;
    out2 = v2;
    return true;
}

static double get_peak_rss_mb() {
#ifdef _WIN32
    PROCESS_MEMORY_COUNTERS pmc{};
    if (GetProcessMemoryInfo(GetCurrentProcess(), &pmc, sizeof(pmc))) {
        return static_cast<double>(pmc.PeakWorkingSetSize) / (1024.0 * 1024.0);
    }
    return -1.0;
#else
    struct rusage ru{};
    if (getrusage(RUSAGE_SELF, &ru) == 0) {
        return static_cast<double>(ru.ru_maxrss) / 1024.0;
    }
    return -1.0;
#endif
}

static void get_cpu_times_ms(double& user_ms, double& kernel_ms) {
#ifdef _WIN32
    FILETIME ct{}, et{}, kt{}, ut{};
    if (GetProcessTimes(GetCurrentProcess(), &ct, &et, &kt, &ut)) {
        ULARGE_INTEGER k, u;
        k.LowPart = kt.dwLowDateTime; k.HighPart = kt.dwHighDateTime;
        u.LowPart = ut.dwLowDateTime; u.HighPart = ut.dwHighDateTime;
        // FILETIME is in 100-nanosecond intervals -> divide by 10,000 for ms
        kernel_ms = static_cast<double>(k.QuadPart) / 10000.0;
        user_ms = static_cast<double>(u.QuadPart) / 10000.0;
        return;
    }
#endif
    user_ms = -1.0;
    kernel_ms = -1.0;
}

int main(int argc, char* argv[]) {
    if (argc < 5) {
        std::cerr << "Usage: " << argv[0]
                  << " <order_products.csv> <min_support_ratio> <min_confidence> <num_partitions> [output_prefix]\n";
        return 1;
    }

    const std::string input_path = argv[1];
    const double min_sup_ratio = std::atof(argv[2]);
    const double min_conf = std::atof(argv[3]);
    const int num_partitions = std::max(1, std::atoi(argv[4]));
    const std::string out_prefix = (argc >= 6) ? argv[5] : "marketscale_out";

    using Clock = std::chrono::steady_clock;
    auto ms_diff = [](Clock::time_point a, Clock::time_point b) -> double {
        return std::chrono::duration<double, std::milli>(b - a).count();
    };

    double cpu_user_start = 0.0, cpu_kern_start = 0.0;
    get_cpu_times_ms(cpu_user_start, cpu_kern_start);
    auto t_start = Clock::now();

    // =========================================================================
    // STAGE 1: parse_and_group_baskets()
    // =========================================================================
    std::ifstream fin(input_path, std::ios::in | std::ios::binary);
    if (!fin) {
        std::cerr << "Error: Cannot open input file: " << input_path << "\n";
        return 2;
    }

    std::vector<std::vector<int32_t>> baskets;
    baskets.reserve(300000);
    std::string line;
    std::getline(fin, line); // skip CSV header

    int32_t current_order = -1;
    std::vector<int32_t> current_basket;
    current_basket.reserve(32);
    uint64_t total_rows = 0;

    while (std::getline(fin, line)) {
        int32_t oid = 0, pid = 0;
        if (!parse_two_ints(line.c_str(), oid, pid)) continue;
        ++total_rows;
        if (oid != current_order) {
            if (!current_basket.empty()) {
                std::sort(current_basket.begin(), current_basket.end());
                current_basket.erase(
                    std::unique(current_basket.begin(), current_basket.end()),
                    current_basket.end());
                baskets.push_back(std::move(current_basket));
                current_basket.clear();
                current_basket.reserve(32);
            }
            current_order = oid;
        }
        current_basket.push_back(pid);
    }
    if (!current_basket.empty()) {
        std::sort(current_basket.begin(), current_basket.end());
        current_basket.erase(
            std::unique(current_basket.begin(), current_basket.end()),
            current_basket.end());
        baskets.push_back(std::move(current_basket));
    }
    fin.close();

    const uint64_t total_baskets = baskets.size();
    const uint64_t global_min_sup = std::max<uint64_t>(
        1, static_cast<uint64_t>(std::ceil(min_sup_ratio * static_cast<double>(total_baskets))));

    auto t_ingest = Clock::now();

    // =========================================================================
    // STAGE 2: SON Pass 1 — Function-Level Timed Local Mining (L1, L2, L3) + Union
    // =========================================================================
    std::unordered_set<int32_t> cand1_set;
    std::unordered_set<PairKey, PairHash> cand2_set;
    std::unordered_set<TripleKey, TripleHash> cand3_set;

    double fn_l1_ms = 0.0, fn_l2_ms = 0.0, fn_l3_ms = 0.0, fn_union_ms = 0.0;

    const size_t base_chunk = total_baskets / static_cast<size_t>(num_partitions);
    const size_t rem_chunk = total_baskets % static_cast<size_t>(num_partitions);

    size_t offset = 0;
    for (int p = 0; p < num_partitions; ++p) {
        size_t chunk_sz = base_chunk + (static_cast<size_t>(p) < rem_chunk ? 1 : 0);
        if (chunk_sz == 0) continue;

        const uint64_t local_min_sup = std::max<uint64_t>(
            1, static_cast<uint64_t>(std::floor(min_sup_ratio * static_cast<double>(chunk_sz))));

        // mine_local_L1()
        auto t0 = Clock::now();
        std::unordered_map<int32_t, uint64_t> l1_counts;
        l1_counts.reserve(8192);
        for (size_t i = offset; i < offset + chunk_sz; ++i) {
            for (int32_t item : baskets[i]) l1_counts[item]++;
        }
        std::unordered_set<int32_t> local_f1;
        for (const auto& kv : l1_counts) {
            if (kv.second >= local_min_sup) local_f1.insert(kv.first);
        }
        auto t1 = Clock::now();
        fn_l1_ms += ms_diff(t0, t1);

        // mine_local_L2()
        std::unordered_map<PairKey, uint64_t, PairHash> l2_counts;
        l2_counts.reserve(32768);
        std::vector<int32_t> filtered;
        filtered.reserve(64);
        for (size_t i = offset; i < offset + chunk_sz; ++i) {
            filtered.clear();
            for (int32_t item : baskets[i]) {
                if (local_f1.find(item) != local_f1.end()) filtered.push_back(item);
            }
            const size_t m = filtered.size();
            for (size_t a = 0; a < m; ++a) {
                for (size_t b = a + 1; b < m; ++b) {
                    l2_counts[{filtered[a], filtered[b]}]++;
                }
            }
        }
        std::unordered_set<PairKey, PairHash> local_f2;
        for (const auto& kv : l2_counts) {
            if (kv.second >= local_min_sup) local_f2.insert(kv.first);
        }
        auto t2 = Clock::now();
        fn_l2_ms += ms_diff(t1, t2);

        // mine_local_L3()
        std::unordered_map<TripleKey, uint64_t, TripleHash> l3_counts;
        l3_counts.reserve(16384);
        for (size_t i = offset; i < offset + chunk_sz; ++i) {
            filtered.clear();
            for (int32_t item : baskets[i]) {
                if (local_f1.find(item) != local_f1.end()) filtered.push_back(item);
            }
            const size_t m = filtered.size();
            if (m < 3) continue;
            for (size_t a = 0; a < m; ++a) {
                for (size_t b = a + 1; b < m; ++b) {
                    if (local_f2.find({filtered[a], filtered[b]}) == local_f2.end()) continue;
                    for (size_t c = b + 1; c < m; ++c) {
                        if (local_f2.find({filtered[a], filtered[c]}) != local_f2.end() &&
                            local_f2.find({filtered[b], filtered[c]}) != local_f2.end()) {
                            l3_counts[{filtered[a], filtered[b], filtered[c]}]++;
                        }
                    }
                }
            }
        }
        std::vector<TripleKey> local_f3;
        for (const auto& kv : l3_counts) {
            if (kv.second >= local_min_sup) local_f3.push_back(kv.first);
        }
        auto t3 = Clock::now();
        fn_l3_ms += ms_diff(t2, t3);

        // union_candidates()
        for (int32_t x : local_f1) cand1_set.insert(x);
        for (const auto& x : local_f2) cand2_set.insert(x);
        for (const auto& x : local_f3) cand3_set.insert(x);
        auto t4 = Clock::now();
        fn_union_ms += ms_diff(t3, t4);

        offset += chunk_sz;
    }

    auto t_pass1 = Clock::now();

    // =========================================================================
    // STAGE 3: SON Pass 2 — Exact Global Verification (Split C1, C2, C3)
    // =========================================================================
    std::unordered_map<int32_t, uint64_t> global_c1;
    global_c1.reserve(cand1_set.size() * 2 + 1);
    for (int32_t x : cand1_set) global_c1[x] = 0;

    std::unordered_map<PairKey, uint64_t, PairHash> global_c2;
    global_c2.reserve(cand2_set.size() * 2 + 1);
    for (const auto& x : cand2_set) global_c2[x] = 0;

    std::unordered_map<TripleKey, uint64_t, TripleHash> global_c3;
    global_c3.reserve(cand3_set.size() * 2 + 1);
    for (const auto& x : cand3_set) global_c3[x] = 0;

    // verify_global_C1() + prefilter baskets
    auto tv0 = Clock::now();
    std::vector<std::vector<int32_t>> filtered_baskets(total_baskets);
    for (size_t i = 0; i < total_baskets; ++i) {
        auto& fb = filtered_baskets[i];
        for (int32_t item : baskets[i]) {
            auto it = global_c1.find(item);
            if (it != global_c1.end()) {
                it->second++;
                fb.push_back(item);
            }
        }
    }
    auto tv1 = Clock::now();
    double fn_v_c1_ms = ms_diff(tv0, tv1);

    // verify_global_C2()
    for (const auto& fb : filtered_baskets) {
        const size_t m = fb.size();
        for (size_t a = 0; a < m; ++a) {
            for (size_t b = a + 1; b < m; ++b) {
                auto it2 = global_c2.find({fb[a], fb[b]});
                if (it2 != global_c2.end()) it2->second++;
            }
        }
    }
    auto tv2 = Clock::now();
    double fn_v_c2_ms = ms_diff(tv1, tv2);

    // verify_global_C3()
    if (!global_c3.empty()) {
        for (const auto& fb : filtered_baskets) {
            const size_t m = fb.size();
            if (m < 3) continue;
            for (size_t a = 0; a < m; ++a) {
                for (size_t b = a + 1; b < m; ++b) {
                    if (global_c2.find({fb[a], fb[b]}) == global_c2.end()) continue;
                    for (size_t c = b + 1; c < m; ++c) {
                        auto it3 = global_c3.find({fb[a], fb[b], fb[c]});
                        if (it3 != global_c3.end()) it3->second++;
                    }
                }
            }
        }
    }
    auto tv3 = Clock::now();
    double fn_v_c3_ms = ms_diff(tv2, tv3);

    // Filter exact global frequent itemsets
    std::unordered_map<int32_t, uint64_t> freq1;
    for (const auto& kv : global_c1) if (kv.second >= global_min_sup) freq1[kv.first] = kv.second;
    std::unordered_map<PairKey, uint64_t, PairHash> freq2;
    for (const auto& kv : global_c2) if (kv.second >= global_min_sup) freq2[kv.first] = kv.second;
    std::unordered_map<TripleKey, uint64_t, TripleHash> freq3;
    for (const auto& kv : global_c3) if (kv.second >= global_min_sup) freq3[kv.first] = kv.second;

    auto t_pass2 = Clock::now();

    // =========================================================================
    // STAGE 4: generate_and_rank_rules()
    // =========================================================================
    std::vector<AssocRule> rules;
    const double N = static_cast<double>(total_baskets);

    for (const auto& kv : freq2) {
        int32_t a = kv.first.a, b = kv.first.b;
        uint64_t sup_ab = kv.second;
        double sup = static_cast<double>(sup_ab) / N;
        uint64_t sup_a = freq1[a], sup_b = freq1[b];
        if (sup_a > 0 && sup_b > 0) {
            double conf_ab = static_cast<double>(sup_ab) / static_cast<double>(sup_a);
            double lift_ab = conf_ab / (static_cast<double>(sup_b) / N);
            if (conf_ab >= min_conf) rules.push_back({{a}, b, sup_ab, sup, conf_ab, lift_ab});
            double conf_ba = static_cast<double>(sup_ab) / static_cast<double>(sup_b);
            double lift_ba = conf_ba / (static_cast<double>(sup_a) / N);
            if (conf_ba >= min_conf) rules.push_back({{b}, a, sup_ab, sup, conf_ba, lift_ba});
        }
    }

    for (const auto& kv : freq3) {
        int32_t a = kv.first.a, b = kv.first.b, c = kv.first.c;
        uint64_t sup_abc = kv.second;
        double sup = static_cast<double>(sup_abc) / N;
        auto emit_triple_rule = [&](int32_t x, int32_t y, int32_t z) {
            PairKey pk = (x < y) ? PairKey{x, y} : PairKey{y, x};
            auto it_xy = freq2.find(pk);
            auto it_z = freq1.find(z);
            if (it_xy != freq2.end() && it_z != freq1.end() && it_xy->second > 0 && it_z->second > 0) {
                double conf = static_cast<double>(sup_abc) / static_cast<double>(it_xy->second);
                double lift = conf / (static_cast<double>(it_z->second) / N);
                if (conf >= min_conf) rules.push_back({{pk.a, pk.b}, z, sup_abc, sup, conf, lift});
            }
        };
        emit_triple_rule(a, b, c);
        emit_triple_rule(a, c, b);
        emit_triple_rule(b, c, a);
    }

    std::sort(rules.begin(), rules.end(), [](const AssocRule& x, const AssocRule& y) {
        if (std::fabs(x.lift - y.lift) > 1e-12) return x.lift > y.lift;
        if (x.support_count != y.support_count) return x.support_count > y.support_count;
        if (x.antecedent != y.antecedent) return x.antecedent < y.antecedent;
        return x.consequent < y.consequent;
    });

    auto t_rules = Clock::now();

    // =========================================================================
    // STAGE 5: export_csv()
    // =========================================================================
    {
        std::ofstream fout(out_prefix + "_itemsets.csv");
        fout << "k,items,support_count,support_ratio\n";
        std::vector<std::pair<int32_t, uint64_t>> v1(freq1.begin(), freq1.end());
        std::sort(v1.begin(), v1.end());
        for (const auto& kv : v1) {
            fout << "1," << kv.first << "," << kv.second << ","
                 << std::fixed << std::setprecision(6) << (kv.second / N) << "\n";
        }
        std::vector<std::pair<PairKey, uint64_t>> v2(freq2.begin(), freq2.end());
        std::sort(v2.begin(), v2.end(), [](const auto& x, const auto& y) { return x.first < y.first; });
        for (const auto& kv : v2) {
            fout << "2," << kv.first.a << ";" << kv.first.b << "," << kv.second << ","
                 << std::fixed << std::setprecision(6) << (kv.second / N) << "\n";
        }
        std::vector<std::pair<TripleKey, uint64_t>> v3(freq3.begin(), freq3.end());
        std::sort(v3.begin(), v3.end(), [](const auto& x, const auto& y) { return x.first < y.first; });
        for (const auto& kv : v3) {
            fout << "3," << kv.first.a << ";" << kv.first.b << ";" << kv.first.c << "," << kv.second << ","
                 << std::fixed << std::setprecision(6) << (kv.second / N) << "\n";
        }
    }
    {
        std::ofstream fout(out_prefix + "_rules.csv");
        fout << "antecedent,consequent,support_count,support,confidence,lift\n";
        for (const auto& r : rules) {
            for (size_t i = 0; i < r.antecedent.size(); ++i) {
                if (i > 0) fout << ";";
                fout << r.antecedent[i];
            }
            fout << "," << r.consequent << "," << r.support_count << ","
                 << std::fixed << std::setprecision(6) << r.support << ","
                 << r.confidence << "," << r.lift << "\n";
        }
    }

    auto t_end = Clock::now();
    double cpu_user_end = 0.0, cpu_kern_end = 0.0;
    get_cpu_times_ms(cpu_user_end, cpu_kern_end);
    double peak_rss_mb = get_peak_rss_mb();

    double ingest_ms = ms_diff(t_start, t_ingest);
    double pass1_local_ms = fn_l1_ms + fn_l2_ms + fn_l3_ms;
    double pass1_total_ms = ms_diff(t_ingest, t_pass1);
    double pass2_ms = ms_diff(t_pass1, t_pass2);
    double rules_ms = ms_diff(t_pass2, t_rules);
    double write_ms = ms_diff(t_rules, t_end);
    double total_ms = ms_diff(t_start, t_end);

    double cpu_total_ms = (cpu_user_end >= 0.0) ? ((cpu_user_end - cpu_user_start) + (cpu_kern_end - cpu_kern_start)) : -1.0;
    double cpu_util_single_core_pct = (cpu_total_ms >= 0.0 && total_ms > 0.0) ? std::min(100.0, 100.0 * cpu_total_ms / total_ms) : -1.0;

    double parallel_compute_ms = pass1_local_ms + pass2_ms;
    double serial_single_node_ms = ingest_ms + fn_union_ms + rules_ms + write_ms;
    double serial_fraction_single = serial_single_node_ms / total_ms;
    double serial_fraction_dist_io = (fn_union_ms + rules_ms + write_ms) / total_ms;

    std::string json_input_path = input_path;
    std::replace(json_input_path.begin(), json_input_path.end(), '\\', '/');

    std::cout << std::fixed << std::setprecision(4)
              << "{\n"
              << "  \"input_file\": \"" << json_input_path << "\",\n"
              << "  \"total_rows\": " << total_rows << ",\n"
              << "  \"total_baskets\": " << total_baskets << ",\n"
              << "  \"num_partitions\": " << num_partitions << ",\n"
              << "  \"min_support_ratio\": " << min_sup_ratio << ",\n"
              << "  \"global_min_support_count\": " << global_min_sup << ",\n"
              << "  \"min_confidence\": " << min_conf << ",\n"
              << "  \"candidates_k1\": " << cand1_set.size() << ",\n"
              << "  \"candidates_k2\": " << cand2_set.size() << ",\n"
              << "  \"candidates_k3\": " << cand3_set.size() << ",\n"
              << "  \"frequent_k1\": " << freq1.size() << ",\n"
              << "  \"frequent_k2\": " << freq2.size() << ",\n"
              << "  \"frequent_k3\": " << freq3.size() << ",\n"
              << "  \"association_rules\": " << rules.size() << ",\n"
              << "  \"system_metrics\": {\n"
              << "    \"peak_rss_mb\": " << peak_rss_mb << ",\n"
              << "    \"cpu_total_ms\": " << cpu_total_ms << ",\n"
              << "    \"cpu_util_single_core_pct\": " << cpu_util_single_core_pct << "\n"
              << "  },\n"
              << "  \"timings_ms\": {\n"
              << "    \"ingest_ms\": " << ingest_ms << ",\n"
              << "    \"pass1_local_ms\": " << pass1_local_ms << ",\n"
              << "    \"pass1_union_ms\": " << fn_union_ms << ",\n"
              << "    \"pass1_total_ms\": " << pass1_total_ms << ",\n"
              << "    \"pass2_verify_ms\": " << pass2_ms << ",\n"
              << "    \"rules_ms\": " << rules_ms << ",\n"
              << "    \"write_ms\": " << write_ms << ",\n"
              << "    \"total_ms\": " << total_ms << "\n"
              << "  },\n"
              << "  \"function_profile_ms\": {\n"
              << "    \"parse_and_group_baskets\": " << ingest_ms << ",\n"
              << "    \"mine_local_L1\": " << fn_l1_ms << ",\n"
              << "    \"mine_local_L2\": " << fn_l2_ms << ",\n"
              << "    \"mine_local_L3\": " << fn_l3_ms << ",\n"
              << "    \"union_candidates\": " << fn_union_ms << ",\n"
              << "    \"verify_global_C1\": " << fn_v_c1_ms << ",\n"
              << "    \"verify_global_C2\": " << fn_v_c2_ms << ",\n"
              << "    \"verify_global_C3\": " << fn_v_c3_ms << ",\n"
              << "    \"generate_and_rank_rules\": " << rules_ms << ",\n"
              << "    \"export_csv\": " << write_ms << "\n"
              << "  },\n"
              << "  \"profile_fractions\": {\n"
              << "    \"parallel_compute_ms\": " << parallel_compute_ms << ",\n"
              << "    \"parallel_compute_pct\": " << (100.0 * parallel_compute_ms / total_ms) << ",\n"
              << "    \"ingest_pct\": " << (100.0 * ingest_ms / total_ms) << ",\n"
              << "    \"serial_fraction_single_node\": " << serial_fraction_single << ",\n"
              << "    \"serial_fraction_distributed_local_io\": " << serial_fraction_dist_io << "\n"
              << "  }\n"
              << "}\n";

    return 0;
}
