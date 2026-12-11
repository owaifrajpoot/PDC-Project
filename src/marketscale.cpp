// MarketScale — single-node SON miner (CS-426 Part 2)
//
// One source, two builds:
//   marketscale_seq : g++ -O3 -std=c++17            (sequential baseline; OpenMP pragmas ignored)
//   marketscale_omp : g++ -O3 -std=c++17 -fopenmp   (shared-memory OpenMP version)
//
// Usage:
//   marketscale_{seq,omp} <order_products.csv> <min_support_ratio> <min_confidence>
//        [--partitions P=8] [--threads T] [--schedule static|dynamic|guided] [--chunk C]
//        [--p2mode padded|interleaved|atomic] [--ingest-chunks K] [--out PREFIX]
//
// Prints a JSON record with the stage timings to stdout and writes
// PREFIX_itemsets.csv and PREFIX_rules.csv (same format as the Part 1 prototype).
#include "son_core.hpp"

using namespace ms;

static void usage(const char* a0) {
    std::cerr << "Usage: " << a0
              << " <order_products.csv> <min_support_ratio> <min_confidence> [--partitions P] [--threads T]\n"
                 "       [--schedule static|dynamic|guided] [--chunk C] [--p2mode padded|interleaved|atomic]\n"
                 "       [--ingest-chunks K] [--l2 dense|hash] [--out PREFIX]\n";
}

int main(int argc, char** argv) {
    if (argc < 4) { usage(argv[0]); return 1; }
    const std::string input = argv[1];
    const double s = std::atof(argv[2]);
    const double conf = std::atof(argv[3]);
    int P = 8, threads = 0, ingest_k = 0;
    SchedCfg sched;
    std::string p2 = "padded", out = "marketscale_out";
    for (int i = 4; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) { usage(argv[0]); std::exit(1); }
            return argv[++i];
        };
        if (a == "--partitions") P = std::max(1, std::atoi(next().c_str()));
        else if (a == "--threads") threads = std::atoi(next().c_str());
        else if (a == "--schedule") sched.kind = next();
        else if (a == "--chunk") sched.chunk = std::atoi(next().c_str());
        else if (a == "--p2mode") p2 = next();
        else if (a == "--ingest-chunks") ingest_k = std::atoi(next().c_str());
        else if (a == "--out") out = next();
        else if (a == "--l2") { std::string v = next(); g_force_hash_l2 = (v == "hash"); if (v != "hash" && v != "dense") { usage(argv[0]); return 1; } }
        else { usage(argv[0]); return 1; }
    }
#ifdef _OPENMP
    if (threads > 0) omp_set_num_threads(threads);
    const bool is_omp = true;
#else
    (void)threads;
    const bool is_omp = false;
#endif
    const int T = max_threads();
    try {
        apply_schedule(sched);
        const P2Mode mode = parse_p2mode(p2);
        if (ingest_k <= 0) ingest_k = std::max(1, 4 * T);

        auto t_start = Clock::now();
        // ---------------- Stage 1: ingest (order-aligned pieces, read+parsed in parallel)
        std::vector<uint64_t> bounds = order_aligned_bounds(input, ingest_k);
        std::vector<Baskets> parts(static_cast<size_t>(ingest_k));
#pragma omp parallel for schedule(dynamic, 1)
        for (int k = 0; k < ingest_k; ++k) {
            const uint64_t b = bounds[static_cast<size_t>(k)], e = bounds[static_cast<size_t>(k) + 1];
            if (e <= b) continue;
            std::string buf = read_range(input, b, e);
            parse_buffer(buf.data(), buf.size(), parts[static_cast<size_t>(k)]);
        }
        Baskets B;
        {
            size_t ni = 0, nb = 0;
            for (auto& p : parts) { ni += p.items.size(); nb += p.size(); }
            B.items.reserve(ni); B.off.reserve(nb + 1);
            for (auto& p : parts) { B.append(p); Baskets().items.swap(p.items); }
        }
        const uint64_t N = B.size();
        if (B.order_regressions > 0)
            std::cerr << "warning: order_id decreased " << B.order_regressions
                      << " times; input is not sorted by order_id, so an order may be split (Part 1 assumption A1)\n";
        auto t_ingest = Clock::now();

        // ---------------- Stage 2: SON Pass 1 over P basket partitions (+ union)
        Candidates C;
        Pass1Timing p1t;
        const size_t base = N / static_cast<size_t>(P), rem = N % static_cast<size_t>(P);
        size_t off = 0;
        double union_ms = 0;
        for (int p = 0; p < P; ++p) {
            size_t sz = base + (static_cast<size_t>(p) < rem ? 1 : 0);
            if (sz == 0) continue;
            LocalFrequent lf = mine_local(B, off, off + sz, local_threshold(s, sz), &p1t);
            auto u0 = Clock::now();
            C.add(lf);
            union_ms += ms_between(u0, Clock::now());
            off += sz;
        }
        auto u0 = Clock::now();
        C.finish();
        union_ms += ms_between(u0, Clock::now());
        auto t_pass1 = Clock::now();

        // ---------------- Stage 3: SON Pass 2 exact counting
        std::vector<uint64_t> counts;
        Pass2Timing p2t;
        count_candidates(B, 0, N, C, counts, mode, &p2t);
        auto t_pass2 = Clock::now();

        // ---------------- Stage 4+5: rules + export
        FinalStats fs = finalize_and_write(C, counts, N, s, conf, out);
        auto t_end = Clock::now();

        const double total = ms_between(t_start, t_end);
        std::cout << std::fixed << std::setprecision(4) << "{\n"
                  << "  \"program\": \"" << (is_omp ? "marketscale_omp" : "marketscale_seq") << "\",\n"
                  << "  \"threads\": " << T << ",\n"
                  << "  \"schedule\": \"" << (is_omp ? sched.kind : std::string("none")) << "\",\n"
                  << "  \"chunk\": " << sched.chunk << ",\n"
                  << "  \"p2mode\": \"" << p2 << "\",\n"
                  << "  \"l2\": \"" << (g_force_hash_l2 ? "hash" : "dense") << "\",\n"
                  << "  \"partitions\": " << P << ",\n"
                  << "  \"ingest_chunks\": " << ingest_k << ",\n"
                  << "  \"total_rows\": " << B.rows << ",\n"
                  << "  \"total_baskets\": " << N << ",\n"
                  << "  \"order_id_regressions\": " << B.order_regressions << ",\n"
                  << "  \"min_support_ratio\": " << s << ",\n"
                  << "  \"global_min_support_count\": " << global_threshold(s, N) << ",\n"
                  << "  \"min_confidence\": " << conf << ",\n"
                  << "  \"candidates_k1\": " << C.c1.size() << ",\n"
                  << "  \"candidates_k2\": " << C.c2.size() << ",\n"
                  << "  \"candidates_k3\": " << C.c3.size() << ",\n"
                  << "  \"frequent_k1\": " << fs.f1 << ",\n"
                  << "  \"frequent_k2\": " << fs.f2 << ",\n"
                  << "  \"frequent_k3\": " << fs.f3 << ",\n"
                  << "  \"association_rules\": " << fs.rules << ",\n"
                  << "  \"peak_rss_mb\": " << peak_rss_mb() << ",\n"
                  << "  \"timings_ms\": {\n"
                  << "    \"ingest_ms\": " << ms_between(t_start, t_ingest) << ",\n"
                  << "    \"pass1_l1_ms\": " << p1t.l1 << ",\n"
                  << "    \"pass1_l2_ms\": " << p1t.l2 << ",\n"
                  << "    \"pass1_l3_ms\": " << p1t.l3 << ",\n"
                  << "    \"pass1_merge_ms\": " << p1t.merge << ",\n"
                  << "    \"pass1_union_ms\": " << union_ms << ",\n"
                  << "    \"pass1_total_ms\": " << ms_between(t_ingest, t_pass1) << ",\n"
                  << "    \"pass2_count_ms\": " << p2t.count << ",\n"
                  << "    \"pass2_reduce_ms\": " << p2t.reduce << ",\n"
                  << "    \"pass2_total_ms\": " << ms_between(t_pass1, t_pass2) << ",\n"
                  << "    \"rules_ms\": " << fs.rules_ms << ",\n"
                  << "    \"write_ms\": " << fs.write_ms << ",\n"
                  << "    \"total_ms\": " << total << "\n"
                  << "  }\n"
                  << "}\n";
    } catch (const std::exception& e) {
        std::cerr << "error: " << e.what() << "\n";
        return 2;
    }
    return 0;
}
