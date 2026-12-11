// MarketScale — shared SON core (CS-426 Parts 2 and 3)
//
// Everything the sequential, OpenMP and distributed programs have in common:
//   * CSV ingestion into a compact CSR basket store (order-aligned, dedup + sort)
//   * order-aligned byte chunking of the input file (Part 1 design, Section 4)
//   * SON Pass 1 kernel: local Apriori k = 1..3 on one partition
//   * SON Pass 2 kernel: exact counting of the global candidate set
//   * finalisation: global filter, association rules, CSV export
//
// The algorithm is the one in the Part 1 prototype (marketscale_seq.cpp), and the
// output files are byte-identical to it. When the file is compiled without
// -fopenmp the OpenMP pragmas are ignored and the code runs on one thread; that
// build is the sequential baseline.
#pragma once

#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <cstdio>
#include <cstdlib>
#include <cstring>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#ifdef _OPENMP
#include <omp.h>
#endif

#ifdef _WIN32
#include <malloc.h>
#else
#include <sys/resource.h>
#endif

namespace ms {

// ---------------------------------------------------------------------------
// Small utilities
// ---------------------------------------------------------------------------
using Clock = std::chrono::steady_clock;
inline double ms_between(Clock::time_point a, Clock::time_point b) {
    return std::chrono::duration<double, std::milli>(b - a).count();
}

inline int max_threads() {
#ifdef _OPENMP
    return omp_get_max_threads();
#else
    return 1;
#endif
}
inline int thread_id() {
#ifdef _OPENMP
    return omp_get_thread_num();
#else
    return 0;
#endif
}

inline double peak_rss_mb() {
#ifdef _WIN32
    return -1.0;  // not collected on Windows builds (no psapi dependency)
#else
    struct rusage ru {};
    if (getrusage(RUSAGE_SELF, &ru) == 0) return static_cast<double>(ru.ru_maxrss) / 1024.0;
    return -1.0;
#endif
}

// 64-byte aligned buffer (used for the padded per-thread counters).
struct AlignedU64 {
    uint64_t* p = nullptr;
    size_t n = 0;
    explicit AlignedU64(size_t count) : n(count) {
        size_t bytes = ((count * sizeof(uint64_t) + 63) / 64) * 64;
        if (bytes == 0) bytes = 64;
#ifdef _WIN32
        p = static_cast<uint64_t*>(_aligned_malloc(bytes, 64));
#else
        p = static_cast<uint64_t*>(std::aligned_alloc(64, bytes));
#endif
        if (!p) throw std::bad_alloc();
        std::memset(p, 0, bytes);
    }
    ~AlignedU64() {
#ifdef _WIN32
        _aligned_free(p);
#else
        std::free(p);
#endif
    }
    AlignedU64(const AlignedU64&) = delete;
    AlignedU64& operator=(const AlignedU64&) = delete;
};

// ---------------------------------------------------------------------------
// Itemset keys (identical hashing to the Part 1 prototype)
// ---------------------------------------------------------------------------
struct PairKey {
    int32_t a, b;
    bool operator==(const PairKey& o) const noexcept { return a == o.a && b == o.b; }
    bool operator<(const PairKey& o) const noexcept { return (a != o.a) ? (a < o.a) : (b < o.b); }
};
struct PairHash {
    size_t operator()(const PairKey& p) const noexcept {
        uint64_t k = (static_cast<uint64_t>(static_cast<uint32_t>(p.a)) << 32) | static_cast<uint32_t>(p.b);
        k ^= k >> 33; k *= 0xff51afd7ed558ccdULL;
        k ^= k >> 33; k *= 0xc4ceb9fe1a85ec53ULL;
        k ^= k >> 33;
        return static_cast<size_t>(k);
    }
};
struct TripleKey {
    int32_t a, b, c;
    bool operator==(const TripleKey& o) const noexcept { return a == o.a && b == o.b && c == o.c; }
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

// ---------------------------------------------------------------------------
// Basket store: CSR layout (one flat item array + offsets). Baskets are sorted
// and deduplicated, so pairs (a<b) and triples (a<b<c) are canonical.
// ---------------------------------------------------------------------------
struct Baskets {
    std::vector<uint64_t> off{0};
    std::vector<int32_t> items;
    uint64_t rows = 0;  // CSV data rows consumed
    uint64_t order_regressions = 0;  // times order_id went down (input not sorted by order_id)
    size_t size() const { return off.size() - 1; }
    const int32_t* begin(size_t i) const { return items.data() + off[i]; }
    size_t len(size_t i) const { return static_cast<size_t>(off[i + 1] - off[i]); }
    void append(const Baskets& o) {
        uint64_t base = items.size();
        items.insert(items.end(), o.items.begin(), o.items.end());
        for (size_t i = 1; i < o.off.size(); ++i) off.push_back(base + o.off[i]);
        rows += o.rows;
        order_regressions += o.order_regressions;
    }
};

// Parses "order_id,product_id,..." lines; header / malformed lines return false.
static inline bool parse_two_ints(const char* p, const char* end, int32_t& o1, int32_t& o2) {
    if (p >= end || *p < '0' || *p > '9') return false;
    int32_t v1 = 0;
    while (p < end && *p >= '0' && *p <= '9') { v1 = v1 * 10 + (*p - '0'); ++p; }
    if (p >= end || *p != ',') return false;
    ++p;
    if (p >= end || *p < '0' || *p > '9') return false;
    int32_t v2 = 0;
    while (p < end && *p >= '0' && *p <= '9') { v2 = v2 * 10 + (*p - '0'); ++p; }
    o1 = v1; o2 = v2;
    return true;
}

// Parse buf[0, len) (must start at a line start and end at an order boundary)
// into baskets. Contiguous rows with the same order_id form one basket.
inline void parse_buffer(const char* buf, size_t len, Baskets& out) {
    const char* p = buf;
    const char* end = buf + len;
    int32_t cur = -1;
    bool open = false;
    uint64_t start = out.items.size();
    auto close_basket = [&]() {
        auto b = out.items.begin() + static_cast<std::ptrdiff_t>(start);
        std::sort(b, out.items.end());
        out.items.erase(std::unique(b, out.items.end()), out.items.end());
        out.off.push_back(out.items.size());
    };
    while (p < end) {
        const char* nl = static_cast<const char*>(std::memchr(p, '\n', static_cast<size_t>(end - p)));
        const char* le = nl ? nl : end;
        int32_t oid, pid;
        if (parse_two_ints(p, le, oid, pid)) {
            ++out.rows;
            if (!open || oid != cur) {
                if (open) { close_basket(); if (oid < cur) ++out.order_regressions; }
                start = out.items.size();
                cur = oid;
                open = true;
            }
            out.items.push_back(pid);
        }
        p = nl ? nl + 1 : end;
    }
    if (open) close_basket();
}

inline uint64_t file_size_of(const std::string& path) {
    std::ifstream f(path, std::ios::binary | std::ios::ate);
    if (!f) throw std::runtime_error("cannot open " + path);
    return static_cast<uint64_t>(f.tellg());
}

inline std::string read_range(const std::string& path, uint64_t begin, uint64_t end) {
    std::ifstream f(path, std::ios::binary);
    if (!f) throw std::runtime_error("cannot open " + path);
    std::string buf(static_cast<size_t>(end - begin), '\0');
    f.seekg(static_cast<std::streamoff>(begin));
    f.read(&buf[0], static_cast<std::streamsize>(buf.size()));
    if (static_cast<uint64_t>(f.gcount()) != end - begin) throw std::runtime_error("short read on " + path);
    return buf;
}

// Order-aligned byte chunking (Part 1, Section 4, step 1): K ranges; boundary i
// starts near i*size/K, moves to the next line start, then past every line of
// that line's order, so no order is ever split between two chunks.
// Returns K+1 monotone offsets, bounds[0] = 0, bounds[K] = size.
inline std::vector<uint64_t> order_aligned_bounds(const std::string& path, int K) {
    const uint64_t size = file_size_of(path);
    std::ifstream f(path, std::ios::binary);
    std::vector<uint64_t> b(static_cast<size_t>(K) + 1, 0);
    b[static_cast<size_t>(K)] = size;
    std::string win;
    for (int i = 1; i < K; ++i) {
        uint64_t pos = size * static_cast<uint64_t>(i) / static_cast<uint64_t>(K);
        uint64_t result = size;
        size_t want = 1 << 16;
        while (true) {
            uint64_t n = std::min<uint64_t>(want, size - pos);
            win.assign(static_cast<size_t>(n), '\0');
            f.clear();
            f.seekg(static_cast<std::streamoff>(pos));
            f.read(&win[0], static_cast<std::streamsize>(n));
            const char* s = win.data();
            const char* e = s + win.size();
            // first line start strictly after pos-1
            const char* p = s;
            if (pos > 0) {
                const char* nl = static_cast<const char*>(std::memchr(p, '\n', static_cast<size_t>(e - p)));
                if (!nl) { if (pos + n >= size) break; want *= 4; continue; }
                p = nl + 1;
            }
            int32_t first = -1;
            bool have_first = false, found = false, need_more = false;
            while (p < e) {
                const char* nl = static_cast<const char*>(std::memchr(p, '\n', static_cast<size_t>(e - p)));
                if (!nl && pos + n < size) { need_more = true; break; }
                const char* le = nl ? nl : e;
                int32_t oid, pid;
                if (parse_two_ints(p, le, oid, pid)) {
                    if (!have_first) { first = oid; have_first = true; }
                    else if (oid != first) { result = pos + static_cast<uint64_t>(p - s); found = true; break; }
                }
                p = nl ? nl + 1 : e;
            }
            if (found || (!need_more && pos + n >= size)) break;
            want *= 4;
        }
        b[static_cast<size_t>(i)] = std::max(result, b[static_cast<size_t>(i) - 1]);
    }
    for (int i = 1; i <= K; ++i) b[static_cast<size_t>(i)] = std::max(b[static_cast<size_t>(i)], b[static_cast<size_t>(i) - 1]);
    return b;
}

// ---------------------------------------------------------------------------
// OpenMP scheduling configuration (schedule(runtime) is used in all hot loops)
// ---------------------------------------------------------------------------
struct SchedCfg {
    std::string kind = "dynamic";
    int chunk = 0;  // 0 = OpenMP default chunk for the kind
};
inline void apply_schedule(const SchedCfg& s) {
#ifdef _OPENMP
    omp_sched_t k = omp_sched_dynamic;
    if (s.kind == "static") k = omp_sched_static;
    else if (s.kind == "guided") k = omp_sched_guided;
    else if (s.kind == "dynamic") k = omp_sched_dynamic;
    else throw std::runtime_error("unknown schedule: " + s.kind);
    omp_set_schedule(k, s.chunk);
#else
    (void)s;
#endif
}

// ---------------------------------------------------------------------------
// SON Pass 1: local Apriori (k = 1, 2, 3) on baskets [lo, hi)
// Each thread counts into its own private table; tables are merged after the
// implicit barrier at the end of each parallel loop (no locks on the hot path).
// ---------------------------------------------------------------------------
struct LocalFrequent {
    std::vector<int32_t> f1;
    std::vector<PairKey> f2;
    std::vector<TripleKey> f3;
};
// Part 2 before/after switch: true = prototype's per-thread pair hash maps for L2
inline bool g_force_hash_l2 = false;

struct Pass1Timing { double l1 = 0, l2 = 0, l3 = 0, merge = 0; };

inline LocalFrequent mine_local(const Baskets& B, size_t lo, size_t hi, uint64_t thr, Pass1Timing* tm = nullptr) {
    LocalFrequent out;
    if (hi <= lo) return out;
    const int T = max_threads();
    const long long L = static_cast<long long>(lo), H = static_cast<long long>(hi);
    auto t0 = Clock::now();

    // ---- L1: dense per-thread counters over product ids
    int32_t max_item = 0;
    for (uint64_t k = B.off[lo]; k < B.off[hi]; ++k) max_item = std::max(max_item, B.items[k]);
    const size_t NI = static_cast<size_t>(max_item) + 1;
    std::vector<std::vector<uint32_t>> c1(static_cast<size_t>(T));
#pragma omp parallel
    {
        auto& mine = c1[static_cast<size_t>(thread_id())];
        mine.assign(NI, 0);
#pragma omp for schedule(runtime)
        for (long long i = L; i < H; ++i) {
            const int32_t* it = B.begin(static_cast<size_t>(i));
            const size_t m = B.len(static_cast<size_t>(i));
            for (size_t j = 0; j < m; ++j) mine[static_cast<size_t>(it[j])]++;
        }
    }
    std::vector<uint8_t> is_f1(NI, 0);
    for (size_t x = 0; x < NI; ++x) {
        uint64_t s = 0;
        for (int t = 0; t < T; ++t) s += c1[static_cast<size_t>(t)][x];
        if (s >= thr && s > 0) { is_f1[x] = 1; out.f1.push_back(static_cast<int32_t>(x)); }
    }
    c1.clear();
    c1.shrink_to_fit();
    auto t1 = Clock::now();

    // ---- L2: per-thread dense upper-triangle counters over the locally frequent
    // items (item -> dense rank). This replaced the prototype's per-thread pair
    // hash maps in Part 2: every thread's hash map ended up holding nearly all
    // distinct pairs, so the maps thrashed the cache and had to be merged
    // serially. Dense arrays are merged with a parallel element-wise sum.
    // Falls back to hash maps if the triangle would be too large.
    const size_t n1 = out.f1.size();
    std::vector<int32_t> rank(NI, -1);
    for (size_t r = 0; r < n1; ++r) rank[static_cast<size_t>(out.f1[r])] = static_cast<int32_t>(r);
    std::unordered_set<PairKey, PairHash> f2set;
    const size_t tri = n1 * (n1 > 0 ? n1 - 1 : 0) / 2;
    auto tri_index = [n1](size_t i, size_t j) { return i * (2 * n1 - i - 1) / 2 + (j - i - 1); };  // i<j
    if (n1 <= 6000 && !g_force_hash_l2) {
        std::vector<std::vector<uint32_t>> d2(static_cast<size_t>(T));
#pragma omp parallel
        {
            auto& mine = d2[static_cast<size_t>(thread_id())];
            mine.assign(tri, 0);
            std::vector<int32_t> f;
            f.reserve(64);
#pragma omp for schedule(runtime)
            for (long long i = L; i < H; ++i) {
                f.clear();
                const int32_t* it = B.begin(static_cast<size_t>(i));
                const size_t m = B.len(static_cast<size_t>(i));
                for (size_t j = 0; j < m; ++j) {
                    int32_t r = rank[static_cast<size_t>(it[j])];
                    if (r >= 0) f.push_back(r);  // ranks are increasing because items are sorted
                }
                const size_t n = f.size();
                for (size_t x = 0; x < n; ++x) {
                    const size_t rowbase = tri_index(static_cast<size_t>(f[x]), static_cast<size_t>(f[x]) + 1);
                    for (size_t y = x + 1; y < n; ++y)
                        mine[rowbase + static_cast<size_t>(f[y] - f[x] - 1)]++;
                }
            }
        }
        auto mg0 = Clock::now();
        const long long TRI = static_cast<long long>(tri);
#pragma omp parallel for schedule(static)
        for (long long k = 0; k < TRI; ++k) {
            uint32_t sum = d2[0][static_cast<size_t>(k)];
            for (int t = 1; t < T; ++t) sum += d2[static_cast<size_t>(t)][static_cast<size_t>(k)];
            d2[0][static_cast<size_t>(k)] = sum;
        }
        if (tm) tm->merge += ms_between(mg0, Clock::now());
        for (size_t i = 0; i < n1; ++i)
            for (size_t j = i + 1; j < n1; ++j)
                if (d2[0][tri_index(i, j)] >= thr) out.f2.push_back({out.f1[i], out.f1[j]});
    } else {
        using PMap = std::unordered_map<PairKey, uint32_t, PairHash>;
        std::vector<PMap> m2(static_cast<size_t>(T));
#pragma omp parallel
        {
            PMap& mine = m2[static_cast<size_t>(thread_id())];
            std::vector<int32_t> f;
#pragma omp for schedule(runtime)
            for (long long i = L; i < H; ++i) {
                f.clear();
                const int32_t* it = B.begin(static_cast<size_t>(i));
                const size_t m = B.len(static_cast<size_t>(i));
                for (size_t j = 0; j < m; ++j) if (is_f1[static_cast<size_t>(it[j])]) f.push_back(it[j]);
                for (size_t a = 0; a < f.size(); ++a)
                    for (size_t b = a + 1; b < f.size(); ++b) mine[{f[a], f[b]}]++;
            }
        }
        auto mg0 = Clock::now();
        for (int t = 1; t < T; ++t)
            for (const auto& kv : m2[static_cast<size_t>(t)]) m2[0][kv.first] += kv.second;
        if (tm) tm->merge += ms_between(mg0, Clock::now());
        for (const auto& kv : m2[0]) if (kv.second >= thr) out.f2.push_back(kv.first);
    }
    std::sort(out.f2.begin(), out.f2.end());
    f2set.reserve(out.f2.size() * 2 + 1);
    for (const auto& pk : out.f2) f2set.insert(pk);
    auto t2 = Clock::now();

    // ---- L3: per-thread hash maps of triples whose three sub-pairs are frequent
    using TMap = std::unordered_map<TripleKey, uint32_t, TripleHash>;
    std::vector<TMap> m3(static_cast<size_t>(T));
#pragma omp parallel
    {
        TMap& mine = m3[static_cast<size_t>(thread_id())];
        mine.reserve(16384);
        std::vector<int32_t> f;
        f.reserve(64);
#pragma omp for schedule(runtime)
        for (long long i = L; i < H; ++i) {
            f.clear();
            const int32_t* it = B.begin(static_cast<size_t>(i));
            const size_t m = B.len(static_cast<size_t>(i));
            for (size_t j = 0; j < m; ++j) if (is_f1[static_cast<size_t>(it[j])]) f.push_back(it[j]);
            const size_t n = f.size();
            if (n < 3) continue;
            for (size_t a = 0; a < n; ++a)
                for (size_t b = a + 1; b < n; ++b) {
                    if (f2set.find({f[a], f[b]}) == f2set.end()) continue;
                    for (size_t c = b + 1; c < n; ++c)
                        if (f2set.find({f[a], f[c]}) != f2set.end() && f2set.find({f[b], f[c]}) != f2set.end())
                            mine[{f[a], f[b], f[c]}]++;
                }
        }
    }
    // Sharded parallel merge: thread t owns the keys whose hash % T == t, so
    // every key is summed by exactly one thread and no locks are needed.
    auto mg1 = Clock::now();
    if (T == 1) {
        for (const auto& kv : m3[0]) if (kv.second >= thr) out.f3.push_back(kv.first);
    } else {
        std::vector<std::vector<TripleKey>> keep(static_cast<size_t>(T));
#pragma omp parallel
        {
            const size_t me = static_cast<size_t>(thread_id());
            const size_t Ts = static_cast<size_t>(T);
            TripleHash h;
            TMap shard;
            for (size_t t = 0; t < Ts; ++t)
                for (const auto& kv : m3[t])
                    if (h(kv.first) % Ts == me) shard[kv.first] += kv.second;
            for (const auto& kv : shard) if (kv.second >= thr) keep[me].push_back(kv.first);
        }
        for (auto& v : keep) out.f3.insert(out.f3.end(), v.begin(), v.end());
    }
    if (tm) tm->merge += ms_between(mg1, Clock::now());
    auto t3 = Clock::now();

    std::sort(out.f3.begin(), out.f3.end());
    if (tm) { tm->l1 += ms_between(t0, t1); tm->l2 += ms_between(t1, t2); tm->l3 += ms_between(t2, t3); }
    return out;
}

inline uint64_t local_threshold(double s, uint64_t n) {
    return std::max<uint64_t>(1, static_cast<uint64_t>(std::floor(s * static_cast<double>(n))));
}
inline uint64_t global_threshold(double s, uint64_t N) {
    return std::max<uint64_t>(1, static_cast<uint64_t>(std::ceil(s * static_cast<double>(N))));
}

// ---------------------------------------------------------------------------
// Global candidate set C_G = union of all local frequent sets (Pass 1 result)
// Candidate ids: [0, n1) items, [n1, n1+n2) pairs, [n1+n2, n) triples.
// ---------------------------------------------------------------------------
struct Candidates {
    std::vector<int32_t> c1;
    std::vector<PairKey> c2;
    std::vector<TripleKey> c3;
    // lookup structures (built by index())
    std::vector<int32_t> item_id;  // product id -> candidate id or -1
    std::unordered_map<PairKey, uint32_t, PairHash> pair_id;
    std::unordered_map<TripleKey, uint32_t, TripleHash> triple_id;

    size_t total() const { return c1.size() + c2.size() + c3.size(); }

    void add(const LocalFrequent& lf) {
        c1.insert(c1.end(), lf.f1.begin(), lf.f1.end());
        c2.insert(c2.end(), lf.f2.begin(), lf.f2.end());
        c3.insert(c3.end(), lf.f3.begin(), lf.f3.end());
    }
    // sort + dedup (set union is idempotent: duplicate chunk results are harmless)
    void finish() {
        std::sort(c1.begin(), c1.end()); c1.erase(std::unique(c1.begin(), c1.end()), c1.end());
        std::sort(c2.begin(), c2.end()); c2.erase(std::unique(c2.begin(), c2.end()), c2.end());
        std::sort(c3.begin(), c3.end()); c3.erase(std::unique(c3.begin(), c3.end()), c3.end());
        index();
    }
    void index() {
        int32_t mx = 0;
        for (int32_t x : c1) mx = std::max(mx, x);
        item_id.assign(static_cast<size_t>(mx) + 1, -1);
        for (size_t i = 0; i < c1.size(); ++i) item_id[static_cast<size_t>(c1[i])] = static_cast<int32_t>(i);
        pair_id.clear(); pair_id.reserve(c2.size() * 2 + 1);
        for (size_t i = 0; i < c2.size(); ++i) pair_id[c2[i]] = static_cast<uint32_t>(c1.size() + i);
        triple_id.clear(); triple_id.reserve(c3.size() * 2 + 1);
        for (size_t i = 0; i < c3.size(); ++i) triple_id[c3[i]] = static_cast<uint32_t>(c1.size() + c2.size() + i);
    }
    // FNV-1a fingerprint, used to make sure every worker counts the same C_G
    uint64_t fingerprint() const {
        uint64_t h = 1469598103934665603ULL;
        auto mix = [&](int32_t v) { for (int k = 0; k < 4; ++k) { h ^= (static_cast<uint32_t>(v) >> (8 * k)) & 0xff; h *= 1099511628211ULL; } };
        mix(static_cast<int32_t>(c1.size())); for (auto x : c1) mix(x);
        mix(static_cast<int32_t>(c2.size())); for (auto& x : c2) { mix(x.a); mix(x.b); }
        mix(static_cast<int32_t>(c3.size())); for (auto& x : c3) { mix(x.a); mix(x.b); mix(x.c); }
        return h;
    }
};

// ---------------------------------------------------------------------------
// SON Pass 2: exact candidate counting on baskets [lo, hi)
//   mode "padded"      : per-thread counter blocks, each 64-byte aligned and
//                        padded to whole cache lines (the fix; default)
//   mode "interleaved" : per-thread counters stored counts[id*T + t], so all
//                        threads' counters for one candidate share a cache
//                        line -> false sharing (the "before" case)
//   mode "atomic"      : one shared counter array updated with omp atomic
//                        (contended shared counters, the naive design)
// ---------------------------------------------------------------------------
enum class P2Mode { Padded, Interleaved, Atomic };
inline P2Mode parse_p2mode(const std::string& s) {
    if (s == "padded") return P2Mode::Padded;
    if (s == "interleaved") return P2Mode::Interleaved;
    if (s == "atomic") return P2Mode::Atomic;
    throw std::runtime_error("unknown --p2mode " + s);
}

struct Pass2Timing { double count = 0, reduce = 0; };

inline void count_candidates(const Baskets& B, size_t lo, size_t hi, const Candidates& C,
                             std::vector<uint64_t>& counts, P2Mode mode = P2Mode::Padded,
                             Pass2Timing* tm = nullptr) {
    const size_t n = C.total();
    counts.assign(n, 0);
    if (hi <= lo || n == 0) return;
    const int T = max_threads();
    const size_t stride = ((n + 7) / 8) * 8;  // whole 64-byte lines per thread
    const size_t NI = C.item_id.size();
    const long long L = static_cast<long long>(lo), H = static_cast<long long>(hi);
    const bool have_c3 = !C.c3.empty();
    auto t0 = Clock::now();

    AlignedU64 buf(mode == P2Mode::Atomic ? n : (mode == P2Mode::Padded ? stride * static_cast<size_t>(T)
                                                                         : n * static_cast<size_t>(T)));
    uint64_t* base = buf.p;

#pragma omp parallel
    {
        const size_t t = static_cast<size_t>(thread_id());
        const size_t Ts = static_cast<size_t>(T);
        std::vector<int32_t> f;
        f.reserve(64);
        auto bump = [&](size_t id) {
            switch (mode) {
                case P2Mode::Padded: base[t * stride + id]++; break;
                case P2Mode::Interleaved: base[id * Ts + t]++; break;
                case P2Mode::Atomic:
#pragma omp atomic
                    base[id]++;
                    break;
            }
        };
#pragma omp for schedule(runtime)
        for (long long i = L; i < H; ++i) {
            f.clear();
            const int32_t* it = B.begin(static_cast<size_t>(i));
            const size_t m = B.len(static_cast<size_t>(i));
            for (size_t j = 0; j < m; ++j) {
                const size_t x = static_cast<size_t>(it[j]);
                if (x < NI && C.item_id[x] >= 0) { bump(static_cast<size_t>(C.item_id[x])); f.push_back(it[j]); }
            }
            const size_t k = f.size();
            for (size_t a = 0; a < k; ++a)
                for (size_t b = a + 1; b < k; ++b) {
                    auto p = C.pair_id.find({f[a], f[b]});
                    if (p == C.pair_id.end()) continue;
                    bump(p->second);
                    if (!have_c3) continue;
                    for (size_t c = b + 1; c < k; ++c) {
                        auto q = C.triple_id.find({f[a], f[b], f[c]});
                        if (q != C.triple_id.end()) bump(q->second);
                    }
                }
        }
    }
    auto t1 = Clock::now();
    // reduction of per-thread counters (done once, by the master thread)
    if (mode == P2Mode::Atomic) {
        for (size_t id = 0; id < n; ++id) counts[id] = base[id];
    } else if (mode == P2Mode::Padded) {
        for (int t = 0; t < T; ++t)
            for (size_t id = 0; id < n; ++id) counts[id] += base[static_cast<size_t>(t) * stride + id];
    } else {
        for (size_t id = 0; id < n; ++id)
            for (int t = 0; t < T; ++t) counts[id] += base[id * static_cast<size_t>(T) + static_cast<size_t>(t)];
    }
    auto t2 = Clock::now();
    if (tm) { tm->count += ms_between(t0, t1); tm->reduce += ms_between(t1, t2); }
}

// ---------------------------------------------------------------------------
// Finalisation: global filter + rules + CSV export (format = Part 1 prototype)
// ---------------------------------------------------------------------------
struct AssocRule {
    std::vector<int32_t> antecedent;
    int32_t consequent;
    uint64_t support_count;
    double support, confidence, lift;
};
struct FinalStats {
    size_t f1 = 0, f2 = 0, f3 = 0, rules = 0;
    double rules_ms = 0, write_ms = 0;
};

inline FinalStats finalize_and_write(const Candidates& C, const std::vector<uint64_t>& counts, uint64_t N,
                                     double s, double min_conf, const std::string& prefix) {
    FinalStats st;
    auto t0 = Clock::now();
    const uint64_t gmin = global_threshold(s, N);
    const double Nd = static_cast<double>(N);
    std::vector<std::pair<int32_t, uint64_t>> v1;
    std::vector<std::pair<PairKey, uint64_t>> v2;
    std::vector<std::pair<TripleKey, uint64_t>> v3;
    std::unordered_map<int32_t, uint64_t> freq1;
    std::unordered_map<PairKey, uint64_t, PairHash> freq2;
    size_t id = 0;
    for (size_t i = 0; i < C.c1.size(); ++i, ++id)
        if (counts[id] >= gmin) { v1.push_back({C.c1[i], counts[id]}); freq1[C.c1[i]] = counts[id]; }
    for (size_t i = 0; i < C.c2.size(); ++i, ++id)
        if (counts[id] >= gmin) { v2.push_back({C.c2[i], counts[id]}); freq2[C.c2[i]] = counts[id]; }
    for (size_t i = 0; i < C.c3.size(); ++i, ++id)
        if (counts[id] >= gmin) v3.push_back({C.c3[i], counts[id]});

    std::vector<AssocRule> rules;
    for (const auto& kv : v2) {
        int32_t a = kv.first.a, b = kv.first.b;
        uint64_t sab = kv.second;
        double sup = static_cast<double>(sab) / Nd;
        uint64_t sa = freq1[a], sb = freq1[b];
        if (sa > 0 && sb > 0) {
            double cab = static_cast<double>(sab) / static_cast<double>(sa);
            double lab = cab / (static_cast<double>(sb) / Nd);
            if (cab >= min_conf) rules.push_back({{a}, b, sab, sup, cab, lab});
            double cba = static_cast<double>(sab) / static_cast<double>(sb);
            double lba = cba / (static_cast<double>(sa) / Nd);
            if (cba >= min_conf) rules.push_back({{b}, a, sab, sup, cba, lba});
        }
    }
    for (const auto& kv : v3) {
        int32_t a = kv.first.a, b = kv.first.b, c = kv.first.c;
        uint64_t sabc = kv.second;
        double sup = static_cast<double>(sabc) / Nd;
        auto emit = [&](int32_t x, int32_t y, int32_t z) {
            PairKey pk = (x < y) ? PairKey{x, y} : PairKey{y, x};
            auto ixy = freq2.find(pk);
            auto iz = freq1.find(z);
            if (ixy != freq2.end() && iz != freq1.end() && ixy->second > 0 && iz->second > 0) {
                double conf = static_cast<double>(sabc) / static_cast<double>(ixy->second);
                double lift = conf / (static_cast<double>(iz->second) / Nd);
                if (conf >= min_conf) rules.push_back({{pk.a, pk.b}, z, sabc, sup, conf, lift});
            }
        };
        emit(a, b, c); emit(a, c, b); emit(b, c, a);
    }
    std::sort(rules.begin(), rules.end(), [](const AssocRule& x, const AssocRule& y) {
        if (std::fabs(x.lift - y.lift) > 1e-12) return x.lift > y.lift;
        if (x.support_count != y.support_count) return x.support_count > y.support_count;
        if (x.antecedent != y.antecedent) return x.antecedent < y.antecedent;
        return x.consequent < y.consequent;
    });
    auto t1 = Clock::now();
    {
        std::ofstream fout(prefix + "_itemsets.csv");
        fout << "k,items,support_count,support_ratio\n";
        for (const auto& kv : v1)
            fout << "1," << kv.first << "," << kv.second << "," << std::fixed << std::setprecision(6) << (kv.second / Nd) << "\n";
        for (const auto& kv : v2)
            fout << "2," << kv.first.a << ";" << kv.first.b << "," << kv.second << "," << std::fixed << std::setprecision(6) << (kv.second / Nd) << "\n";
        for (const auto& kv : v3)
            fout << "3," << kv.first.a << ";" << kv.first.b << ";" << kv.first.c << "," << kv.second << ","
                 << std::fixed << std::setprecision(6) << (kv.second / Nd) << "\n";
    }
    {
        std::ofstream fout(prefix + "_rules.csv");
        fout << "antecedent,consequent,support_count,support,confidence,lift\n";
        for (const auto& r : rules) {
            for (size_t i = 0; i < r.antecedent.size(); ++i) { if (i) fout << ";"; fout << r.antecedent[i]; }
            fout << "," << r.consequent << "," << r.support_count << "," << std::fixed << std::setprecision(6)
                 << r.support << "," << r.confidence << "," << r.lift << "\n";
        }
    }
    auto t2 = Clock::now();
    st.f1 = v1.size(); st.f2 = v2.size(); st.f3 = v3.size(); st.rules = rules.size();
    st.rules_ms = ms_between(t0, t1);
    st.write_ms = ms_between(t1, t2);
    return st;
}

}  // namespace ms
