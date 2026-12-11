// MarketScale — distributed worker (CS-426 Part 3)
//
// One worker runs on every lab PC (Node 1 also runs the coordinator). It pulls
// chunk leases from the coordinator, reads the leased byte range from its own
// local copy of the dataset, and runs the OpenMP SON kernels on it:
//   pass 1: local Apriori (k = 1..3) at the scaled support floor(s * n_chunk)
//   pass 2: exact counts of the broadcast candidate set C_G
// A heartbeat thread sends a heartbeat every second on the same connection.
//
// Usage:
//   marketscale_worker --coord HOST:PORT --input FILE [--threads T] [--name NAME]
//        [--schedule static|dynamic|guided] [--chunk C] [--no-cache]
//        [--persistent]   keep reconnecting and serve job after job (benchmark mode)
//        [--die-in-pass P --die-after-leases N]    fault injection: crash-stop (process kill)
//        [--hang-in-pass P --hang-after-leases N]  fault injection: freeze, heartbeats stop
#include <atomic>
#include <map>
#include <mutex>
#include <thread>

#include "net.hpp"
#include "son_core.hpp"

using namespace ms;

static void hard_kill_self() {
    std::cerr << "[worker] FAULT INJECTION: crash-stop now\n" << std::flush;
#ifdef _WIN32
    TerminateProcess(GetCurrentProcess(), 137);
#else
    raise(SIGKILL);
#endif
    std::_Exit(137);
}

static void write_lists(Writer& w, const std::vector<int32_t>& a, const std::vector<PairKey>& b, const std::vector<TripleKey>& c) {
    w.u32(static_cast<uint32_t>(a.size())); for (auto x : a) w.i32(x);
    w.u32(static_cast<uint32_t>(b.size())); for (auto& x : b) { w.i32(x.a); w.i32(x.b); }
    w.u32(static_cast<uint32_t>(c.size())); for (auto& x : c) { w.i32(x.a); w.i32(x.b); w.i32(x.c); }
}

int main(int argc, char** argv) {
    std::string coord, input, name;
    int threads = 0;
    SchedCfg sched;
    bool cache = true, persistent = false;
    int die_pass = 0, die_after = 0, hang_pass = 0, hang_after = 0;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) { std::cerr << "missing value for " << a << "\n"; std::exit(1); }
            return argv[++i];
        };
        if (a == "--coord") coord = next();
        else if (a == "--input") input = next();
        else if (a == "--threads") threads = std::atoi(next().c_str());
        else if (a == "--name") name = next();
        else if (a == "--schedule") sched.kind = next();
        else if (a == "--chunk") sched.chunk = std::atoi(next().c_str());
        else if (a == "--no-cache") cache = false;
        else if (a == "--persistent") persistent = true;
        else if (a == "--die-in-pass") die_pass = std::atoi(next().c_str());
        else if (a == "--die-after-leases") die_after = std::atoi(next().c_str());
        else if (a == "--hang-in-pass") hang_pass = std::atoi(next().c_str());
        else if (a == "--hang-after-leases") hang_after = std::atoi(next().c_str());
        else { std::cerr << "unknown argument " << a << "\n"; return 1; }
    }
    if (coord.empty() || input.empty() || coord.find(':') == std::string::npos) {
        std::cerr << "Usage: " << argv[0] << " --coord HOST:PORT --input FILE [--threads T] [--name NAME] ...\n";
        return 1;
    }
#ifdef _OPENMP
    if (threads > 0) omp_set_num_threads(threads);
#endif
    if (name.empty()) {
        char hn[256] = {0};
#ifndef _WIN32
        gethostname(hn, sizeof(hn) - 1);
#else
        net_init();
        gethostname(hn, sizeof(hn) - 1);
#endif
        name = std::string(hn) + "-" + std::to_string(
#ifdef _WIN32
            static_cast<long>(GetCurrentProcessId())
#else
            static_cast<long>(getpid())
#endif
        );
    }

    try {
        net_init();
        apply_schedule(sched);
        const uint64_t fsize = file_size_of(input);
        const std::string host = coord.substr(0, coord.rfind(':'));
        const int port = std::atoi(coord.substr(coord.rfind(':') + 1).c_str());

        auto session = [&]() -> int {
            sock_t s = BAD_SOCK;
            for (int attempt = 0; (persistent || attempt < 120) && s == BAD_SOCK; ++attempt) {
                try { s = connect_to(host, port); }
                catch (const std::exception&) { std::this_thread::sleep_for(std::chrono::milliseconds(500)); }
            }
            if (s == BAD_SOCK) throw std::runtime_error("could not reach coordinator at " + coord);
            set_common_opts(s, 10000);

            std::mutex send_mu;
            std::atomic<bool> running{true}, hung{false};
            auto send_locked = [&](uint8_t t, const std::vector<uint8_t>& p) {
                std::lock_guard<std::mutex> g(send_mu);
                return send_frame(s, t, p);
            };

            { Writer w; w.str(name); w.u32(static_cast<uint32_t>(max_threads())); w.u64(fsize); send_locked(MSG_HELLO, w.b); }
            uint8_t type; std::vector<uint8_t> pl;
            if (!recv_frame(s, type, pl)) { close_sock(s); return 3; }
            if (type == MSG_SHUTDOWN) { close_sock(s); return 1; }  // standby: too many workers for this job
            if (type != MSG_CONFIG) throw std::runtime_error("no CONFIG from coordinator");
            Reader cr(pl);
            const uint32_t wid = cr.u32();
            const double support = cr.f64();
            const uint64_t expect_size = cr.u64();
            if (expect_size != fsize) {
                Writer w; w.str("dataset size mismatch: coordinator " + std::to_string(expect_size) + " bytes, worker " + std::to_string(fsize));
                send_locked(MSG_ERROR, w.b);
                throw std::runtime_error("local dataset copy differs from the coordinator's (size mismatch)");
            }
            std::cerr << "[worker " << wid << " " << name << "] connected, threads=" << max_threads() << " s=" << support << "\n";

            std::thread hb([&]() {
                while (running.load()) {
                    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
                    if (!running.load()) break;
                    if (hung.load()) continue;
                    if (!send_locked(MSG_HEARTBEAT, {})) break;
                }
            });

            std::map<uint32_t, Baskets> cached;
            Candidates C;
            uint64_t cand_fp = 0;
            int leases_seen[3] = {0, 0, 0};
            int exit_code = 0;
            bool standby = false;

            while (true) {
                if (!recv_frame(s, type, pl)) { std::cerr << "[worker] coordinator connection closed\n"; exit_code = 3; break; }
                if (type == MSG_SHUTDOWN) {
                    standby = (!pl.empty() && pl[0] == 1);
                    std::cerr << "[worker " << wid << "] " << (standby ? "standby (coordinator has enough workers)" : "job finished") << "\n";
                    break;
                }
                if (type == MSG_CANDS) {
                    Reader r(pl);
                    cand_fp = r.u64();
                    C = Candidates();
                    uint32_t n = r.u32(); C.c1.resize(n); for (auto& x : C.c1) x = r.i32();
                    n = r.u32(); C.c2.resize(n); for (auto& x : C.c2) { x.a = r.i32(); x.b = r.i32(); }
                    n = r.u32(); C.c3.resize(n); for (auto& x : C.c3) { x.a = r.i32(); x.b = r.i32(); x.c = r.i32(); }
                    C.index();
                    if (C.fingerprint() != cand_fp) throw std::runtime_error("candidate broadcast corrupted (fingerprint mismatch)");
                    continue;
                }
                if (type != MSG_LEASE) continue;
                Reader r(pl);
                const uint8_t pass = r.u8();
                const uint32_t chunk = r.u32(), epoch = r.u32();
                const uint64_t b = r.u64(), e = r.u64();
                const int nth = ++leases_seen[pass == 2 ? 2 : 1];

                // Fault injection: freeze (no heartbeats, no reply) -> detected by heartbeat timeout
                if (hang_pass == pass && nth == hang_after) {
                    std::cerr << "[worker " << wid << "] FAULT INJECTION: freezing (heartbeats stop)\n";
                    hung = true;
                    while (true) std::this_thread::sleep_for(std::chrono::seconds(60));
                }

                auto t0 = Clock::now();
                Baskets local;
                Baskets* B = &local;
                auto it = cached.find(chunk);
                if (it != cached.end()) B = &it->second;
                else {
                    if (e > b) {
                        std::string buf = read_range(input, b, e);
                        parse_buffer(buf.data(), buf.size(), local);
                    }
                    if (cache) { B = &(cached[chunk] = std::move(local)); }
                }
                auto t1 = Clock::now();
                const uint64_t n = B->size();

                if (die_pass == pass && nth == die_after) hard_kill_self();  // dies mid-lease, result never sent

                Writer w;
                if (pass == 1) {
                    LocalFrequent lf = mine_local(*B, 0, n, local_threshold(support, n));
                    auto t2 = Clock::now();
                    w.u32(chunk); w.u32(epoch); w.u64(n); w.u64(B->rows);
                    w.f64(ms_between(t0, t1)); w.f64(ms_between(t1, t2));
                    write_lists(w, lf.f1, lf.f2, lf.f3);
                    if (!send_locked(MSG_P1_RESULT, w.b)) { exit_code = 3; break; }
                } else {
                    std::vector<uint64_t> counts;
                    count_candidates(*B, 0, n, C, counts);
                    auto t2 = Clock::now();
                    w.u32(chunk); w.u32(epoch); w.u64(n);
                    w.f64(ms_between(t0, t1)); w.f64(ms_between(t1, t2));
                    w.u64(cand_fp);
                    w.u32(static_cast<uint32_t>(counts.size()));
                    for (auto c : counts) w.u32(static_cast<uint32_t>(c));
                    if (!send_locked(MSG_P2_RESULT, w.b)) { exit_code = 3; break; }
                }
            }
            running = false;
            {
                std::lock_guard<std::mutex> g(send_mu);
    #ifdef _WIN32
                shutdown(s, SD_BOTH);
    #else
                shutdown(s, SHUT_RDWR);
    #endif
            }
            hb.join();
            close_sock(s);
            return standby ? 1 : exit_code;
        };
        while (true) {
            int rc = session();
            if (!persistent) return rc == 1 ? 0 : rc;
            // persistent mode: wait for the next job (used by the lab benchmark driver)
            std::this_thread::sleep_for(std::chrono::milliseconds(rc == 0 ? 500 : 2000));
        }
    } catch (const std::exception& ex) {
        std::cerr << "[worker] error: " << ex.what() << "\n";
        return 2;
    }
}
