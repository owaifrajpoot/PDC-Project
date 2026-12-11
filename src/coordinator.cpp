// MarketScale — distributed coordinator (CS-426 Part 3)
//
// Runs on Node 1 next to Worker 1 (Part 1, Option A). It owns the chunk-lease
// table and is its only writer, so lease state needs no distributed lock.
//
//   1. Splits the input into K order-aligned byte chunks (default K = 32).
//   2. Pass 1: leases chunks to idle workers (pull model, dynamic load balance);
//      receives each chunk's local frequent itemsets; candidate union C_G.
//   3. Broadcasts C_G to every worker (synchronisation point between passes).
//   4. Pass 2: leases chunks again (preferring the worker that already holds the
//      chunk in memory); commits partial counts of each chunk exactly once.
//   5. Global filter, association rules, CSV output (identical to sequential).
//
// Fault tolerance (Part 1, Section 5): heartbeats every 1 s; a worker is
// declared dead after --hb-timeout seconds of silence (default 3.0) or at once
// when its TCP connection closes. Its in-progress leases go back to PENDING with
// a new epoch and are re-leased to the survivors. Results with a stale epoch, for
// the wrong pass, or for a chunk that is already committed are discarded, so
// every chunk is counted exactly once. Completed chunk results are written to a
// checkpoint directory; --resume restarts a crashed coordinator from it.
//
// Usage:
//   marketscale_coord --input FILE --support S --conf C [--port 5555] [--chunks 32]
//        [--min-workers 3] [--max-workers 0=unlimited] [--hb-timeout 3.0] [--out PREFIX] [--stats stats.json]
//        [--events events.csv] [--checkpoint DIR] [--resume] [--max-idle-wait 120]
#include <map>
#include <set>
#include <thread>

#include "net.hpp"
#include "son_core.hpp"

using namespace ms;

namespace {

enum ChunkStateKind { PENDING = 0, IN_PROGRESS = 1, DONE = 2 };
struct ChunkState {
    int state = PENDING;
    uint32_t epoch = 0;
    int owner = -1;
    Clock::time_point sent;
};

struct Conn {
    sock_t s = BAD_SOCK;
    FrameBuffer fb;
    int wid = -1;
    std::string name, addr;
    int threads = 0;
    bool alive = true, ready = false;
    Clock::time_point last_seen;
    int busy_chunk = -1, busy_pass = 0;
    uint64_t cands_fp = 0;
    int leases_done[3] = {0, 0, 0};
    double read_ms = 0, compute_ms = 0;
};

struct LeaseLog { int pass, chunk, wid; double rtt_ms, worker_ms, overhead_ms; uint64_t bytes_in; };

double secs_since(Clock::time_point a) { return std::chrono::duration<double>(Clock::now() - a).count(); }

std::string jesc(const std::string& s) {
    std::string o;
    for (char c : s) { if (c == '"' || c == '\\') o += '\\'; o += c; }
    return o;
}

}  // namespace

int main(int argc, char** argv) {
    std::string input, out = "marketscale_dist", stats_path, events_path, ckpt_dir;
    double s = -1, conf = -1, hb_timeout = 3.0, max_idle_wait = 120;
    int port = 5555, K = 32, min_workers = 3, max_workers = 0;
    bool resume = false;
    for (int i = 1; i < argc; ++i) {
        std::string a = argv[i];
        auto next = [&]() -> std::string {
            if (i + 1 >= argc) { std::cerr << "missing value for " << a << "\n"; std::exit(1); }
            return argv[++i];
        };
        if (a == "--input") input = next();
        else if (a == "--support") s = std::atof(next().c_str());
        else if (a == "--conf") conf = std::atof(next().c_str());
        else if (a == "--port") port = std::atoi(next().c_str());
        else if (a == "--chunks") K = std::max(1, std::atoi(next().c_str()));
        else if (a == "--min-workers") min_workers = std::max(1, std::atoi(next().c_str()));
        else if (a == "--max-workers") max_workers = std::max(0, std::atoi(next().c_str()));
        else if (a == "--hb-timeout") hb_timeout = std::atof(next().c_str());
        else if (a == "--out") out = next();
        else if (a == "--stats") stats_path = next();
        else if (a == "--events") events_path = next();
        else if (a == "--checkpoint") ckpt_dir = next();
        else if (a == "--resume") resume = true;
        else if (a == "--max-idle-wait") max_idle_wait = std::atof(next().c_str());
        else { std::cerr << "unknown argument " << a << "\n"; return 1; }
    }
    if (input.empty() || s <= 0 || conf < 0) {
        std::cerr << "Usage: " << argv[0] << " --input FILE --support S --conf C [--port 5555] [--chunks 32] [--min-workers 3] [--max-workers N]\n"
                     "       [--hb-timeout 3.0] [--out PREFIX] [--stats FILE] [--events FILE] [--checkpoint DIR] [--resume]\n";
        return 1;
    }

    try {
        net_init();
        const auto t_launch = Clock::now();
        const uint64_t fsize = file_size_of(input);
        const std::vector<uint64_t> bounds = order_aligned_bounds(input, K);
        const double chunking_ms = ms_between(t_launch, Clock::now());

        std::ofstream ev;
        if (!events_path.empty()) { ev.open(events_path); ev << "t_s,event,worker,pass,chunk,detail\n"; }
        Clock::time_point t_start = Clock::now();  // reset when work starts
        bool started = false;
        auto event = [&](const std::string& what, int wid, int pass, int chunk, const std::string& detail) {
            double t = started ? secs_since(t_start) : 0.0;
            std::cout << "[coord " << std::fixed << std::setprecision(3) << t << "s] " << what << " worker=" << wid
                      << " pass=" << pass << " chunk=" << chunk << " " << detail << std::endl;
            if (ev) ev << std::fixed << std::setprecision(4) << t << "," << what << "," << wid << "," << pass << "," << chunk << ",\"" << detail << "\"\n" << std::flush;
        };

        // ------------------------------------------------------------- state
        std::vector<ChunkState> st1(static_cast<size_t>(K)), st2(static_cast<size_t>(K));
        std::vector<LocalFrequent> p1res(static_cast<size_t>(K));
        std::vector<uint64_t> nb(static_cast<size_t>(K), 0), nrows(static_cast<size_t>(K), 0);
        std::vector<int> p1_owner(static_cast<size_t>(K), -1);
        Candidates C;
        uint64_t cand_fp = 0;
        std::vector<uint64_t> gcounts;
        int pass = 1;
        size_t done1 = 0, done2 = 0;
        uint64_t stale_ignored = 0, dup_ignored = 0, reassigned = 0;
        double union_ms = 0, broadcast_ms = 0, finalize_ms = 0;
        Clock::time_point t_pass1_end, t_pass2_end;
        std::vector<LeaseLog> leases;
        uint64_t bytes_in = 0, bytes_out = 0;
        struct Failure { int wid; std::string name, method; double t_detect_s, silent_s; int pass; std::vector<int> chunks; };
        std::vector<Failure> failures;

        // ------------------------------------------------------- checkpointing
        auto ckpt_file = [&](int p, int c) { return ckpt_dir + "/p" + std::to_string(p) + "_c" + std::to_string(c) + ".bin"; };
        std::string meta;
        {
            std::ostringstream m;
            m << "size=" << fsize << " K=" << K << " s=" << std::setprecision(17) << s << " bounds=";
            uint64_t h = 1469598103934665603ULL;
            for (auto b : bounds) { h ^= b; h *= 1099511628211ULL; }
            m << h;
            meta = m.str();
        }
        std::ofstream ckpt_log;
        auto save_ckpt = [&](int p, int c, uint32_t epoch, int wid, const std::vector<uint8_t>& payload) {
            if (ckpt_dir.empty()) return;
            std::string f = ckpt_file(p, c), tmp = f + ".tmp";
            { std::ofstream o(tmp, std::ios::binary); o.write(reinterpret_cast<const char*>(payload.data()), static_cast<std::streamsize>(payload.size())); }
            std::remove(f.c_str());
            std::rename(tmp.c_str(), f.c_str());
            ckpt_log << p << "," << c << "," << epoch << "," << wid << "\n" << std::flush;
        };

        // ---------------------------------------------- result application
        // Returns "" when accepted, otherwise the reason it was discarded.
        auto apply_p1 = [&](const std::vector<uint8_t>& pl, bool from_ckpt, int wid, double* worker_ms) -> std::string {
            Reader r(pl);
            uint32_t chunk = r.u32(), epoch = r.u32();
            uint64_t n = r.u64(), rows = r.u64();
            double rd = r.f64(), cp = r.f64();
            if (chunk >= static_cast<uint32_t>(K)) return "bad chunk id";
            ChunkState& cs = st1[chunk];
            if (cs.state == DONE) { ++dup_ignored; return "duplicate (chunk already committed)"; }
            if (!from_ckpt && (cs.state != IN_PROGRESS || cs.epoch != epoch || cs.owner != wid)) { ++stale_ignored; return "stale epoch"; }
            LocalFrequent lf;
            uint32_t k = r.u32(); lf.f1.resize(k); for (auto& x : lf.f1) x = r.i32();
            k = r.u32(); lf.f2.resize(k); for (auto& x : lf.f2) { x.a = r.i32(); x.b = r.i32(); }
            k = r.u32(); lf.f3.resize(k); for (auto& x : lf.f3) { x.a = r.i32(); x.b = r.i32(); x.c = r.i32(); }
            p1res[chunk] = std::move(lf);
            nb[chunk] = n; nrows[chunk] = rows;
            cs.state = DONE; ++done1;
            p1_owner[chunk] = from_ckpt ? -1 : wid;
            if (worker_ms) *worker_ms = rd + cp;
            if (!from_ckpt) save_ckpt(1, static_cast<int>(chunk), epoch, wid, pl);
            return "";
        };
        auto apply_p2 = [&](const std::vector<uint8_t>& pl, bool from_ckpt, int wid, double* worker_ms) -> std::string {
            Reader r(pl);
            uint32_t chunk = r.u32(), epoch = r.u32();
            uint64_t n = r.u64();
            double rd = r.f64(), cp = r.f64();
            uint64_t fp = r.u64();
            uint32_t m = r.u32();
            if (chunk >= static_cast<uint32_t>(K)) return "bad chunk id";
            ChunkState& cs = st2[chunk];
            if (fp != cand_fp || m != C.total()) { ++stale_ignored; return "candidate fingerprint mismatch"; }
            if (n != nb[chunk]) return "basket count differs from pass 1";
            if (cs.state == DONE) { ++dup_ignored; return "duplicate (chunk already committed)"; }
            if (!from_ckpt && (cs.state != IN_PROGRESS || cs.epoch != epoch || cs.owner != wid)) { ++stale_ignored; return "stale epoch"; }
            for (uint32_t i = 0; i < m; ++i) gcounts[i] += r.u32();
            cs.state = DONE; ++done2;
            if (worker_ms) *worker_ms = rd + cp;
            if (!from_ckpt) save_ckpt(2, static_cast<int>(chunk), epoch, wid, pl);
            return "";
        };
        auto build_candidates = [&]() {
            auto u0 = Clock::now();
            C = Candidates();
            for (auto& lf : p1res) C.add(lf);
            C.finish();
            cand_fp = C.fingerprint();
            gcounts.assign(C.total(), 0);
            union_ms = ms_between(u0, Clock::now());
        };

        if (!ckpt_dir.empty()) {
            std::string meta_path = ckpt_dir + "/job.meta";
            if (resume) {
                std::ifstream mi(meta_path);
                std::string old((std::istreambuf_iterator<char>(mi)), std::istreambuf_iterator<char>());
                if (old != meta) throw std::runtime_error("checkpoint belongs to a different job (" + old + ")");
                for (int c = 0; c < K; ++c) {
                    std::ifstream f(ckpt_file(1, c), std::ios::binary);
                    if (!f) continue;
                    std::vector<uint8_t> pl((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
                    apply_p1(pl, true, -1, nullptr);
                }
                if (done1 == static_cast<size_t>(K)) {
                    build_candidates();
                    pass = 2;
                    for (int c = 0; c < K; ++c) {
                        std::ifstream f(ckpt_file(2, c), std::ios::binary);
                        if (!f) continue;
                        std::vector<uint8_t> pl((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
                        apply_p2(pl, true, -1, nullptr);
                    }
                }
                std::cout << "[coord] resumed from checkpoint: pass1 " << done1 << "/" << K << ", pass2 " << done2 << "/" << K << std::endl;
            } else {
                std::ofstream mo(meta_path);
                if (!mo) throw std::runtime_error("cannot write checkpoint dir " + ckpt_dir + " (does it exist?)");
                mo << meta;
                for (int p = 1; p <= 2; ++p) for (int c = 0; c < K; ++c) std::remove(ckpt_file(p, c).c_str());
            }
            ckpt_log.open(ckpt_dir + "/checkpoint.log", resume ? std::ios::app : std::ios::trunc);
        }

        // ----------------------------------------------------------- network
        sock_t ls = listen_on(port);
        std::cout << "[coord] listening on port " << port << ", input " << input << " (" << fsize << " bytes, K=" << K
                  << " chunks), waiting for " << min_workers << " worker(s)" << std::endl;
        std::vector<Conn> conns;
        int next_wid = 1;
        Clock::time_point last_progress = Clock::now();

        auto kill_worker = [&](Conn& c, const std::string& method) {
            if (!c.alive) return;
            c.alive = false;
            close_sock(c.s);
            c.s = BAD_SOCK;
            if (c.wid < 0) return;
            Failure f{c.wid, c.name, method, started ? secs_since(t_start) : 0.0, secs_since(c.last_seen), pass, {}};
            for (int p = 1; p <= 2; ++p) {
                auto& tbl = (p == 1) ? st1 : st2;
                for (int ch = 0; ch < K; ++ch) {
                    auto& cs = tbl[static_cast<size_t>(ch)];
                    if (cs.state == IN_PROGRESS && cs.owner == c.wid) {
                        cs.state = PENDING; cs.owner = -1; cs.epoch++;  // revoke lease, new epoch
                        f.chunks.push_back(ch);
                        ++reassigned;
                    }
                }
            }
            std::string chunks;
            for (int ch : f.chunks) chunks += (chunks.empty() ? "" : " ") + std::to_string(ch);
            std::ostringstream d;
            d << "detected by " << method << " after " << std::fixed << std::setprecision(3) << f.silent_s
              << " s of silence; requeued chunks [" << chunks << "]";
            event("WORKER_DEAD", c.wid, pass, -1, d.str());
            failures.push_back(f);
            c.busy_chunk = -1;
        };

        auto send_or_kill = [&](Conn& c, uint8_t type, const std::vector<uint8_t>& p) {
            if (!send_frame(c.s, type, p)) { kill_worker(c, "send failure"); return false; }
            bytes_out += p.size() + 5;
            return true;
        };

        auto assign_work = [&]() {
            if (pass > 2) return;
            auto& tbl = (pass == 1) ? st1 : st2;
            for (auto& c : conns) {
                if (!c.alive || !c.ready || c.busy_chunk >= 0) continue;
                int pick = -1;
                if (pass == 2)  // locality: the chunk this worker already parsed in pass 1
                    for (int ch = 0; ch < K && pick < 0; ++ch)
                        if (tbl[static_cast<size_t>(ch)].state == PENDING && p1_owner[static_cast<size_t>(ch)] == c.wid) pick = ch;
                for (int ch = 0; ch < K && pick < 0; ++ch)
                    if (tbl[static_cast<size_t>(ch)].state == PENDING) pick = ch;
                if (pick < 0) return;
                if (pass == 2 && c.cands_fp != cand_fp) {
                    auto b0 = Clock::now();
                    Writer w;
                    w.u64(cand_fp);
                    w.u32(static_cast<uint32_t>(C.c1.size())); for (auto x : C.c1) w.i32(x);
                    w.u32(static_cast<uint32_t>(C.c2.size())); for (auto& x : C.c2) { w.i32(x.a); w.i32(x.b); }
                    w.u32(static_cast<uint32_t>(C.c3.size())); for (auto& x : C.c3) { w.i32(x.a); w.i32(x.b); w.i32(x.c); }
                    if (!send_or_kill(c, MSG_CANDS, w.b)) continue;
                    c.cands_fp = cand_fp;
                    broadcast_ms += ms_between(b0, Clock::now());
                }
                auto& cs = tbl[static_cast<size_t>(pick)];
                Writer w;
                w.u8(static_cast<uint8_t>(pass)); w.u32(static_cast<uint32_t>(pick)); w.u32(cs.epoch);
                w.u64(bounds[static_cast<size_t>(pick)]); w.u64(bounds[static_cast<size_t>(pick) + 1]);
                cs.state = IN_PROGRESS; cs.owner = c.wid; cs.sent = Clock::now();
                c.busy_chunk = pick; c.busy_pass = pass;
                if (!send_or_kill(c, MSG_LEASE, w.b)) continue;
            }
        };

        auto advance = [&]() {
            if (pass == 1 && done1 == static_cast<size_t>(K)) {
                t_pass1_end = Clock::now();
                build_candidates();
                pass = 2;
                std::ostringstream d;
                d << "C_G = " << C.c1.size() << "+" << C.c2.size() << "+" << C.c3.size() << " candidates, union " << std::fixed
                  << std::setprecision(2) << union_ms << " ms";
                event("PASS1_DONE", -1, 1, -1, d.str());
            }
            if (pass == 2 && done2 == static_cast<size_t>(K)) {
                t_pass2_end = Clock::now();
                pass = 3;
                event("PASS2_DONE", -1, 2, -1, "all chunks committed");
            }
        };
        advance();  // a resumed job may already be finished with pass 1

        std::vector<uint8_t> rbuf(1 << 16);
        while (pass <= 2) {
            // ---- poll
            std::vector<pollfd> pfds;
            pfds.push_back({ls, POLLIN, 0});
            std::vector<size_t> idx;
            for (size_t i = 0; i < conns.size(); ++i)
                if (conns[i].alive) { pfds.push_back({conns[i].s, POLLIN, 0}); idx.push_back(i); }
            int pr = MS_POLL(pfds.data(), static_cast<decltype(pfds.size())>(pfds.size()), 100);
            if (pr > 0) {
                if (pfds[0].revents & POLLIN) {
                    sockaddr_in a{};
                    socklen_t al = sizeof(a);
                    sock_t ns = accept(ls, reinterpret_cast<sockaddr*>(&a), &al);
                    if (ns != BAD_SOCK) {
                        set_common_opts(ns, 2000);
                        Conn c;
                        c.s = ns;
                        char ip[64] = {0};
                        inet_ntop(AF_INET, &a.sin_addr, ip, sizeof(ip));
                        c.addr = ip;
                        c.last_seen = Clock::now();
                        conns.push_back(std::move(c));
                    }
                }
                for (size_t k = 1; k < pfds.size(); ++k) {
                    if (!(pfds[k].revents & (POLLIN | POLLERR | POLLHUP))) continue;
                    Conn& c = conns[idx[k - 1]];
                    int n = static_cast<int>(recv(c.s, reinterpret_cast<char*>(rbuf.data()), static_cast<int>(rbuf.size()), 0));
                    if (n <= 0) { kill_worker(c, "connection closed (TCP EOF/RST)"); continue; }
                    bytes_in += static_cast<uint64_t>(n);
                    c.fb.buf.insert(c.fb.buf.end(), rbuf.begin(), rbuf.begin() + n);
                    c.last_seen = Clock::now();
                    uint8_t type; std::vector<uint8_t> pl; bool bad = false;
                    while (c.alive && c.fb.pop(type, pl, bad)) {
                        if (type == MSG_HELLO) {
                            Reader r(pl);
                            c.name = r.str(); c.threads = static_cast<int>(r.u32());
                            uint64_t wsize = r.u64();
                            int ready_now = 0;
                            for (auto& o : conns) if (o.alive && o.ready) ++ready_now;
                            if (max_workers > 0 && ready_now >= max_workers) {  // job already has enough workers
                                send_frame(c.s, MSG_SHUTDOWN, {1});
                                close_sock(c.s); c.s = BAD_SOCK; c.alive = false;
                                break;
                            }
                            c.wid = next_wid++;
                            Writer w; w.u32(static_cast<uint32_t>(c.wid)); w.f64(s); w.u64(fsize);
                            if (!send_or_kill(c, MSG_CONFIG, w.b)) break;
                            if (wsize != fsize) { kill_worker(c, "dataset size mismatch"); break; }
                            c.ready = true;
                            event("WORKER_JOINED", c.wid, pass, -1, c.name + " @" + c.addr + " threads=" + std::to_string(c.threads));
                        } else if (type == MSG_HEARTBEAT) {
                            // last_seen already refreshed
                        } else if (type == MSG_ERROR) {
                            Reader r(pl);
                            event("WORKER_ERROR", c.wid, pass, -1, r.str());
                            kill_worker(c, "worker reported error");
                        } else if (type == MSG_P1_RESULT || type == MSG_P2_RESULT) {
                            const int rp = (type == MSG_P1_RESULT) ? 1 : 2;
                            Reader peek(pl);
                            int chunk = static_cast<int>(peek.u32());
                            double wms = 0;
                            std::string why;
                            if (rp != pass) { ++stale_ignored; why = "result for a finished pass"; }
                            else why = (rp == 1) ? apply_p1(pl, false, c.wid, &wms) : apply_p2(pl, false, c.wid, &wms);
                            if (c.busy_chunk == chunk && c.busy_pass == rp) c.busy_chunk = -1;
                            if (why.empty()) {
                                auto& cs = (rp == 1) ? st1[static_cast<size_t>(chunk)] : st2[static_cast<size_t>(chunk)];
                                double rtt = ms_between(cs.sent, Clock::now());
                                leases.push_back({rp, chunk, c.wid, rtt, wms, rtt - wms, pl.size() + 5});
                                c.leases_done[rp]++;
                                Reader rr(pl); rr.u32(); rr.u32(); rr.u64(); if (rp == 1) rr.u64();
                                double rd = rr.f64(), cp = rr.f64();
                                c.read_ms += rd; c.compute_ms += cp;
                                size_t d = (rp == 1) ? done1 : done2;
                                std::cout << "PROGRESS pass=" << rp << " done=" << d << "/" << K << " chunk=" << chunk
                                          << " worker=" << c.wid << std::endl;
                                last_progress = Clock::now();
                            } else {
                                event("RESULT_DISCARDED", c.wid, rp, chunk, why);
                            }
                            advance();
                        }
                    }
                    if (bad) kill_worker(c, "protocol error");
                }
            }
            // ---- failure detection: heartbeat timeout
            for (auto& c : conns)
                if (c.alive && c.ready && secs_since(c.last_seen) > hb_timeout) kill_worker(c, "heartbeat timeout");
            // ---- start once enough workers are connected
            if (!started) {
                int ready = 0;
                for (auto& c : conns) if (c.alive && c.ready) ++ready;
                if (ready >= min_workers) {
                    started = true;
                    t_start = Clock::now();
                    last_progress = t_start;
                    event("JOB_START", -1, pass, -1, std::to_string(ready) + " workers");
                }
            }
            if (started) {
                assign_work();
                int alive = 0;
                for (auto& c : conns) if (c.alive && c.ready) ++alive;
                if (alive == 0 && secs_since(last_progress) > max_idle_wait)
                    throw std::runtime_error("no live workers for " + std::to_string(max_idle_wait) + " s; aborting (restart with --resume)");
            }
        }

        // ------------------------------------------------------------ finalise
        uint64_t N = 0, rows = 0;
        for (int c = 0; c < K; ++c) { N += nb[static_cast<size_t>(c)]; rows += nrows[static_cast<size_t>(c)]; }
        auto f0 = Clock::now();
        FinalStats fs = finalize_and_write(C, gcounts, N, s, conf, out);
        finalize_ms = ms_between(f0, Clock::now());
        const auto t_end = Clock::now();
        for (auto& c : conns) if (c.alive) { send_frame(c.s, MSG_SHUTDOWN, {0}); close_sock(c.s); }
        close_sock(ls);

        // ------------------------------------------------------------- report
        double sum_worker = 0, sum_overhead = 0, sum_rtt = 0;
        for (auto& l : leases) { sum_worker += l.worker_ms; sum_overhead += l.overhead_ms; sum_rtt += l.rtt_ms; }
        const double total_ms = ms_between(t_start, t_end);
        std::ostringstream js;
        js << std::fixed << std::setprecision(4) << "{\n"
           << "  \"program\": \"marketscale_coord\",\n"
           << "  \"input\": \"" << jesc(input) << "\",\n"
           << "  \"chunks\": " << K << ",\n"
           << "  \"min_support_ratio\": " << s << ",\n"
           << "  \"min_confidence\": " << conf << ",\n"
           << "  \"total_rows\": " << rows << ",\n"
           << "  \"total_baskets\": " << N << ",\n"
           << "  \"candidates\": " << C.total() << ",\n"
           << "  \"frequent_k1\": " << fs.f1 << ", \"frequent_k2\": " << fs.f2 << ", \"frequent_k3\": " << fs.f3 << ",\n"
           << "  \"association_rules\": " << fs.rules << ",\n"
           << "  \"timings_ms\": {\n"
           << "    \"chunking_ms\": " << chunking_ms << ",\n"
           << "    \"pass1_wall_ms\": " << (done1 && t_pass1_end.time_since_epoch().count() ? ms_between(t_start, t_pass1_end) : 0.0) << ",\n"
           << "    \"union_ms\": " << union_ms << ",\n"
           << "    \"broadcast_ms\": " << broadcast_ms << ",\n"
           << "    \"pass2_wall_ms\": " << (t_pass1_end.time_since_epoch().count() ? ms_between(t_pass1_end, t_pass2_end) : ms_between(t_start, t_pass2_end)) << ",\n"
           << "    \"finalize_ms\": " << finalize_ms << ",\n"
           << "    \"total_ms\": " << total_ms << "\n"
           << "  },\n"
           << "  \"lease_summary\": {\n"
           << "    \"leases_committed\": " << leases.size() << ",\n"
           << "    \"sum_rtt_ms\": " << sum_rtt << ",\n"
           << "    \"sum_worker_compute_ms\": " << sum_worker << ",\n"
           << "    \"sum_comm_overhead_ms\": " << sum_overhead << ",\n"
           << "    \"bytes_from_workers\": " << bytes_in << ",\n"
           << "    \"bytes_to_workers\": " << bytes_out << "\n"
           << "  },\n"
           << "  \"fault_tolerance\": {\n"
           << "    \"failures\": " << failures.size() << ",\n"
           << "    \"leases_reassigned\": " << reassigned << ",\n"
           << "    \"stale_results_ignored\": " << stale_ignored << ",\n"
           << "    \"duplicate_results_ignored\": " << dup_ignored << ",\n"
           << "    \"events\": [";
        for (size_t i = 0; i < failures.size(); ++i) {
            auto& f = failures[i];
            js << (i ? "," : "") << "\n      {\"worker\": " << f.wid << ", \"name\": \"" << jesc(f.name) << "\", \"method\": \"" << f.method
               << "\", \"pass\": " << f.pass << ", \"t_detect_s\": " << f.t_detect_s << ", \"silent_s\": " << f.silent_s
               << ", \"requeued_chunks\": " << f.chunks.size() << "}";
        }
        js << (failures.empty() ? "" : "\n    ") << "]\n  },\n  \"workers\": [";
        bool first = true;
        for (auto& c : conns) {
            if (c.wid < 0) continue;
            js << (first ? "" : ",") << "\n    {\"id\": " << c.wid << ", \"name\": \"" << jesc(c.name) << "\", \"addr\": \"" << c.addr
               << "\", \"threads\": " << c.threads << ", \"alive_at_end\": " << (c.alive ? "true" : "false")
               << ", \"pass1_chunks\": " << c.leases_done[1] << ", \"pass2_chunks\": " << c.leases_done[2]
               << ", \"read_ms\": " << c.read_ms << ", \"compute_ms\": " << c.compute_ms << "}";
            first = false;
        }
        js << "\n  ]\n}\n";
        std::cout << js.str();
        if (!stats_path.empty()) { std::ofstream so(stats_path); so << js.str(); }
        return 0;
    } catch (const std::exception& e) {
        std::cerr << "[coord] error: " << e.what() << "\n";
        return 2;
    }
}
