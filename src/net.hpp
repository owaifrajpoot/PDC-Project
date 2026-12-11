// MarketScale — portable TCP helpers and the binary wire protocol (CS-426 Part 3)
// Works with POSIX sockets (Linux/macOS) and Winsock2 (Windows, MSYS2/MinGW: link -lws2_32).
//
// Frame layout (all integers little-endian):
//   u32 length (bytes that follow) | u8 type | payload[length-1]
#pragma once

#include <cstdint>
#include <cstring>
#include <stdexcept>
#include <string>
#include <vector>

#ifdef _WIN32
#ifndef _WIN32_WINNT
#define _WIN32_WINNT 0x0600  // WSAPoll / pollfd
#endif
#ifndef WIN32_LEAN_AND_MEAN
#define WIN32_LEAN_AND_MEAN
#endif
#include <winsock2.h>
#include <ws2tcpip.h>
#include <windows.h>
using sock_t = SOCKET;
static const sock_t BAD_SOCK = INVALID_SOCKET;
#define MS_POLL WSAPoll
#define MS_NOSIGNAL 0
#else
#include <arpa/inet.h>
#include <netdb.h>
#include <netinet/in.h>
#include <netinet/tcp.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <unistd.h>
using sock_t = int;
static const sock_t BAD_SOCK = -1;
#define MS_POLL poll
#define MS_NOSIGNAL MSG_NOSIGNAL
#endif

namespace ms {

// ---------------------------------------------------------------------------
// Message types
// ---------------------------------------------------------------------------
enum MsgType : uint8_t {
    MSG_HELLO = 1,      // W->C  name, threads, file_size
    MSG_CONFIG = 2,     // C->W  worker_id, support, file_size
    MSG_LEASE = 3,      // C->W  pass, chunk, epoch, begin, end
    MSG_P1_RESULT = 4,  // W->C  pass-1 local frequent itemsets of one chunk
    MSG_CANDS = 5,      // C->W  global candidate set C_G (broadcast once per worker)
    MSG_P2_RESULT = 6,  // W->C  pass-2 exact counts of C_G on one chunk
    MSG_HEARTBEAT = 7,  // W->C  every 1 s
    MSG_SHUTDOWN = 8,   // C->W  job finished
    MSG_ERROR = 9       // W->C  fatal error text
};

// ---------------------------------------------------------------------------
// Serialisation helpers
// ---------------------------------------------------------------------------
struct Writer {
    std::vector<uint8_t> b;
    void u8(uint8_t v) { b.push_back(v); }
    void u32(uint32_t v) { for (int i = 0; i < 4; ++i) b.push_back(static_cast<uint8_t>(v >> (8 * i))); }
    void u64(uint64_t v) { for (int i = 0; i < 8; ++i) b.push_back(static_cast<uint8_t>(v >> (8 * i))); }
    void i32(int32_t v) { u32(static_cast<uint32_t>(v)); }
    void f64(double v) { uint64_t x; std::memcpy(&x, &v, 8); u64(x); }
    void str(const std::string& s) { u32(static_cast<uint32_t>(s.size())); b.insert(b.end(), s.begin(), s.end()); }
};
struct Reader {
    const uint8_t* p;
    const uint8_t* e;
    Reader(const uint8_t* d, size_t n) : p(d), e(d + n) {}
    explicit Reader(const std::vector<uint8_t>& v) : p(v.data()), e(v.data() + v.size()) {}
    void need(size_t n) { if (static_cast<size_t>(e - p) < n) throw std::runtime_error("truncated message"); }
    uint8_t u8() { need(1); return *p++; }
    uint32_t u32() { need(4); uint32_t v = 0; for (int i = 0; i < 4; ++i) v |= static_cast<uint32_t>(p[i]) << (8 * i); p += 4; return v; }
    uint64_t u64() { need(8); uint64_t v = 0; for (int i = 0; i < 8; ++i) v |= static_cast<uint64_t>(p[i]) << (8 * i); p += 8; return v; }
    int32_t i32() { return static_cast<int32_t>(u32()); }
    double f64() { uint64_t x = u64(); double v; std::memcpy(&v, &x, 8); return v; }
    std::string str() { uint32_t n = u32(); need(n); std::string s(reinterpret_cast<const char*>(p), n); p += n; return s; }
};

// ---------------------------------------------------------------------------
// Socket helpers
// ---------------------------------------------------------------------------
inline void net_init() {
#ifdef _WIN32
    static bool done = false;
    if (!done) { WSADATA w; if (WSAStartup(MAKEWORD(2, 2), &w) != 0) throw std::runtime_error("WSAStartup failed"); done = true; }
#else
    signal(SIGPIPE, SIG_IGN);
#endif
}
inline void close_sock(sock_t s) {
    if (s == BAD_SOCK) return;
#ifdef _WIN32
    closesocket(s);
#else
    ::close(s);
#endif
}
inline void set_common_opts(sock_t s, int send_timeout_ms) {
    int one = 1;
    setsockopt(s, IPPROTO_TCP, TCP_NODELAY, reinterpret_cast<const char*>(&one), sizeof(one));
#ifdef _WIN32
    DWORD tv = static_cast<DWORD>(send_timeout_ms);
    setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, reinterpret_cast<const char*>(&tv), sizeof(tv));
#else
    timeval tv{send_timeout_ms / 1000, (send_timeout_ms % 1000) * 1000};
    setsockopt(s, SOL_SOCKET, SO_SNDTIMEO, &tv, sizeof(tv));
#endif
}

inline sock_t listen_on(int port) {
    sock_t s = socket(AF_INET, SOCK_STREAM, 0);
    if (s == BAD_SOCK) throw std::runtime_error("socket() failed");
    int one = 1;
    setsockopt(s, SOL_SOCKET, SO_REUSEADDR, reinterpret_cast<const char*>(&one), sizeof(one));
    sockaddr_in a{};
    a.sin_family = AF_INET;
    a.sin_addr.s_addr = htonl(INADDR_ANY);
    a.sin_port = htons(static_cast<uint16_t>(port));
    if (bind(s, reinterpret_cast<sockaddr*>(&a), sizeof(a)) != 0) throw std::runtime_error("bind() failed on port " + std::to_string(port));
    if (listen(s, 64) != 0) throw std::runtime_error("listen() failed");
    return s;
}

inline sock_t connect_to(const std::string& host, int port) {
    addrinfo hints{}, *res = nullptr;
    hints.ai_family = AF_INET;
    hints.ai_socktype = SOCK_STREAM;
    if (getaddrinfo(host.c_str(), std::to_string(port).c_str(), &hints, &res) != 0 || !res)
        throw std::runtime_error("cannot resolve " + host);
    sock_t s = socket(res->ai_family, res->ai_socktype, res->ai_protocol);
    if (s == BAD_SOCK) { freeaddrinfo(res); throw std::runtime_error("socket() failed"); }
    if (connect(s, res->ai_addr, static_cast<int>(res->ai_addrlen)) != 0) {
        freeaddrinfo(res); close_sock(s);
        throw std::runtime_error("cannot connect to " + host + ":" + std::to_string(port));
    }
    freeaddrinfo(res);
    return s;
}

// Blocking send of a whole frame. Returns false on error/timeout (peer considered dead).
inline bool send_frame(sock_t s, uint8_t type, const std::vector<uint8_t>& payload) {
    std::vector<uint8_t> f;
    f.reserve(payload.size() + 5);
    uint32_t len = static_cast<uint32_t>(payload.size() + 1);
    for (int i = 0; i < 4; ++i) f.push_back(static_cast<uint8_t>(len >> (8 * i)));
    f.push_back(type);
    f.insert(f.end(), payload.begin(), payload.end());
    size_t off = 0;
    while (off < f.size()) {
        int n = static_cast<int>(send(s, reinterpret_cast<const char*>(f.data() + off), static_cast<int>(f.size() - off), MS_NOSIGNAL));
        if (n <= 0) return false;
        off += static_cast<size_t>(n);
    }
    return true;
}

// Blocking receive of exactly n bytes. Returns false on EOF/error.
inline bool recv_all(sock_t s, uint8_t* dst, size_t n) {
    size_t off = 0;
    while (off < n) {
        int r = static_cast<int>(recv(s, reinterpret_cast<char*>(dst + off), static_cast<int>(n - off), 0));
        if (r <= 0) return false;
        off += static_cast<size_t>(r);
    }
    return true;
}
inline bool recv_frame(sock_t s, uint8_t& type, std::vector<uint8_t>& payload) {
    uint8_t h[5];
    if (!recv_all(s, h, 5)) return false;
    uint32_t len = static_cast<uint32_t>(h[0]) | (static_cast<uint32_t>(h[1]) << 8) | (static_cast<uint32_t>(h[2]) << 16) | (static_cast<uint32_t>(h[3]) << 24);
    if (len == 0 || len > (1u << 30)) return false;
    type = h[4];
    payload.resize(len - 1);
    return len == 1 || recv_all(s, payload.data(), len - 1);
}

// Incremental frame parser for the coordinator's non-blocking event loop.
struct FrameBuffer {
    std::vector<uint8_t> buf;
    // Extract one complete frame if available.
    bool pop(uint8_t& type, std::vector<uint8_t>& payload, bool& bad) {
        bad = false;
        if (buf.size() < 5) return false;
        uint32_t len = static_cast<uint32_t>(buf[0]) | (static_cast<uint32_t>(buf[1]) << 8) | (static_cast<uint32_t>(buf[2]) << 16) | (static_cast<uint32_t>(buf[3]) << 24);
        if (len == 0 || len > (1u << 30)) { bad = true; return false; }
        if (buf.size() < 4 + static_cast<size_t>(len)) return false;
        type = buf[4];
        payload.assign(buf.begin() + 5, buf.begin() + 4 + len);
        buf.erase(buf.begin(), buf.begin() + 4 + len);
        return true;
    }
};

}  // namespace ms
