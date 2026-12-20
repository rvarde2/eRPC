/**
 * @file baseApp.cc
 * @brief YAML-driven eRPC app that can run as a server, a client, or both.
 *
 *   sudo ./build/baseApp --config apps/baseApp/server.yaml
 *   sudo ./build/baseApp --config apps/baseApp/client.yaml \
 *        --set client.window_size=32
 *
 * Wire protocol: the first 8 bytes of every request hold the response size the
 * client wants (uint64, host order). The server replies with that many bytes,
 * capped by server.max_resp_size. The client checks every response length.
 *
 * Rpc IDs: server thread i uses rpc_id i. Client thread j uses rpc_id
 * (server.threads + j) in "both" mode, and j in "client" mode.
 */
#include <arpa/inet.h>
#include <ifaddrs.h>
#include <netdb.h>
#include <pthread.h>
#include <sched.h>
#include <signal.h>

#include <atomic>
#include <chrono>
#include <cstdio>
#include <cstring>
#include <fstream>
#include <memory>
#include <thread>

#include "HdrHistogram_c/src/hdr_histogram.h"
#include "config.h"
#include "rpc.h"

#ifdef ERPC_INFINIBAND
#include <infiniband/verbs.h>
#endif

using Clock = std::chrono::steady_clock;
using RpcT = erpc::Rpc<erpc::CTransport>;

static constexpr size_t kSliceMs = 100;  // event-loop slice between stat publishes
static constexpr double kLatFac = 10.0;  // histogram unit = 0.1 us
static constexpr int64_t kHistMax = 1000 * 1000 * 1000;

static volatile sig_atomic_t g_signal = 0;
static std::atomic<bool> g_stop(false);    // stop everything (signal or failure)
static std::atomic<bool> g_failed(false);  // a thread hit a fatal error
static void on_signal(int) { g_signal = 1; }

static void fatal_thread(const std::string &who, const std::string &msg) {
  fprintf(stderr, "baseApp: ERROR [%s]: %s\n", who.c_str(), msg.c_str());
  g_failed = true;
  g_stop = true;
}

static bool should_stop() { return g_stop.load() || g_signal != 0; }

static double ms_since(Clock::time_point t) {
  return std::chrono::duration<double, std::milli>(Clock::now() - t).count();
}

// Decrements the running-thread counter on any exit path from a worker
struct RunningGuard {
  std::atomic<int> *running;
  explicit RunningGuard(std::atomic<int> *r) : running(r) {}
  ~RunningGuard() { running->fetch_sub(1); }
};

// Pin the calling thread to one logical CPU id
static void pin_self(size_t cpu) {
  cpu_set_t set;
  CPU_ZERO(&set);
  CPU_SET(cpu, &set);
  const int ret = pthread_setaffinity_np(pthread_self(), sizeof(set), &set);
  if (ret != 0) {
    throw std::runtime_error("Failed to pin thread to CPU " +
                             std::to_string(cpu));
  }
}

// ---------------------------------------------------------------------------
// Server
// ---------------------------------------------------------------------------

struct ServerCtx {
  RpcT *rpc = nullptr;
  size_t max_resp = 0;
  uint64_t handled = 0;
};

static void req_handler(erpc::ReqHandle *h, void *_c) {
  auto *c = static_cast<ServerCtx *>(_c);
  c->handled++;

  uint64_t want = 1;
  const erpc::MsgBuffer *req = h->get_req_msgbuf();
  if (req->get_data_size() >= sizeof(want)) memcpy(&want, req->buf_, sizeof(want));
  if (want == 0) want = 1;
  if (want > c->max_resp) want = c->max_resp;
  const size_t n = static_cast<size_t>(want);

  if (n <= erpc::CTransport::kMaxDataPerPkt) {
    RpcT::resize_msg_buffer(&h->pre_resp_msgbuf_, n);
    c->rpc->enqueue_response(h, &h->pre_resp_msgbuf_);
  } else {
    h->dyn_resp_msgbuf_ = c->rpc->alloc_msg_buffer_or_die(n);  // eRPC frees it
    c->rpc->enqueue_response(h, &h->dyn_resp_msgbuf_);
  }
}

static void server_sm_handler(int, erpc::SmEventType, erpc::SmErrType, void *) {}

static void server_thread(const baseApp::Config *cfg, erpc::Nexus *nexus,
                          size_t idx, std::atomic<uint64_t> *published,
                          std::atomic<int> *running) {
  RunningGuard guard(running);
  const std::string who = "server-" + std::to_string(idx);
  try {
    pin_self(cfg->server.cores[idx]);
    ServerCtx c;
    c.max_resp = cfg->server.max_resp_size;
    RpcT rpc(nexus, &c, static_cast<uint8_t>(idx), server_sm_handler,
             static_cast<uint8_t>(cfg->phy_port));
    c.rpc = &rpc;

    const auto start = Clock::now();
    while (!should_stop()) {
      rpc.run_event_loop(kSliceMs);
      published->store(c.handled, std::memory_order_relaxed);
      if (cfg->server.run_ms > 0 &&
          ms_since(start) >= static_cast<double>(cfg->server.run_ms)) {
        break;
      }
    }
    published->store(c.handled, std::memory_order_relaxed);
  } catch (const std::exception &e) {
    fatal_thread(who, e.what());
  }
}

// ---------------------------------------------------------------------------
// Client
// ---------------------------------------------------------------------------

struct ClientResult {
  hdr_histogram *hist = nullptr;
  uint64_t measured_done = 0;
  double measured_sec = 0;
  uint64_t bad_resp = 0;
  bool ok = false;
};

struct ClientCtx {
  RpcT *rpc = nullptr;
  const baseApp::ClientCfg *cfg = nullptr;
  std::vector<int> sessions;
  erpc::FastRand rand;
  std::vector<size_t> start_tsc;
  std::vector<erpc::MsgBuffer> req, resp;
  hdr_histogram *hist = nullptr;
  size_t sm_connected = 0, sm_failed = 0;
  uint64_t done = 0, bad_resp = 0;
  bool record = false;
  bool sending = true;
  double freq_ghz = 0;
};

static void client_sm_handler(int, erpc::SmEventType ev, erpc::SmErrType err,
                              void *_c) {
  auto *c = static_cast<ClientCtx *>(_c);
  if (ev == erpc::SmEventType::kConnected) {
    c->sm_connected++;
  } else if (ev == erpc::SmEventType::kConnectFailed) {
    c->sm_failed++;
    fprintf(stderr, "baseApp: session connect failed: %s\n",
            erpc::sm_err_type_str(err).c_str());
  }
}

static void cont_func(void *_c, void *_tag);

static inline void send_req(ClientCtx &c, size_t slot) {
  const size_t r = (static_cast<size_t>(c.rand.next_u32()) * c.sessions.size()) >> 32;
  c.start_tsc[slot] = erpc::rdtsc();
  c.rpc->enqueue_request(c.sessions[r], static_cast<uint8_t>(c.cfg->req_type),
                         &c.req[slot], &c.resp[slot], cont_func,
                         reinterpret_cast<void *>(slot));
}

static void cont_func(void *_c, void *_tag) {
  auto *c = static_cast<ClientCtx *>(_c);
  const size_t slot = reinterpret_cast<size_t>(_tag);

  if (c->resp[slot].get_data_size() != c->cfg->resp_size) c->bad_resp++;
  if (c->record) {
    const double us =
        erpc::to_usec(erpc::rdtsc() - c->start_tsc[slot], c->freq_ghz);
    int64_t v = static_cast<int64_t>(us * kLatFac);
    if (v < 1) v = 1;
    hdr_record_value(c->hist, v);
  }
  c->done++;
  if (c->sending) send_req(*c, slot);
}

static void client_thread(const baseApp::Config *cfg, erpc::Nexus *nexus,
                          size_t idx, std::atomic<uint64_t> *published,
                          ClientResult *result, std::atomic<int> *running) {
  RunningGuard guard(running);
  const std::string who = "client-" + std::to_string(idx);
  ClientCtx c;
  try {
    const baseApp::ClientCfg &cc = cfg->client;
    c.cfg = &cc;
    pin_self(cc.cores[idx]);

    if (hdr_init(1, kHistMax, 2, &c.hist) != 0) {
      throw std::runtime_error("hdr_init failed");
    }
    result->hist = c.hist;

    const size_t rpc_id = (cfg->runs_server() ? cfg->server.threads : 0) + idx;
    RpcT rpc(nexus, &c, static_cast<uint8_t>(rpc_id), client_sm_handler,
             static_cast<uint8_t>(cfg->phy_port));
    rpc.retry_connect_on_invalid_rpc_id_ = true;
    c.rpc = &rpc;
    c.freq_ghz = rpc.get_freq_ghz();

    // Buffers: the first 8 bytes of each request carry the wanted resp size
    c.start_tsc.assign(cc.window_size, 0);
    for (size_t i = 0; i < cc.window_size; i++) {
      c.req.push_back(rpc.alloc_msg_buffer_or_die(cc.req_size));
      c.resp.push_back(rpc.alloc_msg_buffer_or_die(cc.resp_size));
      const uint64_t want = cc.resp_size;
      memcpy(c.req[i].buf_, &want, sizeof(want));
    }

    // Connect to every remote server Rpc
    size_t expected = 0;
    for (const auto &peer : cc.servers) {
      for (size_t t = 0; t < peer.rpc_threads; t++) {
        const int s = rpc.create_session(peer.uri, static_cast<uint8_t>(t));
        if (s < 0) throw std::runtime_error("create_session failed: " + peer.uri);
        c.sessions.push_back(s);
        expected++;
      }
    }
    const auto t_conn = Clock::now();
    while (c.sm_connected < expected) {
      rpc.run_event_loop(10);
      if (should_stop()) return;
      if (c.sm_failed > 0) throw std::runtime_error("a session failed to connect");
      if (ms_since(t_conn) > static_cast<double>(cc.connect_timeout_ms)) {
        throw std::runtime_error(
            "timed out connecting sessions (" + std::to_string(c.sm_connected) +
            "/" + std::to_string(expected) +
            "). Is the server running, and are the URIs/ports right?");
      }
    }

    // Run
    for (size_t i = 0; i < cc.window_size; i++) send_req(c, i);

    const auto t0 = Clock::now();
    bool warm = (cc.warmup_ms == 0);
    uint64_t done_at_warm = 0;
    Clock::time_point t_warm = t0;
    c.record = warm;

    while (!should_stop()) {
      rpc.run_event_loop(kSliceMs);
      published->store(c.done, std::memory_order_relaxed);
      const double el = ms_since(t0);
      if (!warm && el >= static_cast<double>(cc.warmup_ms)) {
        warm = true;
        c.record = true;
        done_at_warm = c.done;
        t_warm = Clock::now();
      }
      if (el >= static_cast<double>(cfg->test_ms)) break;
    }
    c.sending = false;
    published->store(c.done, std::memory_order_relaxed);

    if (warm) {
      result->measured_done = c.done - done_at_warm;
      result->measured_sec = ms_since(t_warm) / 1000.0;
    }
    result->bad_resp = c.bad_resp;
    result->ok = warm && !should_stop();
    if (!warm && !g_failed) {
      fprintf(stderr, "baseApp: %s: test_ms (%zu) <= warmup_ms (%zu); no samples\n",
              who.c_str(), cfg->test_ms, cc.warmup_ms);
    }
  } catch (const std::exception &e) {
    fatal_thread(who, e.what());
  }
}

// ---------------------------------------------------------------------------
// NIC description (sanity check for phy_port vs. the control IP)
// ---------------------------------------------------------------------------

static std::vector<std::string> local_ipv4s(const std::string &ifname) {
  std::vector<std::string> ret;
  struct ifaddrs *ifa = nullptr;
  if (getifaddrs(&ifa) != 0) return ret;
  for (struct ifaddrs *p = ifa; p != nullptr; p = p->ifa_next) {
    if (p->ifa_addr == nullptr || p->ifa_addr->sa_family != AF_INET) continue;
    if (ifname != p->ifa_name) continue;
    char buf[INET_ADDRSTRLEN];
    auto *sin = reinterpret_cast<struct sockaddr_in *>(p->ifa_addr);
    if (inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf)) != nullptr) {
      ret.push_back(buf);
    }
  }
  freeifaddrs(ifa);
  return ret;
}

static std::string resolve_ipv4(const std::string &host) {
  struct addrinfo hints;
  memset(&hints, 0, sizeof(hints));
  hints.ai_family = AF_INET;
  struct addrinfo *res = nullptr;
  if (getaddrinfo(host.c_str(), nullptr, &hints, &res) != 0) return "";
  char buf[INET_ADDRSTRLEN] = {0};
  auto *sin = reinterpret_cast<struct sockaddr_in *>(res->ai_addr);
  inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf));
  freeaddrinfo(res);
  return buf;
}

static bool is_local_ipv4(const std::string &ip) {
  bool found = false;
  struct ifaddrs *ifa = nullptr;
  if (getifaddrs(&ifa) != 0) return false;
  for (struct ifaddrs *p = ifa; p != nullptr; p = p->ifa_next) {
    if (p->ifa_addr == nullptr || p->ifa_addr->sa_family != AF_INET) continue;
    char buf[INET_ADDRSTRLEN];
    auto *sin = reinterpret_cast<struct sockaddr_in *>(p->ifa_addr);
    if (inet_ntop(AF_INET, &sin->sin_addr, buf, sizeof(buf)) != nullptr &&
        ip == buf) {
      found = true;
    }
  }
  freeifaddrs(ifa);
  return found;
}

#ifdef ERPC_INFINIBAND
// Mirrors eRPC's own port resolution: count active ports across devices, in
// libibverbs device order. Returns a one-line description, or throws.
static std::string describe_phy_port(size_t phy_port, const std::string &ctl_host) {
  int n = 0;
  struct ibv_device **list = ibv_get_device_list(&n);
  if (list == nullptr) throw std::runtime_error("ibv_get_device_list failed");
  size_t remaining = phy_port;
  std::string out;
  for (int d = 0; d < n && out.empty(); d++) {
    struct ibv_context *ctx = ibv_open_device(list[d]);
    if (ctx == nullptr) continue;
    struct ibv_device_attr da;
    memset(&da, 0, sizeof(da));
    if (ibv_query_device(ctx, &da) == 0) {
      for (uint8_t p = 1; p <= da.phys_port_cnt && out.empty(); p++) {
        struct ibv_port_attr pa;
        if (ibv_query_port(ctx, p, &pa) != 0) continue;
        if (pa.phys_state != IBV_PORT_ACTIVE &&
            pa.phys_state != IBV_PORT_ACTIVE_DEFER) {
          continue;
        }
        if (remaining > 0) {
          remaining--;
          continue;
        }
        const std::string dev = ibv_get_device_name(list[d]);
        std::string netdev;
        std::ifstream f("/sys/class/infiniband/" + dev + "/ports/" +
                        std::to_string(p) + "/gid_attrs/ndevs/0");
        if (f) std::getline(f, netdev);
        const auto ips = local_ipv4s(netdev);
        std::string ip_str;
        for (const auto &ip : ips) ip_str += (ip_str.empty() ? "" : ",") + ip;
        out = dev + " port " + std::to_string(p) + ", netdev " +
              (netdev.empty() ? "?" : netdev) + ", ipv4 [" + ip_str + "]";

        const std::string ctl_ip = resolve_ipv4(ctl_host);
        bool match = false;
        for (const auto &ip : ips) match = match || (ip == ctl_ip);
        if (!ctl_ip.empty() && !match) {
          out += "\n  WARNING: local_uri host " + ctl_host + " (" + ctl_ip +
                 ") is not an address of this NIC. The control handshake can "
                 "still work over another interface while datapath traffic "
                 "goes out the wrong port. Check nic.phy_port.";
        }
      }
    }
    ibv_close_device(ctx);
  }
  ibv_free_device_list(list);
  if (out.empty()) {
    throw std::runtime_error("nic.phy_port " + std::to_string(phy_port) +
                             " does not resolve to an active port");
  }
  return out;
}
#else
static std::string describe_phy_port(size_t, const std::string &) {
  return "(NIC description only implemented for the infiniband/RoCE transport)";
}
#endif

// ---------------------------------------------------------------------------
// main
// ---------------------------------------------------------------------------

static void usage() {
  printf("Usage: baseApp --config FILE.yaml [--set key.path=value ...]\n");
}

int main(int argc, char **argv) {
  std::string cfg_path;
  std::vector<std::string> overrides;
  for (int i = 1; i < argc; i++) {
    const std::string a = argv[i];
    if (a == "--config" && i + 1 < argc) cfg_path = argv[++i];
    else if (a == "--set" && i + 1 < argc) overrides.push_back(argv[++i]);
    else if (a == "-h" || a == "--help") { usage(); return 0; }
    else { fprintf(stderr, "unknown argument: %s\n", a.c_str()); usage(); return 2; }
  }
  if (cfg_path.empty()) { usage(); return 2; }

  baseApp::Config cfg;
  try {
    YAML::Node root = YAML::LoadFile(cfg_path);
    for (const auto &kv : overrides) baseApp::apply_override(root, kv);
    cfg = baseApp::parse_config(root);
  } catch (const YAML::Exception &e) {
    fprintf(stderr, "baseApp: cannot read %s: %s\n", cfg_path.c_str(), e.what());
    return 2;
  } catch (const std::exception &e) {
    fprintf(stderr, "baseApp: %s\n", e.what());
    return 2;
  }

  const char *role_s = cfg.role == baseApp::Role::kServer   ? "server"
                       : cfg.role == baseApp::Role::kClient ? "client"
                                                                : "both";
  const std::string ctl_host = cfg.local_uri.substr(0, cfg.local_uri.find(':'));
  printf("baseApp: config=%s role=%s local_uri=%s numa=%zu phy_port=%zu\n",
         cfg_path.c_str(), role_s, cfg.local_uri.c_str(), cfg.numa_node, cfg.phy_port);
  {
    // eRPC's Nexus talks to itself on local_uri (e.g., to unblock its SM thread
    // at shutdown), so the host must be an address of THIS machine.
    const std::string ip = resolve_ipv4(ctl_host);
    if (ip.empty() || !is_local_ipv4(ip)) {
      fprintf(stderr,
              "baseApp: ERROR: local_uri host '%s' (%s) is not an address of "
              "this machine. Is this the right config file for this node?\n",
              ctl_host.c_str(), ip.empty() ? "unresolvable" : ip.c_str());
      return 2;
    }
  }
  try {
    printf("baseApp: NIC: %s\n", describe_phy_port(cfg.phy_port, ctl_host).c_str());
  } catch (const std::exception &e) {
    fprintf(stderr, "baseApp: ERROR: %s\n", e.what());
    return 2;
  }
  if (cfg.runs_server()) {
    printf("baseApp: server threads=%zu req_type=%zu max_resp_size=%zu run_ms=%zu\n",
           cfg.server.threads, cfg.server.req_type, cfg.server.max_resp_size,
           cfg.server.run_ms);
  }
  if (cfg.runs_client()) {
    printf("baseApp: client threads=%zu window=%zu req_size=%zu resp_size=%zu "
           "test_ms=%zu warmup_ms=%zu peers=%zu\n",
           cfg.client.threads, cfg.client.window_size, cfg.client.req_size,
           cfg.client.resp_size, cfg.test_ms, cfg.client.warmup_ms,
           cfg.client.servers.size());
  }
  if (cfg.runs_client()) {
    const size_t max_msg = RpcT::kMaxMsgSize;
    if (cfg.client.req_size > max_msg || cfg.client.resp_size > max_msg) {
      fprintf(stderr, "baseApp: req_size/resp_size exceed eRPC max %zu\n", max_msg);
      return 2;
    }
  }
  const size_t max_msg_all = RpcT::kMaxMsgSize;
  if (cfg.runs_server() && cfg.server.max_resp_size > max_msg_all) {
    fprintf(stderr, "baseApp: server.max_resp_size exceeds eRPC max %zu\n",
            max_msg_all);
    return 2;
  }
  fflush(stdout);

  signal(SIGINT, on_signal);
  signal(SIGTERM, on_signal);

  std::unique_ptr<erpc::Nexus> nexus;
  try {
    nexus.reset(new erpc::Nexus(cfg.local_uri, cfg.numa_node, 0));
    if (cfg.runs_server()) {
      nexus->register_req_func(static_cast<uint8_t>(cfg.server.req_type), req_handler);
    }
  } catch (const std::exception &e) {
    fprintf(stderr, "baseApp: Nexus creation failed: %s\n", e.what());
    return 1;
  }

  const size_t ns = cfg.runs_server() ? cfg.server.threads : 0;
  const size_t nc = cfg.runs_client() ? cfg.client.threads : 0;
  std::vector<std::atomic<uint64_t>> srv_pub(ns), cli_pub(nc);
  for (auto &a : srv_pub) a.store(0);
  for (auto &a : cli_pub) a.store(0);
  std::vector<ClientResult> results(nc);
  std::atomic<int> running(static_cast<int>(ns + nc));
  std::vector<std::thread> threads;

  for (size_t i = 0; i < ns; i++) {
    threads.emplace_back(server_thread, &cfg, nexus.get(), i, &srv_pub[i], &running);
  }
  for (size_t i = 0; i < nc; i++) {
    threads.emplace_back(client_thread, &cfg, nexus.get(), i, &cli_pub[i],
                         &results[i], &running);
  }

  // Once-per-second totals
  uint64_t prev_s = 0, prev_c = 0;
  auto prev_t = Clock::now();
  size_t sec = 0;
  while (running.load() > 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1000));
    uint64_t s = 0, c = 0;
    for (auto &a : srv_pub) s += a.load(std::memory_order_relaxed);
    for (auto &a : cli_pub) c += a.load(std::memory_order_relaxed);
    const double dt = ms_since(prev_t) / 1000.0;
    prev_t = Clock::now();
    sec++;
    printf("[%3zus]", sec);
    if (ns) printf("  server %.3f Mrps", static_cast<double>(s - prev_s) / dt / 1e6);
    if (nc) printf("  client %.3f Mrps", static_cast<double>(c - prev_c) / dt / 1e6);
    printf("\n");
    fflush(stdout);
    prev_s = s;
    prev_c = c;
  }
  for (auto &t : threads) t.join();

  // Aggregate client results
  int rc = g_failed ? 1 : 0;
  if (nc > 0 && !g_failed) {
    hdr_histogram *all = nullptr;
    hdr_init(1, kHistMax, 2, &all);
    double mops = 0;
    uint64_t bad = 0, samples = 0;
    bool all_ok = true;
    for (auto &r : results) {
      if (r.hist != nullptr) hdr_add(all, r.hist);
      if (r.measured_sec > 0) mops += static_cast<double>(r.measured_done) / r.measured_sec / 1e6;
      bad += r.bad_resp;
      samples += r.measured_done;
      all_ok = all_ok && r.ok;
    }
    auto pct = [&](double p) { return static_cast<double>(hdr_value_at_percentile(all, p)) / kLatFac; };
    printf("\n== client summary (after %zu ms warmup) ==\n", cfg.client.warmup_ms);
    printf("threads %zu, window %zu, req %zu B, resp %zu B\n", cfg.client.threads,
           cfg.client.window_size, cfg.client.req_size, cfg.client.resp_size);
    printf("throughput  %.3f Mrps  (%.2f Gbps request payload)\n", mops,
           mops * 1e6 * static_cast<double>(cfg.client.req_size) * 8 / 1e9);
    printf("latency us  p50 %.1f  p5 %.1f  p99 %.1f  p99.9 %.1f  p99.99 %.1f  max %.1f\n",
           pct(50), pct(5), pct(99), pct(99.9), pct(99.99),
           static_cast<double>(hdr_max(all)) / kLatFac);
    printf("samples %llu, bad-size responses %llu%s\n",
           static_cast<unsigned long long>(samples), static_cast<unsigned long long>(bad),
           all_ok ? "" : "  (run was interrupted)");
    if (bad > 0) rc = 1;

    if (!cfg.output_file.empty()) {
      FILE *f = fopen(cfg.output_file.c_str(), "w");
      if (f == nullptr) {
        fprintf(stderr, "baseApp: cannot write %s\n", cfg.output_file.c_str());
        rc = 1;
      } else {
        fprintf(f,
                "{\"role\":\"%s\",\"threads\":%zu,\"window_size\":%zu,\"req_size\":%zu,"
                "\"resp_size\":%zu,\"phy_port\":%zu,\"test_ms\":%zu,\"warmup_ms\":%zu,"
                "\"mrps\":%.4f,\"lat_us\":{\"p5\":%.1f,\"p50\":%.1f,\"p99\":%.1f,"
                "\"p99_9\":%.1f,\"p99_99\":%.1f,\"max\":%.1f},"
                "\"samples\":%llu,\"bad_resp\":%llu,\"complete\":%s}\n",
                role_s, cfg.client.threads, cfg.client.window_size, cfg.client.req_size,
                cfg.client.resp_size, cfg.phy_port, cfg.test_ms, cfg.client.warmup_ms,
                mops, pct(5), pct(50), pct(99), pct(99.9), pct(99.99),
                static_cast<double>(hdr_max(all)) / kLatFac,
                static_cast<unsigned long long>(samples),
                static_cast<unsigned long long>(bad), all_ok ? "true" : "false");
        fclose(f);
        printf("wrote %s\n", cfg.output_file.c_str());
      }
    }
    hdr_close(all);
  }
  for (auto &r : results) {
    if (r.hist != nullptr) hdr_close(r.hist);
  }
  return rc;
}
