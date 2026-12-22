/**
 * @file config.h
 * @brief YAML configuration for the kv_cache app (same scheme as baseApp).
 *
 * One binary, one YAML file; `role` selects server, client or both. Any value
 * can be overridden with `--set dotted.key.path=value`.
 */
#pragma once

#include <yaml-cpp/yaml.h>

#include <cstdint>
#include <set>
#include <sstream>
#include <stdexcept>
#include <string>
#include <vector>

namespace kvCache {

enum class Role { kServer, kClient, kBoth };

struct ServerPeer {
  std::string uri;     // hostname:port of the remote process's Nexus
  size_t rpc_threads;  // remote server Rpc IDs 0..rpc_threads-1 are connected
};

struct KvCfg {
  size_t num_records = 0;  // N: keys are 0..N-1
  size_t value_size = 0;   // bytes, >= 8
};

struct ServerCfg {
  size_t threads = 1;
  std::vector<size_t> cores;  // logical CPU ids, one per thread
  size_t req_type = 1;
  size_t run_ms = 0;          // 0 = run until SIGINT/SIGTERM
};

struct ClientCfg {
  size_t threads = 1;
  std::vector<size_t> cores;
  size_t req_type = 1;
  size_t window_size = 8;  // outstanding requests per client thread
  // Sessions opened to EACH server Rpc thread. eRPC allows at most 8 outstanding
  // requests per session (kSessionReqWindow), so the in-flight cap of one client
  // thread is min(window_size, 8 * sessions_per_server_thread * server threads).
  size_t sessions_per_server_thread = 1;
  size_t warmup_ms = 2000;
  size_t connect_timeout_ms = 60000;
  std::string trace;       // path of the binary trace
  std::string keys = "trace";  // "trace" or "uniform" (same op mix, uniform keys)
  size_t seed = 1;         // for keys: uniform
  std::vector<ServerPeer> servers;
};

struct Config {
  Role role = Role::kClient;
  std::string local_uri;
  size_t numa_node = 0;
  size_t phy_port = 0;      // index among *active* ports, in device order
  size_t test_ms = 30000;   // client measurement duration (incl. warmup)
  std::string output_file;  // optional JSON result path
  KvCfg kv;
  ServerCfg server;
  ClientCfg client;

  bool runs_server() const { return role != Role::kClient; }
  bool runs_client() const { return role != Role::kServer; }
};

[[noreturn]] static inline void cfg_fail(const std::string &msg) {
  throw std::runtime_error("config error: " + msg);
}

static inline void check_keys(const YAML::Node &n, const std::string &path,
                              const std::set<std::string> &allowed) {
  if (!n.IsMap()) cfg_fail("'" + path + "' must be a mapping");
  for (auto it = n.begin(); it != n.end(); ++it) {
    const std::string k = it->first.as<std::string>();
    if (allowed.count(k) == 0) {
      cfg_fail("unknown key '" + (path.empty() ? k : path + "." + k) + "'");
    }
  }
}

template <typename T>
static inline T get_or(const YAML::Node &n, const std::string &path,
                       const std::string &key, T def) {
  const YAML::Node v = n[key];
  if (!v) return def;
  try {
    return v.as<T>();
  } catch (const YAML::Exception &) {
    cfg_fail("'" + path + key + "' has an invalid value");
  }
}

template <typename T>
static inline T require(const YAML::Node &n, const std::string &path,
                        const std::string &key) {
  if (!n[key]) cfg_fail("missing required key '" + path + key + "'");
  return get_or<T>(n, path, key, T());
}

static inline std::vector<size_t> get_cores(const YAML::Node &n,
                                            const std::string &path,
                                            size_t threads) {
  std::vector<size_t> ret;
  const YAML::Node v = n["cores"];
  if (!v) cfg_fail("missing required key '" + path + "cores'");
  if (!v.IsSequence()) cfg_fail("'" + path + "cores' must be a list");
  for (size_t i = 0; i < v.size(); i++) ret.push_back(v[i].as<size_t>());
  if (ret.size() != threads) {
    cfg_fail("'" + path + "cores' has " + std::to_string(ret.size()) +
             " entries but '" + path + "threads' is " + std::to_string(threads));
  }
  return ret;
}

static inline Config parse_config(const YAML::Node &root) {
  Config c;
  check_keys(root, "",
             {"role", "local_uri", "numa_node", "nic", "test_ms", "output", "kv",
              "server", "client"});

  const std::string role = require<std::string>(root, "", "role");
  if (role == "server") c.role = Role::kServer;
  else if (role == "client") c.role = Role::kClient;
  else if (role == "both") c.role = Role::kBoth;
  else cfg_fail("'role' must be server, client or both (got '" + role + "')");

  c.local_uri = require<std::string>(root, "", "local_uri");
  if (c.local_uri.find(':') == std::string::npos) {
    cfg_fail("'local_uri' must look like host:port");
  }
  c.numa_node = get_or<size_t>(root, "", "numa_node", 0);
  c.test_ms = get_or<size_t>(root, "", "test_ms", c.test_ms);

  if (root["nic"]) {
    check_keys(root["nic"], "nic", {"phy_port"});
    c.phy_port = get_or<size_t>(root["nic"], "nic.", "phy_port", 0);
  }
  if (root["output"]) {
    check_keys(root["output"], "output", {"file"});
    c.output_file = get_or<std::string>(root["output"], "output.", "file", "");
  }

  // N and value_size must be identical in the server and client configs
  if (!root["kv"]) cfg_fail("missing required section 'kv'");
  check_keys(root["kv"], "kv", {"num_records", "value_size"});
  c.kv.num_records = require<size_t>(root["kv"], "kv.", "num_records");
  c.kv.value_size = require<size_t>(root["kv"], "kv.", "value_size");
  if (c.kv.num_records == 0) cfg_fail("'kv.num_records' must be > 0");
  if (c.kv.value_size < 8) cfg_fail("'kv.value_size' must be >= 8");

  if (c.runs_server()) {
    const YAML::Node s = root["server"];
    if (!s) cfg_fail("role '" + role + "' needs a 'server' section");
    check_keys(s, "server", {"threads", "cores", "req_type", "run_ms"});
    c.server.threads = get_or<size_t>(s, "server.", "threads", 1);
    c.server.cores = get_cores(s, "server.", c.server.threads);
    c.server.req_type = get_or<size_t>(s, "server.", "req_type", 1);
    c.server.run_ms = get_or<size_t>(s, "server.", "run_ms", 0);
    if (c.server.threads == 0) cfg_fail("'server.threads' must be > 0");
  }

  if (c.runs_client()) {
    const YAML::Node cl = root["client"];
    if (!cl) cfg_fail("role '" + role + "' needs a 'client' section");
    check_keys(cl, "client",
               {"threads", "cores", "req_type", "window_size", "sessions_per_server_thread",
                "warmup_ms", "connect_timeout_ms", "trace", "keys", "seed", "servers"});
    ClientCfg &cc = c.client;
    cc.threads = get_or<size_t>(cl, "client.", "threads", 1);
    cc.cores = get_cores(cl, "client.", cc.threads);
    cc.req_type = get_or<size_t>(cl, "client.", "req_type", 1);
    cc.window_size = get_or<size_t>(cl, "client.", "window_size", 8);
    cc.sessions_per_server_thread =
        get_or<size_t>(cl, "client.", "sessions_per_server_thread", 1);
    cc.warmup_ms = get_or<size_t>(cl, "client.", "warmup_ms", cc.warmup_ms);
    cc.connect_timeout_ms = get_or<size_t>(cl, "client.", "connect_timeout_ms",
                                           cc.connect_timeout_ms);
    cc.trace = require<std::string>(cl, "client.", "trace");
    cc.keys = get_or<std::string>(cl, "client.", "keys", "trace");
    cc.seed = get_or<size_t>(cl, "client.", "seed", 1);
    if (cc.threads == 0) cfg_fail("'client.threads' must be > 0");
    if (cc.window_size == 0) cfg_fail("'client.window_size' must be > 0");
    if (cc.sessions_per_server_thread == 0) {
      cfg_fail("'client.sessions_per_server_thread' must be > 0");
    }
    if (cc.keys != "trace" && cc.keys != "uniform") {
      cfg_fail("'client.keys' must be trace or uniform");
    }

    const YAML::Node peers = cl["servers"];
    if (!peers || !peers.IsSequence() || peers.size() == 0) {
      cfg_fail("'client.servers' must be a non-empty list");
    }
    for (size_t i = 0; i < peers.size(); i++) {
      const std::string p = "client.servers." + std::to_string(i);
      check_keys(peers[i], p, {"uri", "rpc_threads"});
      ServerPeer sp;
      sp.uri = require<std::string>(peers[i], p + ".", "uri");
      sp.rpc_threads = get_or<size_t>(peers[i], p + ".", "rpc_threads", 1);
      if (sp.uri.find(':') == std::string::npos) {
        cfg_fail("'" + p + ".uri' must look like host:port");
      }
      if (sp.rpc_threads == 0) cfg_fail("'" + p + ".rpc_threads' must be > 0");
      cc.servers.push_back(sp);
    }
  }
  return c;
}

// Command-line overrides: `--set a.b.c=value`
static inline bool is_index(const std::string &s) {
  if (s.empty()) return false;
  for (char ch : s) {
    if (ch < '0' || ch > '9') return false;
  }
  return true;
}

static inline void apply_override(YAML::Node root, const std::string &kv) {
  const size_t eq = kv.find('=');
  if (eq == std::string::npos || eq == 0) {
    cfg_fail("--set expects key.path=value (got '" + kv + "')");
  }
  const std::string value = kv.substr(eq + 1);

  std::vector<std::string> parts;
  std::stringstream ss(kv.substr(0, eq));
  std::string tok;
  while (std::getline(ss, tok, '.')) parts.push_back(tok);

  YAML::Node cur = root;
  for (size_t i = 0; i < parts.size(); i++) {
    const bool last = (i + 1 == parts.size());
    if (cur.IsSequence() && is_index(parts[i])) {
      const size_t idx = std::stoul(parts[i]);
      if (idx >= cur.size()) cfg_fail("--set index out of range: " + kv);
      if (last) cur[idx] = value;
      else cur.reset(cur[idx]);
    } else {
      if (!cur.IsMap() && !cur.IsNull()) {
        cfg_fail("--set path goes through a non-mapping: " + kv);
      }
      if (last) cur[parts[i]] = value;
      else cur.reset(cur[parts[i]]);
    }
  }
}

}  // namespace kvCache
