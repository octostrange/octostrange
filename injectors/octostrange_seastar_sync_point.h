// OctoStrange Seastar-native deterministic SyncPoint latch & fault-injection
// header for Crimson OSD and SeaStore.
//
// Pure cooperative scheduling latches: yields via seastar::sleep() without ever
// blocking a Seastar reactor thread. Zero Ceph option-schema edits required:
// drop this header into <ceph>/src/crimson/osd/octostrange_seastar_sync_point.h
// (done automatically by `./octostrange vstart prep`), #include it in the
// target .cc files, and control schedules at runtime via:
//
//   OCTOSTRANGE_SYNC_CONFIG=/path/to/sync.plan
//   OCTOSTRANGE_SYNC_TRACE=/path/to/witness.jsonl
//   OCTOSTRANGE_SYNC_DIR=/path/to/shared_dir   # optional cross-OSD / cross-process dir
//
// When OCTOSTRANGE_SYNC_CONFIG is unset, every hook is a single atomic load no-op.
//
// Plan file format (one directive per line, '#' comments ignored):
//   timeout_ms <ms>                            # dep/barrier wait timeout (default: 8000)
//   dep <before_selector> -> <after_selector>  # park <after> until <before> clears
//   barrier <point> <count>                    # hold <count> fibers until all arrive
//   delay <selector> <ms>                      # cooperative seastar::sleep(ms)
//   fail <selector> <negative_errno>           # one-shot errno returned by OCTO_CR_INJECT
//   fail_always <selector> <negative_errno>    # repeating errno returned by OCTO_CR_INJECT
//   action <name> <selector>                   # one-shot named action (e.g. drop_conn)
//   crash <selector>                           # simulate SIGKILL/OOM (_exit(137))
//
// Selector syntax:
//   <point>                  matches every hit of <point>
//   <point>#<N>              matches the N-th global hit (1-based)
//   <point>@<key>            matches every hit whose key equals or contains <key>
//   <point>#<N>@<key>        matches the N-th hit (1-based) matching <key>
//
// Witness JSONL output is schema-compatible with `./octostrange witness`.

#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <fstream>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <seastar/core/coroutine.hh>
#include <seastar/core/future.hh>
#include <seastar/core/sleep.hh>

namespace octostrange {

struct SeastarDepRule {
  std::string before;
  std::string after;
};

struct SeastarDelayRule {
  std::string selector;
  int ms = 0;
  bool once = true;
  bool fired = false;
};

struct SeastarFaultRule {
  std::string selector;
  int rc = 0;
  bool once = true;
  bool fired = false;
};

struct SeastarActionRule {
  std::string action;
  std::string selector;
  bool fired = false;
};

struct SeastarCrashRule {
  std::string selector;
  bool fired = false;
};

class SeastarSync {
 public:
  static SeastarSync& instance() {
    static SeastarSync inst;
    return inst;
  }

  void reload_from_env() {
    reset();
    load_from_env();
  }

  bool enabled() const noexcept {
    return enabled_.load(std::memory_order_acquire);
  }

  // Non-blocking signal-only hook usable from synchronous non-coroutine paths.
  void signal(std::string_view point, std::string_view key = {}) {
    if (!enabled()) {
      return;
    }
    int g_hit = 0;
    int k_hit = 0;
    auto matched = record_hit(point, key, g_hit, k_hit);
    log_event("entered", point, key, g_hit);
    mark_cleared(matched, point, key, g_hit, k_hit);
  }

  // One-shot named action hook (e.g., `action drop_conn cr_before_send_reply@obj`).
  bool take_action(std::string_view action,
                   std::string_view point,
                   std::string_view key = {}) {
    if (!enabled()) {
      return false;
    }
    std::string p(point);
    int g_hit = ++action_hits_[p];
    int k_hit = key.empty() ? g_hit : ++action_scoped_hits_[p + "@" + std::string(key)];
    for (auto& r : actions_) {
      if (!r.fired && r.action == action &&
          selector_matches(r.selector, point, key, g_hit, k_hit)) {
        r.fired = true;
        log_event("action_fired", point, key, g_hit,
                  r.action + ":" + r.selector);
        return true;
      }
    }
    return false;
  }

  // Cooperative coroutine latch (void future).
  seastar::future<> hit(std::string point, std::string key = {}) {
    if (!enabled()) {
      co_return;
    }
    (void)co_await hit_inject(std::move(point), std::move(key));
    co_return;
  }

  // Cooperative coroutine latch with optional errno injection (returns 0 or -errno).
  seastar::future<int> hit_inject(std::string point, std::string key = {}) {
    if (!enabled()) {
      co_return 0;
    }
    int g_hit = 0;
    int k_hit = 0;
    auto matched_names = record_hit(point, key, g_hit, k_hit);
    log_event("entered", point, key, g_hit);

    // 1. Wait on any incoming `dep <before> -> <after>` edges.
    for (const auto& d : deps_) {
      if (!selector_matches(d.after, point, key, g_hit, k_hit)) {
        continue;
      }
      std::string edge = d.before + "->" + d.after;
      if (is_cleared(d.before)) {
        log_event("resumed", point, key, g_hit, edge, d.before, 0);
        continue;
      }
      log_event("parked", point, key, g_hit, edge, d.before);
      auto t0 = std::chrono::steady_clock::now();
      auto deadline = t0 + std::chrono::milliseconds(timeout_ms_);
      bool satisfied = false;
      while (true) {
        if (is_cleared(d.before)) {
          satisfied = true;
          break;
        }
        if (std::chrono::steady_clock::now() >= deadline) {
          break;
        }
        co_await seastar::sleep(std::chrono::milliseconds(5));
      }
      auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - t0)
                        .count();
      if (satisfied) {
        log_event("resumed", point, key, g_hit, edge, d.before, waited);
      } else {
        log_event("timeout", point, key, g_hit, edge, d.before, waited);
      }
    }

    // 2. Cooperative barrier rendezvous (`barrier <point> <count>`).
    auto bit = barriers_.find(point);
    if (bit != barriers_.end() && bit->second > 1) {
      int need = bit->second;
      int arrived = ++barrier_arrived_[point];
      std::string edge = "barrier:" + point + ":" + std::to_string(need);
      if (arrived >= need) {
        barrier_released_.insert(point);
        log_event("signaled", point, key, g_hit, edge);
        log_event("resumed", point, key, g_hit, edge, edge, 0);
      } else {
        log_event("parked", point, key, g_hit, edge, edge);
        auto t0 = std::chrono::steady_clock::now();
        auto deadline = t0 + std::chrono::milliseconds(timeout_ms_);
        bool released = false;
        while (true) {
          if (barrier_released_.count(point)) {
            released = true;
            break;
          }
          if (std::chrono::steady_clock::now() >= deadline) {
            break;
          }
          co_await seastar::sleep(std::chrono::milliseconds(5));
        }
        auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                          std::chrono::steady_clock::now() - t0)
                          .count();
        if (released) {
          log_event("resumed", point, key, g_hit, edge, edge, waited);
        } else {
          log_event("timeout", point, key, g_hit, edge, edge, waited);
        }
      }
    }

    // 3. Explicit cooperative scheduling delay (`delay <selector> <ms>`).
    for (auto& dl : delays_) {
      if ((dl.once && dl.fired) ||
          !selector_matches(dl.selector, point, key, g_hit, k_hit)) {
        continue;
      }
      dl.fired = true;
      auto t0 = std::chrono::steady_clock::now();
      if (dl.ms > 0) {
        co_await seastar::sleep(std::chrono::milliseconds(dl.ms));
      }
      auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::steady_clock::now() - t0)
                        .count();
      log_event("delayed", point, key, g_hit, dl.selector, {}, waited);
    }

    // 4. Signal outgoing dependencies after latches/delays settle.
    mark_cleared(matched_names, point, key, g_hit, k_hit);

    // 5. Crash injection (`crash <selector>` -> _exit(137)).
    for (auto& c : crashes_) {
      if (!c.fired && selector_matches(c.selector, point, key, g_hit, k_hit)) {
        c.fired = true;
        log_event("crashed", point, key, g_hit, c.selector, {}, 0, 137);
        ::_exit(137);
      }
    }

    // 6. Errno fault injection (`fail` / `fail_always`).
    int injected_rc = 0;
    for (auto& f : faults_) {
      if (f.once && f.fired) {
        continue;
      }
      if (selector_matches(f.selector, point, key, g_hit, k_hit)) {
        f.fired = true;
        injected_rc = f.rc;
        log_event("injected_err", point, key, g_hit, f.selector, {}, 0, injected_rc);
        break;
      }
    }

    co_return injected_rc;
  }

 private:
  SeastarSync() {
    load_from_env();
  }

  void reset() {
    enabled_.store(false, std::memory_order_release);
    timeout_ms_ = 8000;
    trace_path_.clear();
    sync_dir_.clear();
    deps_.clear();
    barriers_.clear();
    delays_.clear();
    faults_.clear();
    actions_.clear();
    crashes_.clear();
    point_hits_.clear();
    scoped_hits_.clear();
    action_hits_.clear();
    action_scoped_hits_.clear();
    barrier_arrived_.clear();
    barrier_released_.clear();
    cleared_.clear();
  }

  void load_from_env() {
    const char* cfg = std::getenv("OCTOSTRANGE_SYNC_CONFIG");
    const char* trace = std::getenv("OCTOSTRANGE_SYNC_TRACE");
    const char* sdir = std::getenv("OCTOSTRANGE_SYNC_DIR");
    if (trace && *trace) {
      trace_path_ = trace;
    }
    if (sdir && *sdir) {
      sync_dir_ = sdir;
      ::mkdir(sync_dir_.c_str(), 0755);
    }
    if (!cfg || !*cfg) {
      return;
    }
    std::ifstream in(cfg);
    if (!in.is_open()) {
      return;
    }
    std::string line;
    while (std::getline(in, line)) {
      auto hash = line.find('#');
      // Only treat '#' as a comment at start of line or after whitespace (preserve point#N).
      if (hash == 0 ||
          (hash != std::string::npos && (line[hash - 1] == ' ' || line[hash - 1] == '\t'))) {
        line = line.substr(0, hash);
      }
      std::istringstream iss(line);
      std::string cmd;
      if (!(iss >> cmd)) {
        continue;
      }
      if (cmd == "timeout_ms") {
        iss >> timeout_ms_;
      } else if (cmd == "dep") {
        std::string before, arrow, after;
        if (iss >> before >> arrow >> after && arrow == "->") {
          deps_.push_back({before, after});
        }
      } else if (cmd == "barrier") {
        std::string pt;
        int cnt = 0;
        if (iss >> pt >> cnt && cnt > 1) {
          barriers_[pt] = cnt;
        }
      } else if (cmd == "delay" || cmd == "delay_always") {
        std::string sel;
        int ms = 0;
        if (iss >> sel >> ms) {
          delays_.push_back({sel, ms, cmd == "delay", false});
        }
      } else if (cmd == "fail" || cmd == "fail_always") {
        std::string sel;
        int rc = 0;
        if (iss >> sel >> rc) {
          faults_.push_back({sel, rc, cmd == "fail", false});
        }
      } else if (cmd == "action") {
        std::string act, sel;
        if (iss >> act >> sel) {
          actions_.push_back({act, sel, false});
        }
      } else if (cmd == "crash") {
        std::string sel;
        if (iss >> sel) {
          crashes_.push_back({sel, false});
        }
      }
    }
    enabled_.store(true, std::memory_order_release);
  }

  static std::string json_escape(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (char c : s) {
      switch (c) {
        case '"':  out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default:   out.push_back(c); break;
      }
    }
    return out;
  }

  static std::string sanitize(std::string_view s) {
    std::string out;
    out.reserve(s.size());
    for (char c : s) {
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
          (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.') {
        out.push_back(c);
      } else {
        out.push_back('_');
      }
    }
    return out;
  }

  // Selector grammar: <point>[#<N>][@<key_substr>]
  static bool selector_matches(std::string_view sel,
                               std::string_view point,
                               std::string_view key,
                               int global_hit,
                               int key_hit) {
    std::string_view base = sel;
    std::string_view want_key;
    int want_n = 0;
    auto at_pos = base.find('@');
    if (at_pos != std::string_view::npos) {
      want_key = base.substr(at_pos + 1);
      base = base.substr(0, at_pos);
    }
    auto hash_pos = base.find('#');
    if (hash_pos != std::string_view::npos) {
      want_n = std::atoi(std::string(base.substr(hash_pos + 1)).c_str());
      base = base.substr(0, hash_pos);
    }
    if (base != point) {
      return false;
    }
    if (!want_key.empty() && key.find(want_key) == std::string_view::npos) {
      return false;
    }
    if (want_n > 0) {
      int effective = want_key.empty() ? global_hit : key_hit;
      if (effective != want_n) {
        return false;
      }
    }
    return true;
  }

  std::vector<std::string> record_hit(std::string_view point,
                                      std::string_view key,
                                      int& g_hit,
                                      int& k_hit) {
    std::string p(point);
    g_hit = ++point_hits_[p];
    k_hit = key.empty() ? g_hit : ++scoped_hits_[p + "@" + std::string(key)];
    std::vector<std::string> res;
    res.push_back(p);
    res.push_back(p + "#" + std::to_string(g_hit));
    if (!key.empty()) {
      std::string k(key);
      res.push_back(p + "@" + k);
      res.push_back(p + "#" + std::to_string(k_hit) + "@" + k);
    }
    for (const auto& d : deps_) {
      if (selector_matches(d.before, point, key, g_hit, k_hit)) {
        res.push_back(d.before);
      }
    }
    return res;
  }

  void mark_cleared(const std::vector<std::string>& names,
                    std::string_view point,
                    std::string_view key,
                    int g_hit,
                    int k_hit) {
    for (const auto& nm : names) {
      cleared_.insert(nm);
      if (!sync_dir_.empty()) {
        std::string f = sync_dir_ + "/sig_" + sanitize(nm);
        std::ofstream ofs(f);
        if (ofs.is_open()) {
          ofs << point << " " << key << "\n";
        }
      }
    }
    for (const auto& d : deps_) {
      if (selector_matches(d.before, point, key, g_hit, k_hit)) {
        log_event("signaled", point, key, g_hit, d.before + "->" + d.after);
      }
    }
  }

  bool is_cleared(const std::string& sel) const {
    if (cleared_.count(sel)) {
      return true;
    }
    if (!sync_dir_.empty()) {
      std::string f = sync_dir_ + "/sig_" + sanitize(sel);
      struct stat st {};
      if (::stat(f.c_str(), &st) == 0) {
        return true;
      }
    }
    return false;
  }

  void log_event(std::string_view action,
                 std::string_view point,
                 std::string_view key,
                 int hit_n,
                 std::string_view edge = {},
                 std::string_view waiting_for = {},
                 long long waited_ms = -1,
                 int rc = 0) {
    if (trace_path_.empty()) {
      return;
    }
    std::ofstream out(trace_path_, std::ios::app);
    if (!out.is_open()) {
      return;
    }
    out << "{\"pid\":" << ::getpid()
        << ",\"action\":\"" << json_escape(action) << "\""
        << ",\"point\":\"" << json_escape(point) << "\""
        << ",\"hit\":" << hit_n;
    if (!key.empty()) {
      out << ",\"key\":\"" << json_escape(key) << "\"";
    }
    if (!edge.empty()) {
      out << ",\"edge\":\"" << json_escape(edge) << "\"";
    }
    if (!waiting_for.empty()) {
      out << ",\"waiting_for\":\"" << json_escape(waiting_for) << "\"";
    }
    if (waited_ms >= 0) {
      out << ",\"waited_ms\":" << waited_ms;
    }
    if (rc != 0) {
      out << ",\"rc\":" << rc;
    }
    out << "}\n";
    out.flush();
  }

  std::atomic<bool> enabled_{false};
  int timeout_ms_ = 8000;
  std::string trace_path_;
  std::string sync_dir_;
  std::vector<SeastarDepRule> deps_;
  std::unordered_map<std::string, int> barriers_;
  std::vector<SeastarDelayRule> delays_;
  std::vector<SeastarFaultRule> faults_;
  std::vector<SeastarActionRule> actions_;
  std::vector<SeastarCrashRule> crashes_;
  std::unordered_map<std::string, int> point_hits_;
  std::unordered_map<std::string, int> scoped_hits_;
  std::unordered_map<std::string, int> action_hits_;
  std::unordered_map<std::string, int> action_scoped_hits_;
  std::unordered_map<std::string, int> barrier_arrived_;
  std::unordered_set<std::string> barrier_released_;
  std::unordered_set<std::string> cleared_;
};

} // namespace octostrange

#define OCTO_CR_SYNC(pt, key) \
  ::octostrange::SeastarSync::instance().hit((pt), (key))
#define OCTO_CR_INJECT(pt, key) \
  ::octostrange::SeastarSync::instance().hit_inject((pt), (key))
#define OCTO_CR_SIGNAL(pt, key) \
  ::octostrange::SeastarSync::instance().signal((pt), (key))
#define OCTO_CR_ACTION(act, pt, key) \
  ::octostrange::SeastarSync::instance().take_action((act), (pt), (key))
