// OctoStrange deterministic SyncPoint latch & fault-injection header for Ceph RGW.
//
// Zero external dependencies (standard C++17/20 only) and zero rgw.yaml.in edits:
// drop this header into a Ceph worktree (e.g. src/rgw/octostrange_sync_point.h),
// #include it in the 1-2 .cc files under test, and control schedules at runtime via:
//
//   OCTOSTRANGE_SYNC_CONFIG=/path/to/sync.plan
//   OCTOSTRANGE_SYNC_TRACE=/path/to/witness.jsonl
//
// Plan file format (one directive per line, '#' comments ignored):
//   timeout_ms <ms>                         # default wait timeout (default: 5000)
//   dep <before_selector> -> <after_selector>
//   barrier <point> <count>
//   fail <selector> <negative_errno>
//   crash <selector>                        # simulate SIGKILL/OOM (_exit(137)) at selector
//
// Optional cross-process synchronization:
//   OCTOSTRANGE_SYNC_DIR=/path/to/dir       # if set, cleared selectors are mirrored as
//                                           # files so deps work across processes (e.g.
//                                           # radosgw-admin <-> radosgw).
//
// Selector syntax:
//   <point>                  matches every hit of <point>
//   <point>#<N>              matches the N-th global hit (1-based)
//   <point>@<key>            matches every hit whose key equals <key>
//   <point>#<N>@<key>        matches the N-th hit (1-based) for <key>
//
// Example:
//   timeout_ms 5000
//   dep rgw_olh_after_set -> rgw_write_meta_before_head#1
//   fail rgw_index_complete#1 -110

#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <functional>
#include <mutex>
#include <sstream>
#include <string>
#include <string_view>
#include <sys/stat.h>
#include <thread>
#include <unistd.h>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#if defined(__has_include)
#if __has_include(<boost/asio/steady_timer.hpp>) && __has_include(<boost/system/error_code.hpp>)
#include <boost/asio/steady_timer.hpp>
#include <boost/system/error_code.hpp>
#define OCTOSTRANGE_HAS_BOOST_ASIO 1
#endif
#endif

namespace octostrange {

struct DepEdge {
  std::string before;
  std::string after;
};

struct FaultRule {
  std::string selector;
  int rc = 0;
  bool once = true;
  bool fired = false;
};

struct CrashRule {
  std::string selector;
  bool fired = false;
};

class SyncPoint {
 public:
  static SyncPoint& instance() {
    static SyncPoint inst;
    return inst;
  }

  // Reload configuration from environment variables (primarily for tests).
  void reload_from_env() {
    std::lock_guard<std::mutex> lk(mu_);
    reset_locked();
    load_from_env_locked();
  }

  bool enabled() const {
    return enabled_.load(std::memory_order_acquire);
  }

  // Synchronous hit: parks on condition_variable if an incoming dep/barrier applies.
  // Returns 0 normally, or a configured negative errno if a `fail` rule matches.
  int hit(std::string_view point, std::string_view key = {}) {
    if (!enabled()) {
      return 0;
    }
    return hit_impl(point, key, nullptr);
  }

  // Coroutine-friendly hit: invokes `yield_slice_fn(ms)` while waiting so a
  // Boost.Asio / RGW optional_yield coroutine yields its thread back to the
  // io_context instead of stalling worker threads.
  template <typename YieldFn>
  int hit_with_yield(std::string_view point, std::string_view key, YieldFn&& yield_slice_fn) {
    if (!enabled()) {
      return 0;
    }
    std::function<void(int)> fn = std::forward<YieldFn>(yield_slice_fn);
    return hit_impl(point, key, &fn);
  }

 private:
  SyncPoint() {
    std::lock_guard<std::mutex> lk(mu_);
    load_from_env_locked();
  }

  void reset_locked() {
    enabled_.store(false, std::memory_order_release);
    timeout_ms_ = 5000;
    deps_.clear();
    barriers_.clear();
    barrier_arrived_.clear();
    faults_.clear();
    crashes_.clear();
    point_hits_.clear();
    scoped_hits_.clear();
    cleared_.clear();
    trace_path_.clear();
    sync_dir_.clear();
  }

  static std::string trim(std::string_view sv) {
    size_t a = 0;
    while (a < sv.size() && (sv[a] == ' ' || sv[a] == '\t' || sv[a] == '\r' || sv[a] == '\n')) {
      ++a;
    }
    size_t b = sv.size();
    while (b > a && (sv[b - 1] == ' ' || sv[b - 1] == '\t' || sv[b - 1] == '\r' || sv[b - 1] == '\n')) {
      --b;
    }
    return std::string(sv.substr(a, b - a));
  }

  void load_from_env_locked() {
    const char* cfg = std::getenv("OCTOSTRANGE_SYNC_CONFIG");
    const char* trace = std::getenv("OCTOSTRANGE_SYNC_TRACE");
    const char* sdir = std::getenv("OCTOSTRANGE_SYNC_DIR");
    if (trace && *trace) {
      trace_path_ = trace;
    }
    if (sdir && *sdir) {
      sync_dir_ = sdir;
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
      // Strip '#' comments only at start of line or after whitespace, keeping `point#1` intact.
      for (size_t pos = line.find('#'); pos != std::string::npos; pos = line.find('#', pos + 1)) {
        if (pos == 0 || line[pos - 1] == ' ' || line[pos - 1] == '\t') {
          line = line.substr(0, pos);
          break;
        }
      }
      line = trim(line);
      if (line.empty()) {
        continue;
      }
      std::istringstream iss(line);
      std::string kw;
      iss >> kw;
      if (kw == "timeout_ms") {
        int ms = 5000;
        if (iss >> ms && ms > 0) {
          timeout_ms_ = ms;
        }
      } else if (kw == "dep") {
        std::string before, arrow, after;
        if (iss >> before >> arrow >> after && arrow == "->") {
          deps_.push_back(DepEdge{before, after});
        }
      } else if (kw == "barrier") {
        std::string pt;
        int count = 2;
        if (iss >> pt >> count && count > 0) {
          barriers_[pt] = count;
        }
      } else if (kw == "fail" || kw == "fail_always") {
        std::string sel;
        int rc = -5;
        if (iss >> sel >> rc) {
          faults_.push_back(FaultRule{sel, rc, kw == "fail", false});
        }
      } else if (kw == "crash") {
        std::string sel;
        if (iss >> sel) {
          crashes_.push_back(CrashRule{sel, false});
        }
      }
    }
    enabled_.store(true, std::memory_order_release);
  }

  static std::string sanitize_selector(std::string_view sel) {
    std::string out;
    out.reserve(sel.size() * 2);
    static const char hex[] = "0123456789abcdef";
    for (unsigned char c : sel) {
      if ((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
          (c >= '0' && c <= '9') || c == '_' || c == '-' || c == '.') {
        out.push_back(static_cast<char>(c));
      } else {
        out.push_back('%');
        out.push_back(hex[(c >> 4) & 0xf]);
        out.push_back(hex[c & 0xf]);
      }
    }
    return out;
  }

  bool is_cleared_locked(const std::string& sel) const {
    if (cleared_.count(sel) > 0) {
      return true;
    }
    if (!sync_dir_.empty()) {
      std::string p = sync_dir_ + "/" + sanitize_selector(sel) + ".cleared";
      struct stat st;
      return ::stat(p.c_str(), &st) == 0;
    }
    return false;
  }

  void publish_cleared_locked(const std::string& sel) {
    cleared_.insert(sel);
    if (!sync_dir_.empty()) {
      std::string base = sync_dir_ + "/" + sanitize_selector(sel);
      std::string tmp = base + ".tmp." + std::to_string(::getpid());
      std::string fin = base + ".cleared";
      std::ofstream out(tmp, std::ios::out | std::ios::trunc);
      if (out.is_open()) {
        out << "1\n";
        out.close();
        ::rename(tmp.c_str(), fin.c_str());
      }
    }
  }

  static std::string json_escape(std::string_view s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (char c : s) {
      switch (c) {
        case '"': out += "\\\""; break;
        case '\\': out += "\\\\"; break;
        case '\n': out += "\\n"; break;
        case '\r': out += "\\r"; break;
        case '\t': out += "\\t"; break;
        default: out += c; break;
      }
    }
    return out;
  }

  static int64_t now_ms() {
    using namespace std::chrono;
    return duration_cast<milliseconds>(steady_clock::now().time_since_epoch()).count();
  }

  static std::string tid_str() {
    std::ostringstream oss;
    oss << std::this_thread::get_id();
    return oss.str();
  }

  void log_event_locked(std::string_view action,
                        std::string_view point,
                        std::string_view key,
                        int hit_num,
                        std::string_view edge = {},
                        std::string_view waiting_for = {},
                        int64_t waited_ms = 0,
                        int rc = 0) {
    if (trace_path_.empty()) {
      return;
    }
    std::ofstream out(trace_path_, std::ios::out | std::ios::app);
    if (!out.is_open()) {
      return;
    }
    out << "{\"ts_ms\":" << now_ms()
        << ",\"tid\":\"" << json_escape(tid_str()) << "\""
        << ",\"action\":\"" << json_escape(action) << "\""
        << ",\"point\":\"" << json_escape(point) << "\""
        << ",\"hit\":" << hit_num;
    if (!key.empty()) {
      out << ",\"key\":\"" << json_escape(key) << "\"";
    }
    if (!edge.empty()) {
      out << ",\"edge\":\"" << json_escape(edge) << "\"";
    }
    if (!waiting_for.empty()) {
      out << ",\"waiting_for\":\"" << json_escape(waiting_for) << "\"";
    }
    if (waited_ms > 0) {
      out << ",\"waited_ms\":" << waited_ms;
    }
    if (rc != 0) {
      out << ",\"rc\":" << rc;
    }
    out << "}\n";
    out.flush();
  }

  static std::vector<std::string> build_selectors(std::string_view point,
                                                  std::string_view key,
                                                  int global_hit,
                                                  int key_hit) {
    std::string p(point);
    std::vector<std::string> sels;
    sels.reserve(4);
    sels.push_back(p);
    sels.push_back(p + "#" + std::to_string(global_hit));
    if (!key.empty()) {
      std::string k(key);
      sels.push_back(p + "@" + k);
      sels.push_back(p + "#" + std::to_string(key_hit) + "@" + k);
    }
    return sels;
  }

  static bool matches_any(const std::string& selector, const std::vector<std::string>& sels) {
    for (const auto& s : sels) {
      if (s == selector) {
        return true;
      }
    }
    return false;
  }

  int hit_impl(std::string_view point,
               std::string_view key,
               const std::function<void(int)>* yield_slice_fn) {
    std::unique_lock<std::mutex> lk(mu_);
    std::string p(point);
    int g_hit = ++point_hits_[p];
    int k_hit = 0;
    if (!key.empty()) {
      k_hit = ++scoped_hits_[p + "@" + std::string(key)];
    }
    auto sels = build_selectors(point, key, g_hit, k_hit);
    log_event_locked("entered", point, key, g_hit);

    // 1. Wait for all dependency edges whose `after` selector matches this hit.
    for (size_t i = 0; i < deps_.size(); ++i) {
      if (!matches_any(deps_[i].after, sels)) {
        continue;
      }
      const std::string before = deps_[i].before;
      const std::string edge = before + "->" + deps_[i].after;
      if (is_cleared_locked(before)) {
        log_event_locked("resumed", point, key, g_hit, edge, before, 0);
        continue;
      }
      log_event_locked("parked", point, key, g_hit, edge, before);
      const auto t0 = std::chrono::steady_clock::now();
      const auto deadline = t0 + std::chrono::milliseconds(timeout_ms_);
      bool ok = false;
      if (yield_slice_fn != nullptr) {
        while (!is_cleared_locked(before) && std::chrono::steady_clock::now() < deadline) {
          lk.unlock();
          (*yield_slice_fn)(2);
          lk.lock();
        }
        ok = is_cleared_locked(before);
      } else if (!sync_dir_.empty()) {
        while (!is_cleared_locked(before) && std::chrono::steady_clock::now() < deadline) {
          auto step = std::min(deadline, std::chrono::steady_clock::now() + std::chrono::milliseconds(5));
          cv_.wait_until(lk, step, [&] { return is_cleared_locked(before); });
        }
        ok = is_cleared_locked(before);
      } else {
        ok = cv_.wait_until(lk, deadline, [&] { return is_cleared_locked(before); });
      }
      const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                              std::chrono::steady_clock::now() - t0)
                              .count();
      if (ok) {
        log_event_locked("resumed", point, key, g_hit, edge, before, waited);
      } else {
        log_event_locked("timeout", point, key, g_hit, edge, before, waited);
      }
    }

    // 2. Check rendezvous barriers matching `point`.
    auto bit = barriers_.find(p);
    if (bit != barriers_.end()) {
      const int target = bit->second;
      int arrived = ++barrier_arrived_[p];
      const std::string edge = "barrier:" + p + ":" + std::to_string(target);
      if (arrived >= target) {
        log_event_locked("signaled", point, key, g_hit, edge);
        cv_.notify_all();
        log_event_locked("resumed", point, key, g_hit, edge);
      } else {
        log_event_locked("parked", point, key, g_hit, edge, edge);
        const auto t0 = std::chrono::steady_clock::now();
        const auto deadline = t0 + std::chrono::milliseconds(timeout_ms_);
        bool ok = false;
        if (yield_slice_fn != nullptr) {
          while (barrier_arrived_[p] < target && std::chrono::steady_clock::now() < deadline) {
            lk.unlock();
            (*yield_slice_fn)(2);
            lk.lock();
          }
          ok = (barrier_arrived_[p] >= target);
        } else {
          ok = cv_.wait_until(lk, deadline, [&] { return barrier_arrived_[p] >= target; });
        }
        const auto waited = std::chrono::duration_cast<std::chrono::milliseconds>(
                                std::chrono::steady_clock::now() - t0)
                                .count();
        log_event_locked(ok ? "resumed" : "timeout", point, key, g_hit, edge, edge, waited);
      }
    }

    // 3. Mark all matching selectors as cleared and notify any threads parked on them.
    for (const auto& s : sels) {
      cleared_.insert(s);
    }
    bool is_signal_src = false;
    for (const auto& d : deps_) {
      if (matches_any(d.before, sels)) {
        is_signal_src = true;
        publish_cleared_locked(d.before);
        log_event_locked("signaled", point, key, g_hit, d.before + "->" + d.after);
      }
    }
    if (is_signal_src) {
      cv_.notify_all();
    }

    // 4. Evaluate crash-injection rules matching this hit (simulates SIGKILL / OOM-kill).
    for (auto& c : crashes_) {
      if (c.fired) {
        continue;
      }
      if (matches_any(c.selector, sels)) {
        c.fired = true;
        log_event_locked("crashed", point, key, g_hit, c.selector, {}, 0, 137);
        lk.unlock();
        ::_exit(137);
      }
    }

    // 5. Evaluate fault-injection rules matching this hit.
    int injected_rc = 0;
    for (auto& f : faults_) {
      if (f.once && f.fired) {
        continue;
      }
      if (matches_any(f.selector, sels)) {
        f.fired = true;
        injected_rc = f.rc;
        log_event_locked("injected_err", point, key, g_hit, f.selector, {}, 0, injected_rc);
        break;
      }
    }
    return injected_rc;
  }

  std::atomic<bool> enabled_{false};
  std::mutex mu_;
  std::condition_variable cv_;
  int timeout_ms_ = 5000;
  std::vector<DepEdge> deps_;
  std::unordered_map<std::string, int> barriers_;
  std::unordered_map<std::string, int> barrier_arrived_;
  std::vector<FaultRule> faults_;
  std::vector<CrashRule> crashes_;
  std::unordered_map<std::string, int> point_hits_;
  std::unordered_map<std::string, int> scoped_hits_;
  std::unordered_set<std::string> cleared_;
  std::string trace_path_;
  std::string sync_dir_;
};

// Optional Boost.Asio / Ceph optional_yield bridge.
// When included inside Ceph RGW code that has `optional_yield y`, wrap it via:
//   OCTO_SYNC_POINT_YIELD("rgw_write_meta_before_head", key, y);
template <typename OptionalYield>
inline int hit_optional_yield(std::string_view point, std::string_view key, OptionalYield y) {
  auto& sp = SyncPoint::instance();
  if (!sp.enabled()) {
    return 0;
  }
#ifdef OCTOSTRANGE_HAS_BOOST_ASIO
  if (!y) {
    return sp.hit(point, key);
  }
  return sp.hit_with_yield(point, key, [&y](int ms) {
    auto yield = y.get_yield_context();
    boost::asio::steady_timer timer{yield.get_executor(), std::chrono::milliseconds(ms)};
    boost::system::error_code ec;
    timer.async_wait(yield[ec]);
  });
#else
  (void)y;
  return sp.hit(point, key);
#endif
}

}  // namespace octostrange

#define OCTO_SYNC_POINT(name, key) \
  ((void)::octostrange::SyncPoint::instance().hit((name), (key)))

#define OCTO_SYNC_INJECT(name, key) \
  (::octostrange::SyncPoint::instance().hit((name), (key)))

#define OCTO_SYNC_POINT_YIELD(name, key, y) \
  ((void)::octostrange::hit_optional_yield((name), (key), (y)))

#define OCTO_SYNC_INJECT_YIELD(name, key, y) \
  (::octostrange::hit_optional_yield((name), (key), (y)))
