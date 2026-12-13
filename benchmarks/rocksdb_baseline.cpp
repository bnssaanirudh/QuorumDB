// Standalone C++17 RocksDB baseline adapter under matched per-write sync=true durability.
// Compiled separately (`g++ -O3 -std=c++17 benchmarks/rocksdb_baseline.cpp -lrocksdb`)
// so the QuorumDB core engine remains 100% original safe Rust.

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <algorithm>
#include <chrono>
#include <cmath>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <iomanip>
#include <iostream>
#include <sstream>
#include <string>
#include <vector>

namespace fs = std::filesystem;

struct SplitMix64 {
    uint64_t s;
    explicit SplitMix64(uint64_t seed) : s(seed + 0x9E3779B97F4A7C15ULL) {}
    uint64_t next() {
        s += 0x9E3779B97F4A7C15ULL;
        uint64_t z = s;
        z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
        z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
        return z ^ (z >> 31);
    }
};

static std::string make_key(size_t i) {
    std::ostringstream oss;
    oss << "k:" << std::setw(16) << std::setfill('0') << i;
    return oss.str();
}

static std::string make_val(size_t seed, size_t len) {
    std::string v(len, '\0');
    for (size_t i = 0; i < len; ++i) {
        v[i] = static_cast<char>((seed + i) % 251);
    }
    return v;
}

static uint64_t pct(const std::vector<uint64_t>& sorted, double p) {
    if (sorted.empty()) return 0;
    size_t idx = static_cast<size_t>((p / 100.0) * static_cast<double>(sorted.size() - 1));
    return sorted[std::min(idx, sorted.size() - 1)];
}

static uint64_t dir_bytes(const fs::path& dir) {
    uint64_t sum = 0;
    for (auto& p : fs::directory_iterator(dir)) {
        if (p.is_regular_file()) sum += p.file_size();
    }
    return sum;
}

static uint64_t proc_io_write_bytes() {
    std::ifstream in("/proc/self/io");
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("write_bytes:", 0) == 0) {
            return std::stoull(line.substr(12));
        }
    }
    return 0;
}

static uint64_t proc_cpu_ticks() {
    std::ifstream in("/proc/self/stat");
    std::string line;
    std::getline(in, line);
    size_t rparen = line.rfind(')');
    if (rparen == std::string::npos || rparen + 2 >= line.size()) return 0;
    std::istringstream iss(line.substr(rparen + 2));
    std::string tok;
    std::vector<std::string> fields;
    while (iss >> tok) fields.push_back(tok);
    if (fields.size() <= 12) return 0;
    return std::stoull(fields[11]) + std::stoull(fields[12]);
}

static uint64_t peak_rss_kib() {
    std::ifstream in("/proc/self/status");
    std::string line;
    while (std::getline(in, line)) {
        if (line.rfind("VmHWM:", 0) == 0) {
            std::istringstream iss(line.substr(6));
            uint64_t v = 0;
            iss >> v;
            return v;
        }
    }
    return 0;
}

static size_t sample_key_idx(const std::string& dist, size_t records, SplitMix64& rng) {
    size_t n = std::max<size_t>(1, records);
    if (dist == "skewed") {
        size_t hot = std::max<size_t>(1, n / 5);
        return ((rng.next() % 100) < 80) ? (rng.next() % hot) : (rng.next() % n);
    }
    if (dist == "zipfian") {
        double u = static_cast<double>(rng.next() >> 11) / static_cast<double>(1ULL << 53);
        size_t mapped = static_cast<size_t>(std::pow(static_cast<double>(n) + 1.0, u) - 1.0);
        return std::min(mapped, n - 1);
    }
    return rng.next() % n;
}

int main(int argc, char** argv) {
    if (argc < 7) {
        std::cerr << "usage: rocksdb_baseline <dir> <records> <ops> <val_bytes> <mix> <dist> [seed] [sync=1|0] [warmup_ops=500]\n";
        return 2;
    }
    fs::path work_dir = argv[1];
    size_t records = std::stoull(argv[2]);
    size_t ops = std::stoull(argv[3]);
    size_t val_bytes = std::stoull(argv[4]);
    std::string mix = argv[5];
    std::string dist = argv[6];
    uint64_t seed = (argc >= 8) ? std::stoull(argv[7]) : 42;
    bool sync_every = (argc >= 9) ? (std::string(argv[8]) != "0") : true;
    size_t warmup_ops = (argc >= 10) ? std::stoull(argv[9]) : 500;

    std::error_code ec;
    fs::remove_all(work_dir, ec);
    fs::create_directories(work_dir);

    rocksdb::Options opts;
    opts.create_if_missing = true;
    rocksdb::DB* raw_db = nullptr;
    auto st = rocksdb::DB::Open(opts, work_dir.string(), &raw_db);
    if (!st.ok()) {
        std::cerr << "open failed: " << st.ToString() << "\n";
        return 1;
    }
    std::unique_ptr<rocksdb::DB> db(raw_db);
    rocksdb::WriteOptions wo;
    wo.sync = sync_every;
    rocksdb::ReadOptions ro;

    if (mix != "write_only" && mix != "sequential_writes") {
        for (size_t i = 0; i < records; ++i) {
            auto s = db->Put(wo, make_key(i), make_val(i, val_bytes));
            if (!s.ok()) return 1;
        }
        db->Flush(rocksdb::FlushOptions());
    }

    SplitMix64 rng(seed);
    for (size_t w = 0; w < warmup_ops; ++w) {
        size_t kidx = (mix == "sequential_writes") ? w : sample_key_idx(dist, records, rng);
        std::string k = "w:" + make_key(kidx).substr(2);
        if (mix == "sequential_writes" || mix == "write_only" || mix == "rw50_50") {
            auto s = db->Put(wo, k, make_val(w, val_bytes));
            if (!s.ok()) return 1;
        } else {
            std::string val;
            db->Get(ro, k, &val);
        }
    }

    std::vector<uint64_t> lat_us;
    lat_us.reserve(ops);
    size_t reads = 0, writes = 0, scans = 0;
    uint64_t logical_written = 0;
    uint64_t io_before = proc_io_write_bytes();
    uint64_t cpu_before = proc_cpu_ticks();
    auto t0 = std::chrono::steady_clock::now();

    for (size_t i = 0; i < ops; ++i) {
        size_t kidx = (mix == "sequential_writes") ? i : sample_key_idx(dist, records, rng);
        std::string k = make_key(kidx);
        int op_kind = 1; // read
        if (mix == "sequential_writes" || mix == "write_only") op_kind = 0;
        else if (mix == "rw80_20") op_kind = ((rng.next() % 100) < 20) ? 0 : 1;
        else if (mix == "rw50_50") op_kind = ((rng.next() % 100) < 50) ? 0 : 1;
        else if (mix == "range_scan") op_kind = 2;

        std::string payload = (op_kind == 0) ? make_val(i, val_bytes) : std::string();
        auto op0 = std::chrono::steady_clock::now();
        if (op_kind == 0) {
            auto s = db->Put(wo, k, payload);
            if (!s.ok()) return 1;
            logical_written += k.size() + payload.size();
            ++writes;
        } else if (op_kind == 1) {
            std::string val;
            auto s = db->Get(ro, k, &val);
            if (!s.ok() && !s.IsNotFound()) return 1;
            ++reads;
        } else {
            std::unique_ptr<rocksdb::Iterator> it(db->NewIterator(ro));
            size_t cnt = 0;
            for (it->Seek(k); it->Valid() && cnt < 32; it->Next(), ++cnt) {}
            ++scans;
        }
        auto op1 = std::chrono::steady_clock::now();
        lat_us.push_back(std::chrono::duration_cast<std::chrono::microseconds>(op1 - op0).count());
    }

    auto t1 = std::chrono::steady_clock::now();
    uint64_t cpu_after = proc_cpu_ticks();
    uint64_t io_after = proc_io_write_bytes();
    double elapsed_s = std::chrono::duration<double>(t1 - t0).count();
    db->Flush(rocksdb::FlushOptions());
    uint64_t disk = dir_bytes(work_dir);
    db.reset();
    fs::remove_all(work_dir, ec);

    std::sort(lat_us.begin(), lat_us.end());
    double ops_s = static_cast<double>(ops) / std::max(elapsed_s, 1e-9);
    uint64_t os_written = (io_after >= io_before) ? (io_after - io_before) : 0;
    double wamp_os = (logical_written > 0) ? (static_cast<double>(os_written) / static_cast<double>(logical_written)) : 0.0;
    uint64_t cpu_ms = (cpu_after >= cpu_before) ? (cpu_after - cpu_before) * 10 : 0;
    double cpu_pct = (static_cast<double>(cpu_ms) / (std::max(elapsed_s, 1e-9) * 1000.0)) * 100.0;

    std::cout << "{\"engine\":\"rocksdb_9_11_" << (sync_every ? "sync_true" : "sync_false") << "\""
              << ",\"records\":" << records
              << ",\"ops\":" << ops
              << ",\"val_bytes\":" << val_bytes
              << ",\"mix\":\"" << mix << "\""
              << ",\"dist\":\"" << dist << "\""
              << ",\"sync\":" << (sync_every ? "true" : "false")
              << ",\"reads\":" << reads
              << ",\"writes\":" << writes
              << ",\"scans\":" << scans
              << ",\"ops_per_sec\":" << std::fixed << std::setprecision(2) << ops_s
              << ",\"p50_us\":" << pct(lat_us, 50.0)
              << ",\"p95_us\":" << pct(lat_us, 95.0)
              << ",\"p99_us\":" << pct(lat_us, 99.0)
              << ",\"p99_9_us\":" << pct(lat_us, 99.9)
              << ",\"os_write_bytes\":" << os_written
              << ",\"write_amplification_os\":" << std::setprecision(3) << wamp_os
              << ",\"cpu_time_ms\":" << cpu_ms
              << ",\"cpu_util_pct\":" << std::setprecision(2) << cpu_pct
              << ",\"peak_rss_kib\":" << peak_rss_kib()
              << ",\"disk_bytes\":" << disk << "}\n";
    return 0;
}
