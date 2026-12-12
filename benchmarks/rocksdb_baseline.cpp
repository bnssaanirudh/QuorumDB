// Standalone C++17 RocksDB baseline adapter under matched per-write sync=true durability.
// Compiled separately (`g++ -O3 -std=c++17 benchmarks/rocksdb_baseline.cpp -lrocksdb`)
// so the QuorumDB core engine remains 100% original safe Rust.

#include <rocksdb/db.h>
#include <rocksdb/options.h>
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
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

int main(int argc, char** argv) {
    if (argc < 7) {
        std::cerr << "usage: rocksdb_baseline <dir> <records> <ops> <val_bytes> <mix> <dist> [seed]\n";
        return 2;
    }
    fs::path work_dir = argv[1];
    size_t records = std::stoull(argv[2]);
    size_t ops = std::stoull(argv[3]);
    size_t val_bytes = std::stoull(argv[4]);
    std::string mix = argv[5];
    std::string dist = argv[6];
    uint64_t seed = (argc >= 8) ? std::stoull(argv[7]) : 42;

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
    wo.sync = true;
    rocksdb::ReadOptions ro;

    if (mix != "write_only") {
        for (size_t i = 0; i < records; ++i) {
            auto s = db->Put(wo, make_key(i), make_val(i, val_bytes));
            if (!s.ok()) return 1;
        }
        db->Flush(rocksdb::FlushOptions());
    }

    SplitMix64 rng(seed);
    std::vector<uint64_t> lat_us;
    lat_us.reserve(ops);
    size_t reads = 0, writes = 0;
    auto t0 = std::chrono::steady_clock::now();

    for (size_t i = 0; i < ops; ++i) {
        size_t kidx = 0;
        if (dist == "skewed") {
            size_t hot = std::max<size_t>(1, records / 5);
            kidx = ((rng.next() % 100) < 80) ? (rng.next() % hot) : (rng.next() % std::max<size_t>(1, records));
        } else {
            kidx = rng.next() % std::max<size_t>(1, records);
        }
        std::string k = make_key(kidx);
        bool is_write = (mix == "write_only") ||
                        (mix == "rw80_20" && (rng.next() % 100) < 20) ||
                        (mix == "rw50_50" && (rng.next() % 100) < 50);

        auto op0 = std::chrono::steady_clock::now();
        if (is_write) {
            auto s = db->Put(wo, k, make_val(i, val_bytes));
            if (!s.ok()) return 1;
            ++writes;
        } else {
            std::string val;
            auto s = db->Get(ro, k, &val);
            if (!s.ok() && !s.IsNotFound()) return 1;
            ++reads;
        }
        auto op1 = std::chrono::steady_clock::now();
        lat_us.push_back(std::chrono::duration_cast<std::chrono::microseconds>(op1 - op0).count());
    }

    auto t1 = std::chrono::steady_clock::now();
    double elapsed_s = std::chrono::duration<double>(t1 - t0).count();
    db->Flush(rocksdb::FlushOptions());
    uint64_t disk = dir_bytes(work_dir);
    db.reset();
    fs::remove_all(work_dir, ec);

    std::sort(lat_us.begin(), lat_us.end());
    double ops_s = static_cast<double>(ops) / std::max(elapsed_s, 1e-9);
    std::cout << "{\"engine\":\"rocksdb_9_11_sync_true\""
              << ",\"records\":" << records
              << ",\"ops\":" << ops
              << ",\"val_bytes\":" << val_bytes
              << ",\"mix\":\"" << mix << "\""
              << ",\"dist\":\"" << dist << "\""
              << ",\"reads\":" << reads
              << ",\"writes\":" << writes
              << ",\"ops_per_sec\":" << std::fixed << std::setprecision(2) << ops_s
              << ",\"p50_us\":" << pct(lat_us, 50.0)
              << ",\"p95_us\":" << pct(lat_us, 95.0)
              << ",\"p99_us\":" << pct(lat_us, 99.0)
              << ",\"disk_bytes\":" << disk << "}\n";
    return 0;
}
