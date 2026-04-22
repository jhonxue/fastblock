/* Copyright (c) 2023-2024 ChinaUnicom
 * fastblock is licensed under Mulan PSL v2.
 * You can use this software according to the terms and conditions of the Mulan PSL v2.
 * You may obtain a copy of Mulan PSL v2 at:
 *          http://license.coscl.org.cn/MulanPSL2
 * THIS SOFTWARE IS PROVIDED ON AN "AS IS" BASIS, WITHOUT WARRANTIES OF ANY KIND,
 * EITHER EXPRESS OR IMPLIED, INCLUDING BUT NOT LIMITED TO NON-INFRINGEMENT,
 * MERCHANTABILITY OR FIT FOR A PARTICULAR PURPOSE.
 * See the Mulan PSL v2 for more details.
 */

#pragma once

#include "spdk_buffer.h"
#include "buffer_pool.h"
#include "types.h"
#include "rolling_blob.h"
#include "fastblock/utils/utils.h"
#include "fastblock/utils/crc32.h"

#include <spdk/env.h>
#include <spdk/util.h>
#include <spdk/log.h>
#include <spdk/blob.h>

#include <optional>
#include <string>
#include <vector>
#include <atomic>
#include <chrono>
#include <cstring>

/// WAL 同步策略
enum class wal_sync_strategy : uint32_t {
    SYNC_IMMEDIATE = 0,  // 每个操作后立即同步
    SYNC_BATCH = 1,      // 批量同步
    SYNC_PERIODIC = 2,   // 每隔一段时间同步
    SYNC_OS = 3          // OS 控制
};

/// WAL 配置结构
struct kv_wal_config {
    wal_sync_strategy sync_strategy{wal_sync_strategy::SYNC_BATCH};
    uint32_t batch_size{100};
    uint32_t sync_interval_ms{10};
    uint64_t max_log_size{64ULL * 1024 * 1024};  // 64MB (使用ULL避免整型溢出)
    uint32_t checkpoint_interval{10000};
    bool enable_compression{true};
};

/// WAL 操作类型
enum class wal_op_type : uint8_t {
    PUT = 0,
    REMOVE = 1,
    CHECKPOINT = 2
};

/// WAL 日志条目头
struct wal_entry_header {
    static constexpr uint32_t MAGIC = 0x57414C57;
    static constexpr uint32_t VERSION = 1;
    
    uint32_t magic{MAGIC};
    uint32_t version{VERSION};
    uint64_t sequence{0};
    uint64_t timestamp{0};
    wal_op_type op_type{wal_op_type::PUT};
    uint32_t key_size{0};
    uint32_t value_size{0};
    uint32_t data_size{0};
    uint32_t crc32{0};
    
    static constexpr size_t size() { return 48; }
    bool is_valid() const { return magic == MAGIC; }
    bool check_version() const { return version == VERSION; }
    uint32_t total_size() const { return size() + data_size; }
};

/// WAL 文件头
struct wal_file_header {
    static constexpr uint32_t MAGIC = 0x57414C46;
    static constexpr uint32_t VERSION = 1;
    static constexpr size_t HEADER_SIZE = 4096;
    
    uint32_t magic{MAGIC};
    uint32_t version{VERSION};
    uint32_t shard_id{0};
    uint64_t created_time{0};
    uint64_t first_sequence{0};
    uint64_t last_sequence{0};
    uint64_t checkpoint_sequence{0};
    uint64_t total_entries{0};
    uint32_t entry_count{0};
    uint32_t is_closed{0};
    char padding[HEADER_SIZE - 48]{0};
    
    bool is_valid() const { return magic == MAGIC; }
};

/// WAL 文件尾
struct wal_file_footer {
    static constexpr uint32_t MAGIC = 0x57414C45;
    static constexpr uint32_t VERSION = 1;
    
    uint32_t magic{MAGIC};
    uint32_t version{VERSION};
    uint64_t first_sequence{0};
    uint64_t last_sequence{0};
    uint32_t total_entries{0};
    uint32_t crc32{0};
    
    static constexpr size_t size() { return 32; }
    bool is_valid() const { return magic == MAGIC; }
};

/// WAL 统计信息
struct wal_stats {
    std::atomic<uint64_t> total_writes{0};
    std::atomic<uint64_t> total_syncs{0};
    std::atomic<uint64_t> total_checkpoints{0};
    std::atomic<uint64_t> total_recovered_entries{0};
    std::atomic<uint64_t> total_trimmed_bytes{0};
    std::atomic<uint64_t> last_sync_sequence{0};
    std::atomic<uint64_t> last_checkpoint_sequence{0};
};

class kv_wal;
class kv_wal_loader;

using wal_op_complete = std::function<void(void*, int)>;
using wal_flush_complete = std::function<void(void*, int)>;

struct wal_write_ctx {
    kv_wal* wal;
    std::vector<char> data;
    uint64_t sequence;
    wal_op_complete cb_fn;
    void* arg;
};

struct wal_flush_ctx {
    kv_wal* wal;
    buffer_list bl;
    uint64_t start_sequence;
    uint32_t entry_count;
    bool is_checkpoint;
    std::vector<wal_op_complete> cbs;
    std::vector<void*> args;
    wal_flush_complete cb_fn;
    void* arg;
};

/// WAL 修剪上下文
struct wal_trim_ctx {
    kv_wal* wal;
    uint64_t sequence;
    uint64_t length;
    wal_op_complete cb_fn;
    void* arg;
};

class kv_wal {
public:
    kv_wal(uint32_t shard_id);
    ~kv_wal();

public:
    void init(rolling_blob* rblob);
    void start();
    void stop(wal_op_complete cb_fn, void* arg);
    
    void append(op&& operation, uint64_t sequence, wal_op_complete cb_fn, void* arg);
    void append_batch(std::vector<op>&& operations, uint64_t start_sequence,
                     std::vector<wal_op_complete> cbs, std::vector<void*> args);
    
    void flush(wal_flush_complete cb_fn, void* arg);
    void checkpoint(wal_op_complete cb_fn, void* arg);
    void trim(uint64_t sequence, wal_op_complete cb_fn, void* arg);
    
    uint64_t next_sequence() { return ++_sequence; }
    uint64_t current_sequence() const { return _sequence; }
    uint64_t last_sync_sequence() const { return _stats.last_sync_sequence.load(); }
    uint64_t checkpoint_sequence() const { return _checkpoint_sequence; }
    
    const kv_wal_config& config() const { return _config; }
    void set_config(const kv_wal_config& config);
    const wal_stats& stats() const { return _stats; }
    void update_sync_strategy(wal_sync_strategy strategy);
    
    /// 设置检查点序列号
    void set_checkpoint_sequence(uint64_t seq) { _checkpoint_sequence = seq; }
    
    /// 从检查点blob获取并设置检查点序列号
    void set_checkpoint_sequence_from_blob(spdk_blob_id blob_id);
    
    /// 设置当前序列号（用于恢复后）
    void set_sequence(uint64_t seq) { _sequence.store(seq); }
    
    bool need_flush() const;
    bool need_checkpoint() const;
    std::string get_state() const;

public:
    static int poll(void* arg);
    int do_poll();
    static int sync_poll(void* arg) { return ((kv_wal*)arg)->do_sync(); }
    int do_sync();
    
    void do_flush(wal_flush_ctx* ctx);
    void do_checkpoint(wal_flush_ctx* ctx);
    
    static void write_done(void* arg, rblob_rw_result result, int rberrno);
    static void flush_done(void* arg, int rberrno);
    static void checkpoint_done(void* arg, int rberrno);
    static void trim_done(void* arg, int rberrno);

private:
    void serialize_entry(const op& operation, uint64_t sequence, char* buf, size_t buf_size, uint32_t& out_size);
    uint32_t calculate_crc32(const char* data, size_t size);
    void prepare_write_buffer();
    void update_sequence_tracking(uint64_t sequence, uint32_t size);
    void clean_sequence_tracking(uint64_t sequence);
    uint64_t calculate_log_size() const;

private:
    uint32_t _shard_id;
    rolling_blob* _rblob;
    kv_wal_config _config;
    std::atomic<uint64_t> _sequence{0};
    uint64_t _checkpoint_sequence{0};
    spdk_buffer _write_buf;
    std::atomic<uint32_t> _pending_count{0};
    std::atomic<uint64_t> _pending_size{0};
    std::chrono::steady_clock::time_point _last_flush_time;
    
    struct sequence_info {
        uint64_t sequence;  // 添加 sequence 字段用于 trim 查找
        uint64_t pos;
        uint32_t size;
    };
    std::vector<sequence_info> _sequence_tracking;
    std::mutex _tracking_mutex;
    
    wal_stats _stats;
    struct spdk_poller* _flush_poller{nullptr};
    struct spdk_poller* _sync_poller{nullptr};
    std::atomic<bool> _running{false};
    std::atomic<bool> _flushing{false};
    bool _stopping{false};
    uint64_t _flushed_sequence{0};
    std::mutex _write_mutex;
    
    /// 待处理的 flush 回调队列
    std::vector<std::pair<wal_flush_complete, void*>> _flush_callbacks;
};

class kv_wal_loader {
public:
    kv_wal_loader(rolling_blob* rblob);
    ~kv_wal_loader();

public:
    void recover(uint64_t checkpoint_sequence, wal_op_complete cb_fn, void* arg);
    void read_entry(wal_op_complete cb_fn, void* arg);
    const std::vector<op>& get_recovered_ops() const { return _recovered_ops; }
    uint64_t last_recovered_sequence() const { return _last_recovered_sequence; }
    uint64_t recovered_checkpoint_sequence() const { return _recovered_checkpoint_sequence; }

private:
    bool parse_entry(char* data, size_t size, op& out_operation, uint64_t& out_sequence);
    static void read_done(void* arg, rblob_rw_result result, int rberrno);
    bool check_entry_validity(const wal_entry_header* header, const char* data);

private:
    rolling_blob* _rblob;
    spdk_buffer _read_buf;
    uint64_t _pos;
    uint64_t _end;
    uint64_t _checkpoint_sequence;
    uint64_t _last_recovered_sequence{0};
    uint64_t _recovered_checkpoint_sequence{0};
    std::vector<op> _recovered_ops;
};