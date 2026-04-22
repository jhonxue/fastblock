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

#include "kv_wal.h"
#include "blob_manager.h"
#include "utils/units.h"

kv_wal::kv_wal(uint32_t shard_id)
    : _shard_id(shard_id)
    , _rblob(nullptr)
    , _checkpoint_sequence(0)
    , _pending_count(0)
    , _pending_size(0)
{
    uint32_t lcore = spdk_env_get_current_core();
    uint32_t sockid = spdk_env_get_socket_id(lcore);
    char* wbuf = (char*)spdk_malloc(4_MB, 0x1000, NULL, sockid, SPDK_MALLOC_DMA);
    _write_buf = spdk_buffer(wbuf, 4_MB);
    
    _last_flush_time = std::chrono::steady_clock::now();
    SPDK_INFOLOG(kvlog, "kv_wal created for shard %u\n", _shard_id);
}

kv_wal::~kv_wal() {
    if (_flush_poller) {
        spdk_poller_unregister(&_flush_poller);
    }
    if (_sync_poller) {
        spdk_poller_unregister(&_sync_poller);
    }
    spdk_free(_write_buf.get_buf());
}

void kv_wal::init(rolling_blob* rblob) {
    _rblob = rblob;
    SPDK_INFOLOG(kvlog, "kv_wal initialized for shard %u\n", _shard_id);
}

void kv_wal::start() {
    if (_running) {
        return;
    }
    
    _running = true;
    
    auto poll_interval_us = 1000;  // 1ms
    if (_config.sync_strategy == wal_sync_strategy::SYNC_BATCH) {
        poll_interval_us = 1000;  // 1ms
    } else if (_config.sync_strategy == wal_sync_strategy::SYNC_PERIODIC) {
        poll_interval_us = _config.sync_interval_ms * 1000;
    }
    
    _flush_poller = SPDK_POLLER_REGISTER(poll, this, poll_interval_us);
    
    if (_config.sync_strategy == wal_sync_strategy::SYNC_PERIODIC) {
        _sync_poller = SPDK_POLLER_REGISTER(sync_poll, this, _config.sync_interval_ms * 1000);
    }
    
    SPDK_INFOLOG(kvlog, "kv_wal started for shard %u, poll_interval: %dus\n", _shard_id, poll_interval_us);
}

void kv_wal::stop(wal_op_complete cb_fn, void* arg) {
    SPDK_INFOLOG(kvlog, "kv_wal stopping for shard %u\n", _shard_id);
    _stopping = true;
    _running = false;
    
    if (_flush_poller) {
        spdk_poller_unregister(&_flush_poller);
        _flush_poller = nullptr;
    }
    if (_sync_poller) {
        spdk_poller_unregister(&_sync_poller);
        _sync_poller = nullptr;
    }
    
    if (_pending_count.load() > 0) {
        auto flush_ctx = new wal_flush_ctx();
        flush_ctx->wal = this;
        flush_ctx->start_sequence = _flushed_sequence + 1;
        flush_ctx->entry_count = _pending_count.load();
        flush_ctx->is_checkpoint = false;
        flush_ctx->cb_fn = [cb_fn, arg](void*, int err) {
            cb_fn(arg, err);
        };
        flush_ctx->arg = nullptr;
        do_flush(flush_ctx);
    } else {
        cb_fn(arg, 0);
    }
}

void kv_wal::append(op&& operation, uint64_t sequence, wal_op_complete cb_fn, void* arg) {
    std::lock_guard<std::mutex> lock(_write_mutex);
    
    uint32_t entry_size = 0;
    serialize_entry(operation, sequence, _write_buf.get_append(), _write_buf.remain(), entry_size);
    
    if (entry_size == 0) {
        SPDK_ERRLOG("kv_wal append failed: buffer overflow\n");
        if (cb_fn) cb_fn(arg, -ENOSPC);
        return;
    }
    
    _write_buf.inc(entry_size);
    _pending_count++;
    _pending_size += entry_size;
    
    update_sequence_tracking(sequence, entry_size);
    
    _stats.total_writes++;
    
    if (_config.sync_strategy == wal_sync_strategy::SYNC_IMMEDIATE) {
        flush([cb_fn, arg](void*, int err) {
            if (cb_fn) cb_fn(arg, err);
        }, nullptr);
    } else {
        if (cb_fn) cb_fn(arg, 0);
    }
}

void kv_wal::append_batch(std::vector<op>&& operations, uint64_t start_sequence,
                          std::vector<wal_op_complete> cbs, std::vector<void*> args) {
    std::lock_guard<std::mutex> lock(_write_mutex);
    
    uint64_t seq = start_sequence;
    uint32_t total_size = 0;
    
    for (size_t i = 0; i < operations.size(); i++) {
        uint32_t entry_size = 0;
        char* buf = _write_buf.get_append() + total_size;
        size_t remain = _write_buf.remain() - total_size;
        
        serialize_entry(operations[i], seq, buf, remain, entry_size);
        if (entry_size == 0) {
            SPDK_WARNLOG("kv_wal batch append, buffer full at index %zu\n", i);
            break;
        }
        
        update_sequence_tracking(seq, entry_size);
        total_size += entry_size;
        seq++;
        _pending_count++;
        _stats.total_writes++;
    }
    
    _pending_size += total_size;
    _write_buf.inc(total_size);
    
    if (_config.sync_strategy == wal_sync_strategy::SYNC_IMMEDIATE) {
        flush([](void*, int err) {}, nullptr);
    }
    
    for (size_t i = 0; i < cbs.size() && i < args.size(); i++) {
        if (cbs[i]) cbs[i](args[i], 0);
    }
}

void kv_wal::flush(wal_flush_complete cb_fn, void* arg) {
    if (_flushing.load()) {
        SPDK_DEBUGLOG(kvlog, "kv_wal already flushing, queuing callback\n");
        _flush_callbacks.push_back({cb_fn, arg});
        return;
    }
    
    if (_pending_count.load() == 0 || _write_buf.used() == 0) {
        if (cb_fn) cb_fn(arg, 0);
        return;
    }
    
    auto ctx = new wal_flush_ctx();
    ctx->wal = this;
    ctx->start_sequence = _flushed_sequence + 1;
    ctx->entry_count = _pending_count.load();
    ctx->is_checkpoint = false;
    ctx->cb_fn = cb_fn;
    ctx->arg = arg;
    ctx->bl = make_buffer_list(SPDK_ALIGN_CEIL(_write_buf.used(), 4096) / 4096);
    
    auto buf = spdk_buffer(ctx->bl);
    memcpy(buf.get_buf(), _write_buf.get_buf(), _write_buf.used());
    buf.set_used(SPDK_ALIGN_CEIL(_write_buf.used(), 4096));
    
    _flushing = true;
    do_flush(ctx);
}

void kv_wal::do_flush(wal_flush_ctx* ctx) {
    SPDK_DEBUGLOG(kvlog, "kv_wal flush: start_seq=%lu, entry_count=%u\n", 
                  ctx->start_sequence, ctx->entry_count);
    
    _rblob->append(ctx->bl, [](void* arg, rblob_rw_result result, int err) {
        auto ctx = (wal_flush_ctx*)arg;
        write_done(arg, result, err);
    }, ctx);
}

void kv_wal::write_done(void* arg, rblob_rw_result result, int rberrno) {
    auto ctx = (wal_flush_ctx*)arg;
    
    if (rberrno) {
        SPDK_ERRLOG("kv_wal write failed: %s\n", spdk_strerror(rberrno));
        ctx->wal->_flushing = false;
        if (ctx->cb_fn) ctx->cb_fn(ctx->arg, rberrno);
        delete ctx;
        return;
    }
    
    ctx->wal->_flush_callbacks.push_back({ctx->cb_fn, ctx->arg});
    
    for (auto& [cb, arg] : ctx->wal->_flush_callbacks) {
        if (cb) cb(arg, 0);
    }
    ctx->wal->_flush_callbacks.clear();
    
    ctx->wal->_pending_count = 0;
    ctx->wal->_pending_size = 0;
    ctx->wal->_write_buf.reset();
    ctx->wal->_flushing = false;
    ctx->wal->_flushed_sequence = ctx->start_sequence + ctx->entry_count - 1;
    ctx->wal->_stats.total_syncs++;
    ctx->wal->_stats.last_sync_sequence = ctx->wal->_flushed_sequence;
    ctx->wal->_last_flush_time = std::chrono::steady_clock::now();
    
    free_buffer_list(ctx->bl);
    delete ctx;
    
    SPDK_DEBUGLOG(kvlog, "kv_wal flush done: up to sequence %lu\n", ctx->wal->_flushed_sequence);
}

void kv_wal::flush_done(void* arg, int rberrno) {
    auto ctx = (wal_flush_ctx*)arg;
    if (rberrno) {
        SPDK_ERRLOG("kv_wal flush callback failed: %s\n", spdk_strerror(rberrno));
    }
    
    for (size_t i = 0; i < ctx->cbs.size() && i < ctx->args.size(); i++) {
        if (ctx->cbs[i]) ctx->cbs[i](ctx->args[i], rberrno);
    }
    
    ctx->wal->_flushing = false;
    if (ctx->cb_fn) ctx->cb_fn(ctx->arg, rberrno);
    
    free_buffer_list(ctx->bl);
    delete ctx;
}

void kv_wal::checkpoint(wal_op_complete cb_fn, void* arg) {
    auto ctx = new wal_flush_ctx();
    ctx->wal = this;
    ctx->is_checkpoint = true;
    ctx->cb_fn = [cb_fn, arg](void*, int err) {
        if (cb_fn) cb_fn(arg, err);
    };
    ctx->arg = nullptr;
    
    do_checkpoint(ctx);
}

void kv_wal::do_checkpoint(wal_flush_ctx* ctx) {
    SPDK_DEBUGLOG(kvlog, "kv_wal checkpoint: current sequence=%lu\n", _sequence.load());
    
    _checkpoint_sequence = _sequence.load();
    _stats.last_checkpoint_sequence = _checkpoint_sequence;
    _stats.total_checkpoints++;
    
    clean_sequence_tracking(_checkpoint_sequence);
    
    if (ctx->cb_fn) ctx->cb_fn(ctx->arg, 0);
    delete ctx;
}

void kv_wal::checkpoint_done(void* arg, int rberrno) {
    auto ctx = (wal_flush_ctx*)arg;
    if (rberrno) {
        SPDK_ERRLOG("kv_wal checkpoint failed: %s\n", spdk_strerror(rberrno));
    }
    if (ctx->cb_fn) ctx->cb_fn(ctx->arg, rberrno);
    delete ctx;
}

void kv_wal::trim(uint64_t sequence, wal_op_complete cb_fn, void* arg) {
    if (sequence <= _checkpoint_sequence) {
        SPDK_DEBUGLOG(kvlog, "kv_wal trim: sequence %lu <= checkpoint %lu, nothing to trim\n",
                     sequence, _checkpoint_sequence);
        if (cb_fn) cb_fn(arg, 0);
        return;
    }
    
    std::lock_guard<std::mutex> lock(_tracking_mutex);
    
    auto ctx = new wal_trim_ctx();
    ctx->wal = this;
    ctx->sequence = sequence;
    ctx->cb_fn = cb_fn;
    ctx->arg = arg;
    
    uint64_t trim_pos = 0;
    for (const auto& info : _sequence_tracking) {
        if (info.sequence == sequence) {
            trim_pos = info.pos + info.size;
            ctx->length = trim_pos - _rblob->back_pos();
            break;
        }
    }
    
    if (ctx->length == 0) {
        if (cb_fn) cb_fn(arg, 0);
        delete ctx;
        return;
    }
    
    SPDK_DEBUGLOG(kvlog, "kv_wal trim: length=%lu bytes\n", ctx->length);
    
    _stats.total_trimmed_bytes += ctx->length;
    _rblob->trim_back(ctx->length, trim_done, ctx);
}

void kv_wal::trim_done(void* arg, int rberrno) {
    auto ctx = (wal_trim_ctx*)arg;
    if (rberrno) {
        SPDK_ERRLOG("kv_wal trim failed: %s\n", spdk_strerror(rberrno));
    }
    if (ctx->cb_fn) ctx->cb_fn(ctx->arg, rberrno);
    delete ctx;
}

int kv_wal::poll(void* arg) {
    return ((kv_wal*)arg)->do_poll();
}

int kv_wal::do_poll() {
    if (!_running || _stopping) return SPDK_POLLER_IDLE;
    
    if (_config.sync_strategy == wal_sync_strategy::SYNC_BATCH) {
        if (need_flush()) {
            flush([](void*, int err) {}, nullptr);
            return SPDK_POLLER_BUSY;
        }
    }
    
    if (need_checkpoint()) {
        checkpoint([](void*, int err) {}, nullptr);
        return SPDK_POLLER_BUSY;
    }
    
    return SPDK_POLLER_IDLE;
}

int kv_wal::do_sync() {
    if (!_running || _stopping) return SPDK_POLLER_IDLE;
    
    if (_pending_count.load() > 0) {
        flush([](void*, int err) {}, nullptr);
        return SPDK_POLLER_BUSY;
    }
    
    return SPDK_POLLER_IDLE;
}

void kv_wal::serialize_entry(const op& operation, uint64_t sequence, char* buf, size_t buf_size, uint32_t& out_size) {
    wal_entry_header header;
    header.sequence = sequence;
    header.timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    
    size_t data_size = 0;
    
    data_size += sizeof(uint32_t) + operation.key.size();
    if (operation.value) {
        data_size += sizeof(uint32_t) + operation.value->size();
    } else {
        data_size += sizeof(uint32_t);  // 空值标记
    }
    
    size_t total_size = wal_entry_header::size() + data_size;
    if (total_size > buf_size) {
        out_size = 0;
        return;
    }
    
    header.data_size = data_size;
    header.key_size = operation.key.size();
    header.value_size = operation.value ? operation.value->size() : 0;
    header.op_type = operation.value ? wal_op_type::PUT : wal_op_type::REMOVE;
    
    memcpy(buf, &header, sizeof(header));
    char* data_ptr = buf + wal_entry_header::size();
    
    // 写入 key
    encode_fixed32(data_ptr, operation.key.size());
    memcpy(data_ptr + sizeof(uint32_t), operation.key.data(), operation.key.size());
    data_ptr += sizeof(uint32_t) + operation.key.size();
    
    // 写入 value
    if (operation.value) {
        encode_fixed32(data_ptr, operation.value->size());
        memcpy(data_ptr + sizeof(uint32_t), operation.value->data(), operation.value->size());
    } else {
        encode_fixed32(data_ptr, 0);
    }
    
    // 计算并写入 CRC32
    uint32_t crc = calculate_crc32(buf, wal_entry_header::size() + data_size);
    encode_fixed32(buf + offsetof(wal_entry_header, crc32), crc);
    
    out_size = total_size;
}

uint32_t kv_wal::calculate_crc32(const char* data, size_t size) {
    return utils::crc32(0, data, size);
}

bool kv_wal::need_flush() const {
    if (_pending_count.load() == 0) return false;
    
    switch (_config.sync_strategy) {
        case wal_sync_strategy::SYNC_IMMEDIATE:
            return true;
        case wal_sync_strategy::SYNC_BATCH:
            return _pending_count.load() >= _config.batch_size;
        case wal_sync_strategy::SYNC_PERIODIC: {
            auto now = std::chrono::steady_clock::now();
            auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(
                now - _last_flush_time).count();
            return elapsed >= _config.sync_interval_ms;
        }
        case wal_sync_strategy::SYNC_OS:
            return _pending_count.load() >= _config.batch_size * 2;
        default:
            return false;
    }
}

bool kv_wal::need_checkpoint() const {
    if (_checkpoint_sequence == 0) {
        return _sequence.load() >= _config.checkpoint_interval;
    }
    return (_sequence.load() - _checkpoint_sequence) >= _config.checkpoint_interval;
}

void kv_wal::set_config(const kv_wal_config& config) {
    _config = config;
    
    if (_running) {
        SPDK_NOTICELOG("kv_wal config updated\n");
    }
}

void kv_wal::update_sync_strategy(wal_sync_strategy strategy) {
    _config.sync_strategy = strategy;
    
    if (_sync_poller) {
        spdk_poller_unregister(&_sync_poller);
        _sync_poller = nullptr;
    }
    
    if (_running && strategy == wal_sync_strategy::SYNC_PERIODIC) {
        _sync_poller = SPDK_POLLER_REGISTER(sync_poll, this, _config.sync_interval_ms * 1000);
    }
}

void kv_wal::update_sequence_tracking(uint64_t sequence, uint32_t size) {
    std::lock_guard<std::mutex> lock(_tracking_mutex);
    
    if (_sequence_tracking.size() > 10000) {
        clean_sequence_tracking(_checkpoint_sequence);
    }
    
    sequence_info info;
    info.sequence = sequence;  // 修复: 添加 sequence 字段赋值
    info.pos = _rblob->front_pos();
    info.size = size;
    
    _sequence_tracking.push_back(info);
}

void kv_wal::clean_sequence_tracking(uint64_t sequence) {
    std::lock_guard<std::mutex> lock(_tracking_mutex);
    
    // 修复: 只删除 sequence 小于指定值的条目，保留检查点之后的数据
    auto it = _sequence_tracking.begin();
    while (it != _sequence_tracking.end()) {
        if (it->sequence < sequence) {
            it = _sequence_tracking.erase(it);
        } else {
            ++it;
        }
    }
}

std::string kv_wal::get_state() const {
    std::stringstream ss;
    ss << "kv_wal state for shard " << _shard_id << ": "
       << "sequence=" << _sequence.load() << ", "
       << "flushed=" << _flushed_sequence << ", "
       << "checkpoint=" << _checkpoint_sequence << ", "
       << "pending=" << _pending_count.load() << ", "
       << "running=" << _running.load();
    return ss.str();
}

// ============ kv_wal_loader ============

kv_wal_loader::kv_wal_loader(rolling_blob* rblob)
    : _rblob(rblob), _pos(0), _end(0), _checkpoint_sequence(0) {
    _pos = rblob->back_pos();
    _end = rblob->front_pos();
}

kv_wal_loader::~kv_wal_loader() {}

void kv_wal_loader::recover(uint64_t checkpoint_sequence, wal_op_complete cb_fn, void* arg) {
    _checkpoint_sequence = checkpoint_sequence;
    _recovered_ops.clear();
    _last_recovered_sequence = 0;
    _recovered_checkpoint_sequence = checkpoint_sequence;
    
    read_entry(cb_fn, arg);
}

void kv_wal_loader::read_entry(wal_op_complete cb_fn, void* arg) {
    if (_pos >= _end) {
        SPDK_INFOLOG(kvlog, "kv_wal_loader: recovery complete, %zu entries recovered\n", 
                     _recovered_ops.size());
        if (cb_fn) cb_fn(arg, 0);
        return;
    }
    
    auto ctx = new wal_load_ctx();
    ctx->loader = this;
    ctx->cb_fn = cb_fn;
    ctx->arg = arg;
    ctx->pos = _pos;
    ctx->bl = make_buffer_list(1);
    ctx->read_buf = _read_buf;
    
    uint64_t read_size = std::min((uint64_t)4096, _end - _pos);
    
    _rblob->read(_pos, read_size, ctx->bl, read_done, ctx, true);
}

void kv_wal_loader::read_done(void* arg, rblob_rw_result result, int rberrno) {
    auto ctx = (wal_load_ctx*)arg;
    
    if (rberrno) {
        SPDK_ERRLOG("kv_wal_loader read failed: %s\n", spdk_strerror(rberrno));
        if (ctx->cb_fn) ctx->cb_fn(ctx->arg, rberrno);
        delete ctx;
        return;
    }
    
    char* data = ctx->bl.front().get_buf();
    size_t size = result.len;
    
    if (size < wal_entry_header::size()) {
        SPDK_DEBUGLOG(kvlog, "kv_wal_loader: partial header, reached end\n");
        free_buffer_list(ctx->bl);
        if (ctx->cb_fn) ctx->cb_fn(ctx->arg, 0);
        delete ctx;
        return;
    }
    
    auto header = (wal_entry_header*)data;
    
    if (!header->is_valid() || !check_entry_validity(header, data)) {
        SPDK_DEBUGLOG(kvlog, "kv_wal_loader: invalid entry at pos %lu, recovery done\n", ctx->pos);
        free_buffer_list(ctx->bl);
        if (ctx->cb_fn) ctx->cb_fn(ctx->arg, 0);
        delete ctx;
        return;
    }
    
    op operation;
    uint64_t sequence = 0;
    
    if (parse_entry(data, size, operation, sequence)) {
        if (sequence > _checkpoint_sequence) {
            _recovered_ops.push_back(std::move(operation));
            _last_recovered_sequence = sequence;
        }
    }
    
    _pos += header->total_size();
    free_buffer_list(ctx->bl);
    
    read_entry(ctx->cb_fn, ctx->arg);
}

bool kv_wal_loader::parse_entry(char* data, size_t size, op& out_operation, uint64_t& out_sequence) {
    if (size < wal_entry_header::size()) {
        return false;
    }
    
    auto header = (wal_entry_header*)data;
    out_sequence = header->sequence;
    
    if (header->data_size + wal_entry_header::size() > size) {
        return false;
    }
    
    char* key_data = data + wal_entry_header::size();
    uint32_t key_size = decode_fixed32(key_data);
    
    out_operation.key = std::string(key_data + sizeof(uint32_t), key_size);
    
    char* value_data = key_data + sizeof(uint32_t) + key_size;
    uint32_t value_size = decode_fixed32(value_data);
    
    if (value_size > 0) {
        out_operation.value = std::string(value_data + sizeof(uint32_t), value_size);
    } else {
        out_operation.value = std::nullopt;
    }
    
    return true;
}

bool kv_wal_loader::check_entry_validity(const wal_entry_header* header, const char* data) {
    if (!header->is_valid()) {
        SPDK_DEBUGLOG(kvlog, "invalid WAL entry magic\n");
        return false;
    }
    
    if (!header->check_version()) {
        SPDK_DEBUGLOG(kvlog, "invalid WAL entry version\n");
        return false;
    }
    
    uint32_t calc_crc = utils::crc32(0, data, wal_entry_header::size() + header->data_size);
    if (calc_crc != header->crc32) {
        SPDK_DEBUGLOG(kvlog, "WAL entry CRC mismatch: calc=%u, stored=%u\n", calc_crc, header->crc32);
        return false;
    }
    
    return true;
}