# KV WAL 设计文档

## 1. 概述

KV WAL（Write-Ahead Logging）是针对 KV Store 的持久化优化机制，用于解决当前 10ms 周期写入可能导致的异常退出时数据丢失问题。

### 1.1 背景问题
- 当前 KV Store 使用 10ms 周期的 poller 进行数据写入
- 异常退出时可能导致最近一个周期内的数据丢失
- 需要保证数据写入的持久化和一致性

### 1.2 设计目标
- WAL 应该在数据写入前记录，保证可恢复性
- 支持批量写入减少 I/O 开销
- 实现定期检查点减少恢复时间
- 支持日志压缩（清除已刷盘的数据）
- 添加 WAL 状态监控

## 2. WAL 数据结构

### 2.1 WAL 条目头 (wal_entry_header)
```
+----------------+----------------+----------------+----------------+
|  magic (4B)    |  version (4B)  |  sequence (8B) |  timestamp (8B)|
+----------------+----------------+----------------+----------------+
|  op_type (1B)  |  key_size (4B) | value_size (4B)|  data_size (4B)|
+----------------+----------------+----------------+----------------+
|  crc32 (4B)    |  padding (4B)  |                                  |
+----------------+----------------+----------------------------------+
|                        key + value data                             |
+--------------------------------------------------------------------+
```
- 总大小：48 字节 + 数据大小
- magic：0x57414C57 ("WALW")
- version：1
- sequence：单调递增的序列号
- timestamp：时间戳（毫秒）
- op_type：操作类型（PUT/REMOVE/CHECKPOINT）
- crc32：数据校验

### 2.2 WAL 文件头 (wal_file_header)
```
+----------------+----------------+----------------+----------------+
|  magic (4B)    |  version (4B)  |  shard_id (4B) | created_time(8)|
+----------------+----------------+----------------+----------------+
| first_sequence | last_sequence  | checkpoint_seq | total_entries  |
|   (8B)         |   (8B)         |    (8B)        |    (8B)        |
+----------------+----------------+----------------+----------------+
|  entry_count   |  is_closed     |         padding (3976B)           |
|   (4B)         |    (4B)        |                                  |
+----------------+----------------+----------------------------------+
```
- 总大小：4096 字节（4KB 对齐）
- magic：0x57414C46 ("WALF")

### 2.3 WAL 文件尾 (wal_file_footer)
```
+----------------+----------------+----------------+----------------+
|  magic (4B)    |  version (4B)  | first_sequence (8B)              |
+----------------+----------------+----------------+----------------+
| last_sequence  | total_entries  |  crc32      |    padding      |
|   (8B)         |    (4B)        |    (4B)     |    (8B)         |
+----------------+----------------+----------------+----------------+
```
- 总大小：32 字节
- magic：0x57414C45 ("WALE")

## 3. 同步策略

WAL 支持四种同步策略，可在 `kv_wal_config` 中配置：

### 3.1 SYNC_IMMEDIATE
- 每个操作后立即同步
- 最高可靠性，最低性能
- 适用于对数据安全性要求极高的场景

### 3.2 SYNC_BATCH
- 批量同步，达到配置的 batch_size 后同步
- 平衡可靠性和性能（默认策略）
- 配置项：`batch_size`（默认 100）

### 3.3 SYNC_PERIODIC
- 每隔一段时间同步
- 配置项：`sync_interval_ms`（默认 10ms）

### 3.4 SYNC_OS
- 依赖操作系统页缓存
- 最高性能，可能丢失部分数据

## 4. 核心功能

### 4.1 日志写入
```cpp
// 单条写入
void append(op&& operation, uint64_t sequence, wal_op_complete cb_fn, void* arg);

// 批量写入
void append_batch(std::vector<op>&& operations, uint64_t start_sequence,
                 std::vector<wal_op_complete> cbs, std::vector<void*> args);
```

### 4.2 检查点机制
- 定期创建检查点，记录当前的序列号
- 检查点后的日志可以被安全清理
- 配置项：`checkpoint_interval`（默认 10000 次操作）

### 4.3 日志清理
- 调用 `trim()` 方法清理已刷盘的日志
- 只能清理检查点之后的数据
- 支持空间回收

### 4.4 崩溃恢复
```cpp
// 使用 WAL 进行恢复
void replay_with_wal(kvstore_rw_complete cb_fn, void* arg);
```

恢复流程：
1. 加载 Checkpoint 到内存表
2. 使用 WAL Loader 读取从检查点序列号之后的日志
3. 按序列号顺序重放所有操作

## 5. 与 kvstore 集成

### 5.1 集成方式
```cpp
// 在 kvstore 中添加 WAL
class kvstore {
    kv_wal wal;  // WAL 组件
    
public:
    void commit(kvstore_rw_complete cb_fn, void* arg) {
        if (_enable_wal) {
            // 使用 WAL 写入
            wal.append_batch(std::move(ops), sequence, ...);
            // 直接应用到内存
            for (auto& op : ops) apply_op(op.key, op.value);
        } else {
            // 原有逻辑
        }
    }
};
```

### 5.2 配置接口
```cpp
// 设置 WAL 配置
void set_wal_config(const kv_wal_config& config);

// 获取 WAL 配置
const kv_wal_config& get_wal_config() const;

// 获取 WAL 统计信息
const wal_stats& get_wal_stats() const;

// 启用/禁用 WAL
void enable_wal(bool enable);
```

## 6. 配置选项

```cpp
struct kv_wal_config {
    wal_sync_strategy sync_strategy{wal_sync_strategy::SYNC_BATCH};
    uint32_t batch_size{100};                  // 批量提交的最大操作数
    uint32_t sync_interval_ms{10};             // 同步间隔（毫秒）
    uint64_t max_log_size{64 * 1024 * 1024};  // 日志文件大小上限
    uint32_t checkpoint_interval{10000};       // 检查点间隔
    bool enable_compression{true};              // 是否开启日志压缩
};
```

## 7. 统计信息

```cpp
struct wal_stats {
    std::atomic<uint64_t> total_writes;           // 总写入次数
    std::atomic<uint64_t> total_syncs;            // 总同步次数
    std::atomic<uint64_t> total_checkpoints;      // 总检查点次数
    std::atomic<uint64_t> total_recovered_entries;// 恢复的条目数
    std::atomic<uint64_t> total_trimmed_bytes;    // 清理的字节数
    std::atomic<uint64_t> last_sync_sequence;     // 最后同步的序列号
    std::atomic<uint64_t> last_checkpoint_sequence;// 最后检查点序列号
};
```

## 8. 使用示例

### 8.1 初始化带 WAL 的 kvstore
```cpp
kv_wal_config config;
config.sync_strategy = wal_sync_strategy::SYNC_BATCH;
config.batch_size = 100;
config.sync_interval_ms = 10;
config.checkpoint_interval = 10000;

kvstore* kvs = /* 初始化 */;
kvs->set_wal_config(config);
kvs->init();
kvs->start();
```

### 8.2 恢复 kvstore
```cpp
load_kvstore(blob_id, checkpoint_blob_id, new_checkpoint_blob_id,
             bs, channel,
             [](void* arg, kvstore* kvs, int err) {
                 kvs->replay_with_wal([](void*, int err) {
                     // 恢复完成
                 }, nullptr);
             }, nullptr);
```

### 8.3 监控 WAL 状态
```cpp
const auto& stats = kvs->get_wal_stats();
SPD K_NOTICELOG("WAL stats: writes=%lu syncs=%lu checkpoints=%lu\n",
                stats.total_writes.load(),
                stats.total_syncs.load(),
                stats.total_checkpoints.load());
```

## 9. 文件列表

- `src/localstore/kv_wal.h` - WAL 头文件
- `src/localstore/kv_wal.cc` - WAL 实现
- `src/localstore/kv_store.h` - 修改集成 WAL

## 10. 后续优化

1. **日志压缩**：实现已刷盘数据的压缩
2. **多文件 WAL**：支持日志文件轮转
3. **异步预读取**：优化恢复性能的预读取
4. **性能监控**：添加详细的性能指标

---

作者：孙逸方

时间：2024/12