osd日志配置
# 背景
因为fastblock-osd是一个spdk app，这两个进程的日志都是将不同等级的日志写到rsyslog，当前版本中，我们使用systemctl重定向日志文件。
# systemctl service的配置
```
StandardOutput=append:/var/log/fastblock/osd%i.log
StandardError=append:/var/log/fastblock/osd%i.log
```
通过在fastblock-osd@.service中添加以下配置，可重定向日志文件。

# 配置osd和vhost进程的日志等级
因为这两个进程都是spdk app，意味着可以通过spdk/scripts/rpc.py来配置日志等级，其中:
```
spdk/scripts/rpc.py -s /var/tmp/fastblock-osd-3.sock log_set_level "INFO"
spdk/scripts/rpc.py -s /var/tmp/fastblock-osd-3.sock log_set_flags all
```
前者是将日志等级设置为INFO，后者则是打开了所有日志模块的开关。
因为日志等级会影响性能，所以在测试开发的时候可以适当提高日志等级，而需要进行性能测试的时候则降低日志等级。

# Raft Log Header 配置

## 概述

Raft Log Header 优化用于减少写放大，提升存储效率。详细设计请参考 [raft_log_header_optimization.md](./raft_log_header_optimization.md)。

## Header 大小选项

| 版本 | 大小 | 用途 |
|------|------|------|
| V1   | 4KB  | 默认向后兼容 |
| V2   | 512B | 通用优化（推荐） |
| V2   | 256B | 紧凑模式 |
| V2   | 128B | 最小模式 |

## 配置示例

```cpp
#include "localstore/disk_log.h"

// 使用推荐的 512B Header
log_header_config config = log_header_config::v2_512b();

// 创建 disk_log 时指定配置
disk_log* dlog = new disk_log(rblob, config);

// 在线调整 Header 大小
bool success = dlog->adjust_header_size(log_header_config::size_256b);

// 估算空间节省
uint64_t saving = dlog->estimate_space_saving(log_header_config::size_256b);
```

## 空间节省

假设每秒写入 100 个 4KB 的 log entries：

| 从 4KB 切换到 | 每个条目节省 | 每秒节省 | 每小时节省 | 每天节省 |
|-------------|-------------|---------|-----------|---------|
| 512B        | 3.5KB       | 350KB   | 1.26GB    | 30.24GB |
| 256B        | 3.75KB      | 375KB   | 1.35GB    | 32.4GB  |
| 128B        | 3.875KB     | 387.5KB | 1.38GB    | 33.1GB  |

## 注意事项

1. **向后兼容**：V2 格式支持从 V1 (4KB) 格式的数据自动读取
2. **性能影响**：较小的 Header 可以减少写放大，提升小 I/O 场景性能
3. **监控**：调整后请监控存储使用量和性能变化
4. **迁移**：新配置仅影响新写入的数据，已存在的数据保持原有格式

# Entry Cache 优化配置

## 概述

Entry Cache 是 Raft 日志条目的内存缓存，用于减少磁盘 I/O 操作。优化的 Entry Cache 实现了以下特性：

- **LRU/LFU 混合淘汰策略**：结合最近最少使用和最不经常使用的优点
- **热数据/温数据分层**：热度高的条目保留在热数据层，减少访问延迟
- **智能预取**：提前加载可能需要的数据，减少缓存未命中
- **可配置容量**：支持动态调整缓存大小

## 默认配置值

| 参数 | 默认值 | 说明 |
|------|--------|------|
| `max_size` | 2000 | 最大缓存条目数（原500，增大4倍） |
| `hot_size` | 800 | 热数据层大小 |
| `warm_size` | 1200 | 温数据层大小 |
| `prefetch_batch` | 32 | 预取批次大小 |
| `hot_threshold` | 3 | 成为热数据的访问次数阈值 |
| `lru_weight` | 0.6 | LRU 在混合策略中的权重 |

## 配置示例

### C++ 代码配置

```cpp
#include "raft/raft_cache.h"

// 创建自定义配置的 Entry Cache
entry_cache_config config;
config.max_size = 4000;              // 增大到 4000 条目
config.hot_size = 1600;              // 热数据层
config.warm_size = 2400;             // 温数据层
config.prefetch_batch = 64;           // 预取 64 条
config.hot_threshold = 5;             // 访问 5 次成为热数据
config.enable_prefetch = true;       // 启用预取
config.enable_tiered_cache = true;   // 启用分层缓存

// 创建带配置的 raft_log
disk_log* dlog = new disk_log(rblob);
std::shared_ptr<raft_log> raft_log_ptr = std::make_shared<raft_log>(dlog, config);
```

### 动态调整

```cpp
// 调整缓存大小
raft_log_ptr->resize_entry_cache(3000);

// 启用/禁用预取
raft_log_ptr->set_prefetch_enabled(true);

// 启用/禁用分层缓存
raft_log_ptr->set_tiered_cache_enabled(true);
```

## 缓存统计分析

### 获取缓存统计

```cpp
// 获取缓存统计信息
const entry_cache_stats& stats = raft_log_ptr->get_cache_stats();

// 缓存命中率
double hit_rate = stats.get_hit_rate();          // e.g., 0.85 (85%)
double prefetch_hit_rate = stats.get_prefetch_hit_rate();

// 详细统计
uint64_t hits = stats.hits;                       // 命中次数
uint64_t misses = stats.misses;                   // 未命中次数
uint64_t evictions = stats.evictions;              // 淘汰次数
uint64_t prefetch_requests = stats.prefetch_requests;  // 预取请求次数
uint64_t hot_to_warm = stats.hot_to_warm_moves;   // 热->温 移动次数
uint64_t warm_to_hot = stats.warm_to_hot_moves;   // 温->热 移动次数

// 重置统计
raft_log_ptr->reset_cache_stats();
```

### 获取缓存使用信息

```cpp
// 获取内存使用估算
size_t memory_bytes = raft_log_ptr->get_cache_memory_usage();
// memory_bytes 约为: 条目数 * (8KB + 元数据大小)

// 获取分层信息
std::string tier_info = raft_log_ptr->get_cache_tier_info();
// 输出示例:
// Hot tier: 150 / 800
// Warm tier: 850 / 1200
// Total: 1000 / 2000

// 从 entry_cache 直接获取
uint32_t hot_count = entry_cache.get_hot_count();
uint32_t warm_count = entry_cache.get_warm_count();
```

## 配置调优建议

### 高写入负载场景
```cpp
config.max_size = 4000;              // 增大缓存容量
config.prefetch_batch = 64;          // 增大预取批次
config.hot_threshold = 2;            // 快速进入热数据层
```

### 高读取负载场景
```cpp
config.max_size = 5000;              // 进一步增大缓存
config.enable_tiered_cache = true;   // 确保分层缓存启用
config.hot_threshold = 5;            // 提高热数据门槛
```

### 内存受限制场景
```cpp
config.max_size = 1000;              // 减小缓存容量
config.prefetch_batch = 16;          // 减小预取批次
config.enable_tiered_cache = false;   // 禁用分层缓存减少开销
```

## 淘汰算法说明

### LFU 分数计算
```cpp
// LFU 组件: 访问次数越少，越容易被淘汰
lfu_score = 100.0 / (1.0 + access_count)
```

### 淘汰优先级
1. **优先淘汰温数据层**：访问频率低的条目
2. **其次淘汰热数据层**：当温数据层为空时
3. **最后使用 LRU**：禁用混合策略时

## 性能监控建议

1. **监控命中率**：目标 > 80%
2. **监控预取命中率**：目标 > 60%
3. **监控淘汰次数**：过高说明缓存容量不足
4. **监控分层移动**：频繁移动说明配置不当

## 代码集成

在 Raft Server 中，Entry Cache 可通过以下方式访问：

```cpp
#include "raft/raft.h"

// 获取 Entry Cache 引用
entry_cache& cache = raft_server->raft_get_log()->get_entry_cache();

// 使用优化后的接口
cache.add(entry, complete);
auto ret = cache.get(index);  // 自动更新访问统计
```