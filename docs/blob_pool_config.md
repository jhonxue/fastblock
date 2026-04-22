# Blob Pool 预分配优化配置说明

## 概述

Fastblock 项目使用 SPDK Blobstore 作为底层存储。为了减少运行时动态分配 Blob 带来的延迟和不确定性，我们实现了 Blob Pool 预分配优化机制。

## 功能特性

1. **预分配池机制**: 预先分配并复用空闲 Blob，减少分配延迟
2. **可配置参数**: 支持通过配置文件自定义预分配策略
3. **异步补充**: 后台线程自动补充空闲池
4. **监控指标**: 提供详细的统计信息用于性能分析
5. **按需增长和收缩**: 支持动态调整池大小

## 配置参数

在 OSD 配置文件中添加以下参数（全部可选，使用默认值即可）：

```json
{
    "blob_pool_init_blob_num": 64,
    "blob_pool_min_free_blob_num": 32,
    "blob_pool_max_blob_num": 128,
    "blob_pool_alloc_batch_size": 16,
    "blob_pool_blob_clusters": 4,
    "blob_pool_poller_period_us": 5000,
    "blob_pool_async_refill_enabled": true
}
```

### 参数说明

| 参数名 | 默认值 | 说明 |
|--------|--------|------|
| `blob_pool_init_blob_num` | 64 | 初始预分配的 Blob 数量。系统启动时预先创建的空闲 Blob 数量。 |
| `blob_pool_min_free_blob_num` | 32 | 最小空闲 Blob 阈值。当空闲 Blob 数量低于此值时，后台线程会自动补充。 |
| `blob_pool_max_blob_num` | 128 | 最大 Blob 数量上限。防止无限增长消耗过多存储空间。 |
| `blob_pool_alloc_batch_size` | 16 | 每次批量分配的数量。补充时每次分配的 Blob 数量。 |
| `blob_pool_blob_clusters` | 4 | 每个 Blob 占用的 cluster 数量。当前默认 4MB (4 * 1MB)。 |
| `blob_pool_poller_period_us` | 5000 | 后台 poller 检查周期（微秒）。默认每 5ms 检查一次是否需要补充。 |
| `blob_pool_async_refill_enabled` | true | 是否启用异步补充。建议保持启用以确保性能。 |

## 监控指标

Blob Pool 提供以下统计指标：

| 指标名 | 类型 | 说明 |
|--------|------|------|
| `total_allocations` | uint64 | 总分配次数 |
| `total_deallocations` | uint64 | 总释放次数 |
| `pool_hits` | uint64 | 从池中直接获取的次数 |
| `pool_misses` | uint64 | 池中无空闲 Blob 的次数 |
| `refill_count` | uint64 | 后台补充次数 |
| `current_free_count` | uint64 | 当前空闲 Blob 数量 |
| `peak_free_count` | uint64 | 历史峰值空闲数量 |
| `min_free_count` | uint64 | 最小空闲数量记录 |

### 获取统计信息

```cpp
// 获取指定 shard 的 blob pool 统计信息
void dump_blob_pool_stats(uint32_t shard_id) {
    auto stats = global_blob_pool_stats(shard_id);
    SPDK_NOTICELOG("Blob Pool Stats: %s\n", stats.to_string().c_str());
    SPDK_NOTICELOG("Hit rate: %.2f%%\n", stats.hit_rate() * 100);
}
```

## 使用示例

### 1. 基本使用（无需修改）

系统默认使用预定义的配置参数。Blob Pool 在 blobstore 初始化时自动启动。

```cpp
// 在 blob_manager.cc 中
blobstore_init(bdev_name, uuid, force, callback, args);
// Blob Pool 会在 blobstore 加载完成后自动初始化
```

### 2. 自定义配置

```cpp
// 创建自定义配置的 blob pool
blob_pool_config config;
config.init_blob_num = 128;        // 初始 128 个
config.min_free_blob_num = 64;     // 最小空闲 64 个
config.max_blob_num = 256;         // 最大 256 个
config.async_refill_enabled = true;

blob_pool pool(config);
pool.set_blobstore(bs);
pool.start(callback, args);
```

### 3. 监控和调优

```cpp
// 定期输出统计信息
void monitor_blob_pool() {
    auto stats = global_blob_pool_stats(0);
    
    // 检查命中率，如果很低说明需要调整配置
    if (stats.hit_rate() < 0.95) {
        SPDK_WARNLOG("Blob pool hit rate is low: %.2f%%\n", 
                     stats.hit_rate() * 100);
    }
    
    // 检查是否接近上限
    uint64_t current_free = stats.current_free_count.load();
    uint64_t max = 128; // 根据配置
    if (current_free < 10) {
        SPDK_WARNLOG("Blob pool running low: only %lu free\n", current_free);
    }
}
```

## 工作原理

### 初始化阶段

```
1. BlobStore 初始化完成
2. Blob Pool 启动后台 poller
3. 批量创建 init_blob_num 个空闲 Blob
4. Blob 进入就绪状态
```

### 申请流程

```
1. 调用 blob_pool.get()
2. 检查池中是否有空闲 Blob
3. 如有，直接返回
4. 如无，返回错误（回退到直接创建）
5. 更新统计信息
```

### 回收复用

```
1. 调用 blob_pool.put(blob)
2. 检查当前池大小是否超过最大值
3. 如未超限，Blob 被放回池中
4. 如超限，Blob 被直接删除
5. 后台 poller 监控空闲数量
6. 低于 min_free_blob_num 时自动补充
```

### 后台补充策略

```
poller 周期 (默认 5ms):
  |
  v
检查是否需要补充?
  |
  +-- 是 --> 计算需要分配的数量
  |         分配 min_free_blob_num + alloc_batch_size 个
  |
  +-- 否 --> 继续等待
```

## 性能优化建议

### 高负载场景

```json
{
    "blob_pool_init_blob_num": 128,
    "blob_pool_min_free_blob_num": 64,
    "blob_pool_max_blob_num": 256,
    "blob_pool_alloc_batch_size": 32,
    "blob_pool_poller_period_us": 1000
}
```

### 低负载场景

```json
{
    "blob_pool_init_blob_num": 32,
    "blob_pool_min_free_blob_num": 16,
    "blob_pool_max_blob_num": 64,
    "blob_pool_alloc_batch_size": 8,
    "blob_pool_poller_period_us": 10000
}
```

### 资源受限场景

```json
{
    "blob_pool_init_blob_num": 16,
    "blob_pool_min_free_blob_num": 8,
    "blob_pool_max_blob_num": 32,
    "blob_pool_alloc_batch_size": 4,
    "blob_pool_async_refill_enabled": true
}
```

## 注意事项

1. **空间预留**: 确保 BlobStore 有足够的空间预分配 Blob
2. **配置验证**: `init_blob_num` 不应超过 `max_blob_num`
3. **性能监控**: 建议定期检查 `pool_misses` 和 `hit_rate`
4. **动态调整**: 可以通过调整 `min_free_blob_num` 来平衡内存使用和性能

## 相关文件

- `src/localstore/blob_pool.h`: Blob Pool 头文件
- `src/localstore/blob_pool.cc`: Blob Pool 实现（配置加载）
- `src/localstore/blob_manager.cc`: Blob Manager（包含 Pool 初始化）
- `src/localstore/object_store.cc`: Object Store（使用 Pool 的主要入口）

## Changelog

### 2024-xx-xx 功能增强版本

- 添加可配置参数支持
- 添加监控统计指标
- 改进异步预分配策略
- 支持按需增长和收缩
- 添加配置加载函数