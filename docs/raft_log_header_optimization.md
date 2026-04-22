# Raft Log Header 优化设计文档

## 1. 背景

当前的 Raft Log 实现使用固定 4KB 的 Log Header，这在处理大量小 I/O 时会造成显著的写放大问题。每个 log entry 都携带一个 4KB 的 header，但实际需要持久化的核心元数据（term_id、index、size、type）只需要约 32 字节。

## 2. 优化目标

- 减少 Header 大小以降低写放大效应
- 支持多种 Header 大小配置（512B、256B、128B）
- 保持向后兼容性，支持现有数据的读取
- 添加数据完整性验证机制

## 3. 设计方案

### 3.1 Header 版本

| 版本 | Header 大小 | 说明 |
|------|-------------|------|
| V1   | 4KB         | 旧格式，默认向后兼容 |
| V2   | 512B/256B/128B | 新格式，支持可配置大小 |

### 3.2 V2 Header 结构 (512B 配置)

```
+----------------+----------------+----------------+----------------+
|  Magic (4B)    |  Version (4B)  |  HeaderSize(2B)|  Flags (2B)    |
+----------------+----------------+----------------+----------------+
|  CRC32 (4B)    |  Reserved (8B) |                                   |
+----------------+----------------+----------------+----------------+
|  term_id (8B)  |  index (8B)    |  size (8B)     |  type (8B)      |
+----------------+----------------+----------------+----------------+
|  meta (variable, 最多 476B)                                      |
+------------------------------------------------------------------+
```

核心字段（必须持久化）：
- `term_id`: 8字节，任期号
- `index`: 8字节，日志索引
- `size`: 8字节，数据大小
- `type`: 8字节，条目类型

### 3.3 支持的 Header 大小选项

```cpp
constexpr uint32_t size_4kb = 4_KB;       // 4KB - 默认向后兼容
constexpr uint32_t size_512b = 512;        // 512B - 推荐优化
constexpr uint32_t size_256b = 256;        // 256B - 紧凑模式
constexpr uint32_t size_128b = 128;        // 128B - 最小模式
```

### 3.4 空间节省估算

假设每分钟写入 1000 个 4KB 的 log entries：

| Header 大小 | 每个条目节省 | 每分钟节省 | 每天节省 |
|-------------|-------------|-----------|---------|
| 4KB → 512B  | 3.5KB       | 3.4MB     | 4.9GB   |
| 4KB → 256B  | 3.75KB      | 3.66MB    | 5.26GB  |
| 4KB → 128B  | 3.875KB     | 3.78MB    | 5.44GB  |

## 4. API 设计

### 4.1 Header 配置结构

```cpp
struct log_header_config {
    uint32_t header_version;      // Header 版本
    uint32_t header_size;         // Header 大小
    
    // 构造函数
    log_header_config();
    log_header_config(uint32_t ver, uint32_t size);
    
    // 预设配置
    static log_header_config v1_4kb();
    static log_header_config v2_512b();
    static log_header_config v2_256b();
    static log_header_config v2_128b();
};
```

### 4.2 disk_log 类新方法

```cpp
class disk_log {
public:
    // 获取/设置 Header 配置
    log_header_config get_header_config() const;
    void set_header_config(const log_header_config& config);
    
    // 在线调整 Header 大小
    bool adjust_header_size(uint32_t new_size);
    
    // 估算空间节省
    uint64_t estimate_space_saving(uint32_t new_header_size) const;
};
```

## 5. 数据完整性验证

### 5.1 CRC32 校验

V2 Header 包含 CRC32 校验字段，用于验证数据完整性：

```cpp
uint32_t crc = utils::crc32::hash(data_ptr, data_len);
```

### 5.2 验证函数

```cpp
inline bool validate_log_entry(const log_entry_t& entry, uint64_t expected_size) {
    // 验证 term_id 有效性
    if (entry.term_id == log_entry_t::init || entry.term_id == 0) {
        return false;
    }
    // 验证 index 有效性
    if (entry.index == log_entry_t::init || entry.index == 0) {
        return false;
    }
    // 验证 size 匹配
    if (entry.size != expected_size) {
        return false;
    }
    return true;
}
```

### 5.3 自动格式检测

系统启动时会自动检测现有数据的 Header 格式版本：

```cpp
uint32_t detect_log_entry_version(const spdk_buffer& sbuf);
```

## 6. 向后兼容性

### 6.1 读取兼容性

- 系统启动时自动检测数据格式版本（V1 或 V2）
- 混合格式支持：系统可以同时读取 V1 和 V2 格式的数据
- 加载过程中记录每个 entry 的格式版本

### 6.2 写入兼容性

- 默认使用 V1 4KB 格式（新 Blob 创建时）
- 可通过 API 切换到新的 Header 配置

### 6.3 写入后读取新格式

切换 Header 配置后：
- 新写入的数据使用新的 Header 格式
- 读取时会自动检测格式版本

## 7. 使用示例

### 7.1 创建使用新 Header 配置的 disk_log

```cpp
// 使用 512B Header
log_header_config config = log_header_config::v2_512b();
disk_log* dlog = new disk_log(rblob, config);
```

### 7.2 在线调整 Header 大小

```cpp
// 获取当前配置
log_header_config config = dlog->get_header_config();

// 切换到 256B Header
bool success = dlog->adjust_header_size(log_header_config::size_256b);
```

### 7.3 估算空间节省

```cpp
// 估算切换到 128B 后的空间节省
uint64_t saving = dlog->estimate_space_saving(log_header_config::size_128b);
printf("Estimated space saving: %lu bytes\n", saving);
```

## 8. 配置建议

### 8.1 配置选择指南

| 使用场景 | 推荐配置 | 理由 |
|---------|---------|------|
| 兼容优先 | V1 4KB    | 完全向后兼容 |
| 通用优化 | V2 512B   | 平衡空间和灵活性 |
| 小I/O密集 | V2 256B  | 显著减少写放大 |
| 超精简   | V2 128B   | 最小存储开销 |

### 8.2 注意事项

1. **迁移策略**：建议在系统负载较低时调整 Header 大小
2. **混合格式**：调整后新旧数据格式不同，读取时自动适配
3. **meta 字段**：当 meta 数据较大时，建议使用较大的 Header 配置
4. **监控**：调整后监控存储使用量和性能变化

## 9. 实现文件清单

修改的文件：
- `src/localstore/log_entry.h` - Header 编码/解码函数和数据验证
- `src/localstore/disk_log.h` - 可配置 Header 大小和向后兼容逻辑
- `src/utils/crc32.h` - CRC32 校验计算（新增）

文档：
- `docs/raft_log_header_optimization.md` - 本文档

## 10. 测试验证

### 10.1 兼容性测试

- [ ] V1 格式数据读取验证
- [ ] V2 格式数据写入和读取验证
- [ ] 混合格式加载验证

### 10.2 数据完整性测试

- [ ] CRC32 校验验证
- [ ] 损坏数据检测验证
- [ ] boundary 条件验证

### 10.3 性能测试

- [ ] 不同 Header 大小的写入性能对比
- [ ] 读取性能影响评估
- [ ] 空间节省实际测量