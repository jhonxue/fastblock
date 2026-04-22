# RPC 批量发送优化配置说明

## 背景

RPC 批量发送优化通过将多个 RDMA Work Request (WR) 合并为一次 `ibv_post_send()` 调用，减少 Doorbell（MMIO 写操作）的次数，从而提升吞吐量。

RDMA 的 `ibv_post_send()` 每次调用会产生一个 Doorbell，这是一个昂贵的 MMIO 写操作。在高吞吐场景下，频繁的 Doorbell 会成为性能瓶颈。批量发送通过累积多个请求后一次发送，可以显著减少 Doorbell 次数。

## 配置参数

### 客户端配置

在客户端配置文件中添加以下参数：

```json
{
    // 批量发送开关，默认 true
    "msg_client_batch_send_enabled": true,
    
    // 批量发送的请求数量阈值
    // 当累积的请求数量达到此值时，立即触发批量发送
    // 默认值：8（建议范围 8-16）
    "msg_client_batch_send_size": 8,
    
    // 批量发送的超时时间（微秒）
    // 当第一个请求进入批量队列后，等待此时间后强制发送
    // 避免请求在队列中等待过久导致延迟增加
    // 默认值：10us（在高吞吐场景下几乎不会触发）
    "msg_client_batch_send_timeout_us": 10,
    
    // 最大批量大小限制
    // 防止批量过大导致资源耗尽或延迟过高
    // 默认值：64
    "msg_client_batch_send_max_size": 64
}
```

### 服务端配置

在服务端配置文件中添加以下参数：

```json
{
    // 批量发送开关，默认 true
    "msg_server_batch_send_enabled": true,
    
    // 批量发送的请求数量阈值
    "msg_server_batch_send_size": 8,
    
    // 批量发送的超时时间（微秒）
    "msg_server_batch_send_timeout_us": 10,
    
    // 最大批量大小限制
    "msg_server_batch_send_max_size": 64
}
```

## 参数说明

### batch_send_enabled

- **类型**: `bool`
- **默认值**: `true`
- **说明**: 是否启用批量发送功能
- **使用场景**: 
  - 设为 `true`：高吞吐场景，需要优化性能
  - 设为 `false`：调试场景或需要保持原有行为

### batch_send_size

- **类型**: `size_t`
- **默认值**: `8`
- **建议范围**: `8-16`
- **说明**: 批量发送的请求数量阈值
- **优化建议**:
  - 小值（如 4）：延迟敏感场景，减少等待时间
  - 中值（如 8-16）：平衡延迟和吞吐
  - 大值（如 32）：吞吐敏感场景，最大化减少 Doorbell

### batch_send_timeout_us

- **类型**: `int64_t`（微秒）
- **默认值**: `10`
- **说明**: 批量发送的超时时间
- **优化建议**:
  - 小值（如 5-10us）：高吞吐场景，几乎不会触发
  - 大值（如 50-100us）：低负载场景，避免请求长时间等待

### batch_send_max_size

- **类型**: `size_t`
- **默认值**: `64`
- **说明**: 最大批量大小限制
- **作用**: 防止批量过大导致：
  - 内存资源耗尽
  - 单次发送延迟过高
  - RDMA QP Send Queue 溢出

## 性能影响

### Doorbell 节省计算

假设发送 N 个请求：

- **未启用批量发送**: N 次 Doorbell
- **启用批量发送**: ceil(N / batch_size) 次 Doorbell

Doorbell 节省率 = (N - ceil(N / batch_size)) / N ≈ (batch_size - 1) / batch_size

例如 batch_size = 8 时，节省率约 87.5%。

### 延迟影响

批量发送可能增加请求延迟：

- 最坏情况：第一个请求需等待 batch_timeout_us
- 典型情况：在高吞吐场景下，队列很快填满，延迟增加 < 1us

## 统计指标

可通过以下接口获取批量发送统计信息：

### 客户端统计

```cpp
auto& stats = connection->get_batch_send_stats();
```

统计指标包括：

| 指标 | 说明 |
|------|------|
| batch_send_count | 批量发送总次数 |
| single_send_count | 单次发送总次数 |
| total_wr_sent | 总发送的 WR 数量 |
| doorbell_saved | 节省的 Doorbell 次数 |
| avg_batch_size | 平均批量大小 |
| doorbell_save_rate | Doorbell 节省率 (%) |
| timeout_triggers | 因超时触发的发送次数 |
| size_triggers | 因数量触发的发送次数 |
| failed_count | 发送失败次数 |

### 服务端统计

```cpp
auto& stats = server->get_batch_send_stats();
```

## 示例配置文件

### 高吞吐配置

适用于高吞吐、延迟容忍的场景：

```json
{
    "msg_client_batch_send_enabled": true,
    "msg_client_batch_send_size": 16,
    "msg_client_batch_send_timeout_us": 20,
    "msg_client_batch_send_max_size": 128
}
```

### 低延迟配置

适用于低延迟敏感场景：

```json
{
    "msg_client_batch_send_enabled": true,
    "msg_client_batch_send_size": 4,
    "msg_client_batch_send_timeout_us": 5,
    "msg_client_batch_send_max_size": 16
}
```

### 调试配置

关闭批量发送，保持原有行为：

```json
{
    "msg_client_batch_send_enabled": false
}
```

## 向后兼容性

- 所有新配置参数都有默认值
- 未配置时自动使用默认值
- `batch_send_enabled = false` 可完全恢复原有行为
- 配置解析使用可选方式，不强制要求参数存在

## 实现文件

| 文件 | 说明 |
|------|------|
| `src/include/fastblock/msg/rdma/batch_sender.h` | 批量发送核心实现 |
| `src/include/fastblock/msg/rdma/client.h` | 客户端集成 |
| `src/include/fastblock/msg/rdma/server.h` | 服务端集成 |

## 注意事项

1. 批量发送主要针对 metadata send 操作
2. RDMA Read 操作仍保持原有方式（需要等待完成后再处理）
3. 心跳等高优先级请求不参与批量发送，立即发送
4. 连接关闭时会自动刷新批量队列
5. 统计信息在连接关闭时输出到日志