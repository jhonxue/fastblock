# Fastblock 项目架构分析报告

## 1. 项目概述

### 1.1 项目定位

Fastblock 是一个面向全闪存场景的分布式块存储系统，采用成熟的 Raft 协议实现数据一致性。项目的核心目标是解决传统分布式块存储系统（如 Ceph）在性能和延迟方面的瓶颈问题。

### 1.2 设计目标

| 问题 | Fastblock 解决方案 |
|------|-------------------|
| CPU 经济性差 | 使用 SPDK 用户态驱动，减少 CPU 开销 |
| 可用性差（主从强同步导致 IO hang） | Multi-Raft 架构，提高可用性 |
| 单卷性能不足 | 全路径用户态优化 |
| 单卷延迟过大 | 用户态 NVMe 驱动 + RDMA 网络 |
| 并发总性能不足 | 无锁队列、零拷贝设计 |

---

## 2. 整体架构

### 2.1 架构图描述

```mermaid
graph TB
    subgraph Compute Layer
        VM[虚拟机]
        BM[裸金属]
        CSI[CSI 客户端]
    end
    
    subgraph Client Layer
        Vhost[fastblock-vhost]
        NBD[NBD 客户端]
        NVMF[nvmf-tgt]
        LibFB[libfastblock]
    end
    
    subgraph Monitor Cluster
        Mon1[Monitor 1]
        Mon2[Monitor 2]
        Mon3[Monitor 3]
        Etcd[Embedded Etcd]
    end
    
    subgraph Storage Cluster
        subgraph Storage Node 1
            OSD1[OSD 1]
            OSD2[OSD 2]
        end
        subgraph Storage Node 2
            OSD3[OSD 3]
            OSD4[OSD 4]
        end
        subgraph Storage Node 3
            OSD5[OSD 5]
            OSD6[OSD 6]
        end
    end
    
    VM --> Vhost
    BM --> NBD
    CSI --> LibFB
    Vhost --> LibFB
    NBD --> LibFB
    NVMF --> LibFB
    
    LibFB -->|Data RPC RDMA| OSD1
    LibFB -->|Data RPC RDMA| OSD3
    LibFB -->|Data RPC RDMA| OSD5
    
    LibFB -->|Control RPC TCP| Mon1
    OSD1 -->|Control RPC TCP| Mon1
    OSD1 -->|Raft RPC RDMA| OSD3
    OSD1 -->|Raft RPC RDMA| OSD5
    
    Mon1 --> Etcd
    Mon2 --> Etcd
    Mon3 --> Etcd
```

### 2.2 组件交互流程

```mermaid
sequenceDiagram
    participant Client as 客户端
    participant MonClient as Monitor Client
    participant Monitor as Monitor 集群
    participant OSDLeader as OSD Leader
    participant OSDFollower as OSD Follower
    
    Client->>MonClient: 启动定时器获取 osdmap/pgmap
    MonClient->>Monitor: GetClusterMapRequest
    Monitor-->>MonClient: osdmap/pgmap 信息
    MonClient-->>Client: 更新集群视图
    
    Client->>OSDLeader: Data RPC 写请求
    OSDLeader->>OSDLeader: 写入 Raft Log
    OSDLeader->>OSDFollower: Raft RPC 复制
    OSDFollower-->>OSDLeader: 复制成功响应
    OSDLeader->>OSDLeader: Apply 到状态机
    OSDLeader-->>Client: 写入完成响应
```

---

## 3. 核心组件详解

### 3.1 Monitor 组件

**技术栈**: Golang + Embedded Etcd

**核心职责**:
- 维护集群元数据（osdMap、pgMap、pool 信息、image 信息）
- 存储节点状态管理和节点加入/删除
- 存储卷元数据管理
- 集群拓扑结构维护
- 响应 pool 创建等操作
- 基于 topology 在 OSD 上均匀创建 Raft Group

**关键模块**:
| 模块 | 文件 | 功能 |
|------|------|------|
| election | [`election/election.go`](monitor/election/election.go) | Monitor 选举 |
| etcdapi | [`etcdapi/api.go`](monitor/etcdapi/api.go) | Etcd 数据操作 |
| osd | [`osd/osd.go`](monitor/osd/osd.go) | OSD 管理 |
| pool | [`osd/pool.go`](monitor/osd/pool.go) | Pool 管理 |
| calculator | [`osd/calculator.go`](monitor/osd/calculator.go) | PG 分配算法 |
| topology | [`osd/topology.go`](monitor/osd/topology.go) | 拓扑结构管理 |

**一致性保证**: Monitor 集群通过 Etcd 实现多副本存储，Leader Monitor 负责处理请求，Standby Monitor 待命。

### 3.2 OSD 组件

**技术栈**: C++20 + SPDK + Protobuf + RDMA

**核心职责**:
- 处理客户端数据请求
- 实现 Multi-Raft 协议
- 本地存储管理
- 数据复制和一致性保证

**OSD 子系统架构**:

```mermaid
graph LR
    subgraph OSD
        RPCServer[RPC Server]
        CmdDisp[Command Dispatcher]
        PM[Partition Manager]
        
        subgraph Per Core Shard
            PGGroup[PG Group]
            Raft[Raft Server]
            STM[State Machine]
            LocalStore[Local Store]
        end
        
        MonClient[Monitor Client]
    end
    
    RPCServer --> CmdDisp
    CmdDisp --> PM
    PM --> PGGroup
    PGGroup --> Raft
    Raft --> STM
    STM --> LocalStore
    PM --> MonClient
```

**关键模块**:
| 模块 | 路径 | 功能 |
|------|------|------|
| osd_service | [`src/osd/osd_service.cc`](src/osd/osd_service.cc) | OSD 服务管理 |
| partition_manager | [`src/osd/partition_manager.cc`](src/osd/partition_manager.cc) | PG 分区管理 |
| osd_stm | [`src/osd/osd_stm.cc`](src/osd/osd_stm.cc) | OSD 状态机 |
| mon_client | [`src/osd/mon_client.cc`](src/osd/mon_client.cc) | Monitor 客户端 |

### 3.3 Raft 子系统

**实现特点**: 基于 [willemt/raft](https://github.com/willemt/raft) 的 C 实现，扩展为 Multi-Raft

**核心功能**:
- Raft Groups 管理（创建、修改、删除）
- Raft 选举和超时处理
- Raft Log 处理（缓存、落盘、复制）
- 数据状态机处理
- Raft 快照管理和 Log Recovery
- Raft 成员变更管理
- **心跳合并优化**

**心跳合并机制**:

```mermaid
graph LR
    subgraph Without Merge
        PG1[PG1 Leader] -->|HB pg1| OSD2_1[OSD2]
        PG1 -->|HB pg1| OSD3_1[OSD3]
        PG2[PG2 Leader] -->|HB pg2| OSD2_2[OSD2]
        PG2 -->|HB pg2| OSD3_2[OSD3]
    end
    
    subgraph With Merge
        PGM[PG1+PG2 Leader] -->|HB pg1+pg2| OSD2_M[OSD2]
        PGM -->|HB pg1+pg2| OSD3_M[OSD3]
    end
```

**关键文件**:
| 文件 | 功能 |
|------|------|
| [`src/raft/raft_server.cc`](src/raft/raft_server.cc) | Raft 服务器核心实现 |
| [`src/raft/raft.h`](src/raft/raft.h) | Raft 核心数据结构 |
| [`src/raft/raft_log.cc`](src/raft/raft_log.cc) | Raft Log 管理 |
| [`src/raft/pg_group.cc`](src/raft/pg_group.cc) | PG Group 管理 |
| [`src/raft/configuration_manager.cc`](src/raft/configuration_manager.cc) | 配置管理 |

### 3.4 RPC 子系统

**三种 RPC 类型**:

| RPC 类型 | 用途 | 实现方式 |
|----------|------|----------|
| Control RPC | Monitor 与 OSD/Client 间元数据传输 | TCP Socket |
| Data RPC | Client 与 OSD 间数据传输 | RDMA + Protobuf |
| Raft RPC | OSD 间 Raft 协议通信 | RDMA + Protobuf |

**RDMA 实现特点**:
- 使用异步 RDMA Write 语义
- 零拷贝传输
- 内核旁路
- 无需 CPU 干预的网络通信

**关键模块**:
| 模块 | 路径 | 功能 |
|------|------|------|
| server | [`src/include/fastblock/msg/rdma/server.h`](src/include/fastblock/msg/rdma/server.h) | RDMA 服务端 |
| client | [`src/include/fastblock/msg/rdma/client.h`](src/include/fastblock/msg/rdma/client.h) | RDMA 客户端 |
| connection_id | [`src/include/fastblock/msg/rdma/connection_id.h`](src/include/fastblock/msg/rdma/connection_id.h) | 连接管理 |
| memory_pool | [`src/include/fastblock/msg/rdma/memory_pool.h`](src/include/fastblock/msg/rdma/memory_pool.h) | 内存池 |
| transport_data | [`src/include/fastblock/msg/rdma/transport_data.h`](src/include/fastblock/msg/rdma/transport_data.h) | 数据传输 |

### 3.5 Localstore 子系统

**技术栈**: SPDK Blobstore

**存储模块**:

| 模块 | 功能 | 存储单位 |
|------|------|----------|
| disk_log | 存储 Raft Log | 每个 PG 一个 SPDK Blob |
| object_store | 存储对象数据 | 每个对象一个 SPDK Blob |
| kv_store | 存储 Raft 元数据/系统数据 | 每个核一个 SPDK Blob |

**Rolling Blob 设计**:

```
Case 1: 正常写入
|__________________________________________________|
|begin       back|                  front|    end|
                |<-------- used ------->|

Case 2: 循环写入
|__________________________________________________|
|begin    front|                back|          end|
|<-- used1 --->|                    |<-- used2 -->|
```

**关键特性**:
- 循环写入固定大小 Blob
- 支持追加写和 Trim 空间回收
- Log 最多保存 1000 条，之前的会被 Trim

### 3.6 客户端组件

**三种客户端模式**:

| 模式 | 用途 | 实现 |
|------|------|------|
| SPDK Vhost | 虚拟机使用 | vhost-blk controller |
| NBD | 裸金属使用 | NBD 设备 |
| CSI | K8s 容器使用 | CSI 接口 |

**客户端核心流程**:
1. 启动定时器获取 osdmap/pgmap/image 信息
2. 将 image 操作转换为 object 操作
3. 通过 Data RPC 发送到 PG Leader OSD
4. 处理 Leader OSD 响应并返回给用户

---

## 4. 消息协议设计

### 4.1 Protobuf 协议文件

| 文件 | 内容 |
|------|------|
| [`proto/messages.proto`](proto/messages.proto) | Control RPC 消息定义 |
| [`proto/raft_msg.proto`](proto/raft_msg.proto) | Raft RPC 消息定义 |
| [`proto/osd_msg.proto`](proto/osd_msg.proto) | Data RPC 消息定义 |
| [`proto/common_msg.proto`](proto/common_msg.proto) | 公共消息类型 |

### 4.2 核心 RPC 服务定义

**Raft RPC Service**:
```protobuf
service rpc_service_raft {
    rpc append_entries(msg_appendentries_t) returns (msg_appendentries_response_t);
    rpc vote(msg_requestvote_t) returns (msg_requestvote_response_t);
    rpc heartbeat(heartbeat_request) returns (heartbeat_response);
    rpc timeout_now(timeout_now_request) returns (timeout_now_response);
    rpc snapshot_check(snapshot_check_request) returns (snapshot_check_response);
    rpc install_snapshot(installsnapshot_request) returns (installsnapshot_response);
}
```

**OSD Data RPC Service**:
```protobuf
service rpc_service_osd {
    rpc process_write(write_request) returns (write_reply);
    rpc process_read(read_request) returns (read_reply);
    rpc process_delete(delete_request) returns (delete_reply);
    rpc process_get_leader(pg_leader_request) returns (pg_leader_response);
    rpc process_create_pg(create_pg_request) returns (create_pg_response);
    rpc process_add_node(add_node_request) returns (add_node_response);
    rpc process_remove_node(remove_node_request) returns (remove_node_response);
    rpc process_change_nodes(change_nodes_request) returns (change_nodes_response);
}
```

---

## 5. 性能测试分析

### 5.1 测试环境

| 配置项 | 规格 |
|--------|------|
| CPU | Kunpeng-920 96核 |
| 内存 | 502G |
| 网络 | 100G RoCE/IB |
| 磁盘 | ES3000 V6 NVMe SSD |
| 系统 | openEuler 22.03 LTS-SP3 |

### 5.2 性能测试结果

**单 OSD、单副本场景**:

| 测试方式 | IOPS | 平均延迟 |
|----------|------|----------|
| block_bench (8核) | 358,235 | 623.98μs |
| 虚拟机 FIO (8核) | 321,000 | 797.18μs |

**三副本场景**:

| 测试方式 | IOPS | 说明 |
|----------|------|------|
| block_bench 多核 | ~20万+ | 48 OSD 集群 |
| NVMF TCP | ~10万+ | NVMF over TCP |

### 5.3 性能瓶颈分析

根据测试结果和代码分析，识别以下潜在瓶颈：

1. **网络带宽限制**: 100G 网络在多 OSD 场景下可能成为瓶颈
2. **Raft 复制开销**: 三副本写入需要等待多数节点确认
3. **内存池配置**: RPC 内存池容量影响并发处理能力
4. **Blobstore 操作**: SPDK Blob 元数据操作有并发限制

---

## 6. 当前架构优点

### 6.1 性能优化设计

| 优化点 | 实现方式 | 效果 |
|--------|----------|------|
| 用户态 IO | SPDK 用户态 NVMe 驱动 | 绕过内核，降低延迟 |
| 零拷贝网络 | RDMA Write | CPU 不参与网络传输 |
| 无锁队列 | SPDK 无锁数据结构 | 减少锁竞争 |
| 心跳合并 | Multi-Raft 心跳合并 | 减少心跳开销 |
| 分片架构 | Core Sharded | 多核并行处理 |

### 6.2 可靠性设计

| 设计点 | 说明 |
|--------|------|
| Multi-Raft | 每个 PG 一个 Raft 组，故障隔离 |
| Prevote | 预投票机制，减少选举干扰 |
| Lease | 租约机制，保证 Leader 有效性 |
| Snapshot | 快照机制，支持 Log Recovery |
| 成员变更 | Raft 成员变更支持 |

### 6.3 灵活性设计

| 设计点 | 说明 |
|--------|------|
| 多客户端模式 | Vhost/NBD/CSI 多种接入方式 |
| 可定制 PG 分配 | 支持自定义 PG 分配插件 |
| 故障域配置 | 支持配置 failure domain |
| 动态成员变更 | 支持在线增删 OSD |

---

## 7. 潜在问题和瓶颈

### 7.1 架构层面

| 问题 | 详细说明 | 影响 |
|------|----------|------|
| Monitor 单点风险 | 虽然有多副本 Etcd，但只有一个 Leader 处理请求 | Monitor Leader 故障时需要选举恢复 |
| PG 创建延迟 | 新 PG 需要等待 Raft 初始化和选举 | 影响快速扩容能力 |
| 跨核调度开销 | Core Sharded 架构需要跨核调用 | 增加延迟 |
| Rolling Blob 大小固定 | KV Blob 32M，Log Blob 1G | 空间不足时无法动态扩展 |

### 7.2 性能瓶颈

| 瓶颈 | 详细说明 | 位置 |
|------|----------|------|
| Protobuf 序列化 | 每次请求需要序列化/反序列化 | RPC 层 |
| Log Header 开销 | 每个 Log Entry 增加 4K Header | Localstore 层 |
| 内存拷贝 | 数据需要拷贝到内存池 | Buffer Pool |
| Blob 元数据操作 | SPDK Blob 元数据操作有并发限制 | Blobstore 层 |

### 7.3 可靠性风险

| 风险 | 说明 |
|------|------|
| Snapshot 阻塞 | 创建快照时需要暂停状态机 Apply |
| Recovery 性能 | 从磁盘 Recovery 速度较慢 |
| KV 数据丢失 | 10ms 周期写入，可能丢失最近数据 |

---

## 8. 优化方向建议

### 8.1 性能优化建议

#### 8.1.1 RPC 层优化

**优先级**: 高

| 建议 | 说明 | 预期效果 |
|------|------|----------|
| 批量 RPC 发送 | 合并多个请求到一个 RPC | 减少网络开销 |
| Inline Data | 小数据直接 Inline 到 RPC | 减少内存拷贝 |
| 连接池优化 | 增加连接池容量和复用 | 减少连接建立开销 |

**实现建议**:
- 在 [`src/include/fastblock/msg/rdma/client.h`](src/include/fastblock/msg/rdma/client.h) 中增加批量发送接口
- 调整 `msg_rdma_max_inline_data` 参数

#### 8.1.2 存储层优化

**优先级**: 高

| 建议 | 说明 | 预期效果 |
|------|------|----------|
| Blob Pool | 预分配 Blob，减少首次写延迟 | 降低对象创建延迟 |
| 减少 Log Header | 优化 Header 大小或批量写入 | 减少 Log 存储开销 |
| 异步 Trim | 异步执行 Trim 操作 | 减少 IO 阻塞 |

**实现建议**:
- 在 [`src/localstore/blob_pool.cc`](src/localstore/blob_pool.h) 中完善 Blob Pool 实现
- 修改 [`src/localstore/disk_log.h`](src/localstore/disk_log.h) 的 Header 设计

#### 8.1.3 Raft 层优化

**优先级**: 中

| 建议 | 说明 | 预期效果 |
|------|------|----------|
| 批量 Entry 处理 | 增加批量 Entry 处理数量 | 提高吞吐 |
| Log Cache 扩大 | 增大 Entry Cache 大小 | 减少 disk read |
| 异步 Snapshot | 异步执行快照操作 | 减少阻塞时间 |

**实现建议**:
- 调整 [`src/raft/raft_cache.h`](src/raft/raft_cache.h) 中的 cache 大小
- 在 [`src/raft/raft_server.cc`](src/raft/raft_server.cc) 中优化批量处理参数

### 8.2 可靠性优化建议

#### 8.2.1 数据恢复优化

**优先级**: 高

| 建议 | 说明 |
|------|------|
| Recovery 并行化 | 并行发送 Recovery 数据 |
| Snapshot 分片 | 支持分片快照传输 |
| 增量 Snapshot | 只传输差异数据 |

**实现建议**:
- 修改 [`docs/raft_recovery_and_snapshot.md`](docs/raft_recovery_and_snapshot.md) 中描述的 Recovery 流程
- 增加并行 Recovery 逻辑到 [`src/raft/raft_server.cc`](src/raft/raft_server.cc)

#### 8.2.2 KV 持久化优化

**优先级**: 中

| 建议 | 说明 |
|------|------|
| 减少 KV 写入周期 | 从 10ms 减少到更短 |
| KV Wal | 增加 Wal 机制 |
| KV Checkpoint 优化 | 异步执行 Checkpoint |

**实现建议**:
- 修改 [`src/localstore/kv_store.h`](src/localstore/kv_store.h) 中的写入周期
- 增加 Wal 机制

### 8.3 架构优化建议

#### 8.3.1 Monitor 高可用优化

**优先级**: 高

| 建议 | 说明 |
|------|------|
| 多 Leader 处理 | 支持 Monitor 多节点并行处理 |
| OSD 本地缓存 | OSD 增加 osdmap/pgmap 本地缓存 |
| 快速 Leader 切换 | 优化 Leader 选举速度 |

#### 8.3.2 存储引擎改进

**优先级**: 中

| 建议 | 说明 |
|------|------|
| Dynamic Rolling Blob | 支持 Blob 动态扩展 |
| Blob 回收优化 | 支持直接回收 Blob |
| 数据结构优化 | std::map 改为 btree_map |

**实现建议**:
- 参照 [`src/localstore/README.md`](src/localstore/README.md) 中后续工作计划
- 修改 Rolling Blob 实现支持动态大小

### 8.4 功能扩展建议

#### 8.4.1 快照功能

**优先级**: 中

| 建议 | 说明 |
|------|------|
| 卷快照 | 支持卷级别的快照 |
| 快照组 | 支持快照组管理 |
| 快照克隆 | 支持从快照克隆卷 |

#### 8.4.2 QoS 功能

**优先级**: 中

| 建议 | 说明 |
|------|------|
| 卷级 QoS | 支持卷级别 IOPS/带宽限制 |
| 优先级调度 | 支持请求优先级 |

#### 8.4.3 加密功能

**优先级**: 低

| 建议 | 说明 |
|------|------|
| 卷加密 | 支持卷数据加密 |
| 密钥管理 | 集成密钥管理 |

---

## 9. 总结

### 9.1 架构评估

| 维度 | 评分 | 说明 |
|------|------|------|
| 性能设计 | ★★★★★ | SPDK + RDMA 实现高性能 |
| 可靠性设计 | ★★★★☆ | Multi-Raft + Snapshot 保证数据可靠 |
| 可扩展性 | ★★★★☆ | 支持动态扩容和成员变更 |
| 易用性 | ★★★☆☆ | 部署工具已有，但配置仍复杂 |
| 代码质量 | ★★★★☆ | 结构清晰，文档完善 |

### 9.2 关键优势

1. **全用户态路径**: SPDK 用户态驱动 + RDMA 用户态网络，实现极致低延迟
2. **Multi-Raft 架构**: 每个 PG 独立 Raft 组，实现故障隔离和高可用
3. **心跳合并优化**: 解决 Multi-Raft 心跳开销问题
4. **完善的 Recovery 机制**: 支持 Log Recovery 和 Snapshot Recovery

### 9.3 主要待改进项

1. **性能优化**: 减少 Protobuf 序列化开销、优化 Log Header
2. **可靠性增强**: 异步 Snapshot、KV Wal 机制
3. **功能完善**: 卷快照、QoS、加密等功能
4. **运维简化**: 配置简化、监控完善

---

**报告生成时间**: 2026-04-20

**分析范围**: `/mnt/data/hub/fastblock` 项目完整代码库