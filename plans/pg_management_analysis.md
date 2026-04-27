# FastBlock Object → PG 映射机制深度分析

## 1. 概述

本文档深入分析 FastBlock 中 object 到 PG (Placement Group) 的映射机制，包括 PG 映射逻辑、pg_id 生成机制、object_key 设计，以及是否实现类似 CRUSH 的 hash 算法。

---

## 2. 核心数据结构分析

### 2.1 PG 标识定义

在 [`src/raft/pg_group.cc:23-28`](src/raft/pg_group.cc:23) 中定义了 `pg_id_to_name` 函数：

```cpp
std::string pg_id_to_name(uint64_t pool_id, uint64_t pg_id){
    char name[128];
    snprintf(name, sizeof(name), "%lu.%lu", pool_id, pg_id);
    return name;
}
```

**关键发现**：PG 名称格式为 `pool_id.pg_id`，例如 `1.5` 表示 pool_id=1, pg_id=5。

### 2.2 partition_manager 类结构

在 [`src/osd/partition_manager.h:34-161`](src/osd/partition_manager.h:34) 中定义的 `partition_manager` 类是 PG 管理的核心：

```cpp
class partition_manager : public std::enable_shared_from_this<partition_manager> {
    // PG 到 CPU 核心的映射表
    std::map<std::string, shard_revision> _shard_table;
    // 每个 shard 上的状态机表
    std::vector<std::map<std::string, std::shared_ptr<osd_stm>>> _sm_table;
    // PG 组管理器
    pg_group_t _pgs;
    // CPU 核心分片管理器
    core_sharded&  _shard;
    std::vector<uint32_t> _shard_cores;
};
```

---

## 3. PG 映射逻辑分析

### 3.1 PG 名称生成

从 `pg_id_to_name` 函数可以看出：
- **PG 标识由 `pool_id` 和 `pg_id` 两个 64 位无符号整数组成**
- PG 名称格式：`"{pool_id}.{pg_id}"`
- 这是一个**确定性映射**，不涉及任何 hash 算法

### 3.2 PG 到 Shard/CPU 的映射

在 [`src/osd/partition_manager.h:128-131`](src/osd/partition_manager.h:128) 中：

```cpp
int add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id){
    std::string name = pg_id_to_name(pool_id, pg_id);
    _shard_table[std::move(name)] = shard_revision{shard_id, revision_id};
    return 0;
}
```

**映射关系**：
| 数据结构 | 用途 |
|---------|------|
| `_shard_table` | 存储 PG → (shard_id, revision_id) 的映射 |
| `_sm_table[shard_id][pg_name]` | 存储每个 shard 上的状态机实例 |
| `_shard_cores` | CPU 核心列表，用于确定 shard 数量 |

### 3.3 PG 创建流程

在 [`src/osd/partition_manager.cc:65-72`](src/osd/partition_manager.cc:65) 中：

```cpp
void partition_manager::create_pg(
        uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> osds,
        uint32_t shard_id, int64_t revision_id, pm_complete cb_fn, void *arg){
    // 1. 生成 PG 名称
    std::string pg = pg_id_to_name(pool_id, pg_id);
    // 2. 创建 disk_log
    make_disk_log(global_blobstore(shard_id), global_io_channel(shard_id), pg, ...);
    // 3. 创建状态机
    auto sm = std::make_shared<osd_stm>();
    sm->set_pg(pg);
    // 4. 注册到 partition_manager
    add_osd_stm(pool_id, pg_id, shard_id, sm);
    // 5. 创建 Raft 组
    get_pg_group().create_pg(sm, shard_id, pool_id, pg_id, std::move(osds), ...);
}
```

---

## 4. hash 算法分析

### 4.1 是否存在 CRUSH 类似的 hash 算法？

**答案：否，FastBlock 没有实现类似 CRUSH 的 hash 算法。**

### 4.2 代码证据

在代码库中搜索 `crush`、`hash.*object`、`object.*hash` 等关键词：

1. **不存在 CRUSH 相关代码**：未找到任何 CRUSH 算法实现
2. **Hash 仅用于数据校验**：
   - 在 [`src/raft/raft_server.cc:1950`](src/raft/raft_server.cc:1950) 中：
     ```cpp
     auto hash_val = utils::md5(ctx->buf, object_unit_size);
     object->set_data_hash(hash_val);
     ```
   - 这仅用于**数据完整性校验**，而非 PG 映射

3. **没有 object → PG 的 hash 映射**：在 `write_and_wait`、`read_and_wait` 等函数中：
   ```cpp
   // src/osd/osd_stm.cc:175
   _object_rw_lock.lock(request->object_name(), utils::operation_type::WRITE, complete);
   ```
   - Object 直接通过名称访问，未经过 hash 映射到 PG

### 4.3 PG 分配机制

在 [`proto/messages.proto:6-12`](proto/messages.proto:6) 中可以看到：

```protobuf
message CreatePoolRequest{
    string name = 1;
    int32 pgsize = 2;      // PG size (副本数)
    int32 pgcount = 3;     // PG 数量
    string failuredomain = 4;
    string root = 5;
}
```

这说明 **PG 的分配是由 monitor 集中式决定的**，而不是通过分布式 hash 算法自动计算的。

---

## 5. pg_id 生成机制分析

### 5.1 pg_id 来源

从 [`src/monclient/client.cc:241`](src/monclient/client.cc:241) 可以看到：

```cpp
_pg_map.pool_pg_map[pool_id].emplace(pit->pg_id, std::move(pit));
```

PG 信息（包含 pg_id）来自 monitor 节点的 `PGInfo` 消息。

### 5.2 Pool 与 PG 的关系

在 [`src/include/fastblock/monclient/client.h:211`](src/include/fastblock/monclient/client.h:211) 中：

```cpp
std::unordered_map<pool_id_type, std::unordered_map<pg_id_type, std::unique_ptr<utils::pg_info_type>>> pool_pg_map{};
```

这是一个**两层 map 结构**：
- 第一层：pool_id → (第二层 map)
- 第二层：pg_id → pg_info

### 5.3 PGInfo 结构

在 [`proto/messages.proto:89-97`](proto/messages.proto:89) 中：

```protobuf
message PGInfo {
    int32 pgid = 1;              // PG ID
    int64 version = 2;           // PG 版本
    int32 state = 3;             // PG 状态
    uint32 coreindex = 4;        // 分配到的 CPU core 索引
    repeated int32 osdid = 5;    // 参与 PG 的 OSD 列表
    uint32 newcoreindex = 6;     // 新的 core 索引 (迁移时)
    repeated int32 newosdid = 7; // 新的 OSD 列表
}
```

---

## 6. Object_key 设计分析

### 6.1 Object 命名方式

在 [`src/osd/osd_stm.cc:63-75`](src/osd/osd_stm.cc:63) 中可以看到 object 的写入方式：

```cpp
void osd_stm::write_obj(const std::string& obj_name, uint64_t offset, const std::string& data, utils::context *complete){
    std::map<std::string, xattr_val_type> xattr;
    xattr["type"] = blob_type::object;
    xattr["pg"] = get_pg_name();  // 记录所属 PG
    _store.write(xattr, obj_name, offset, buf, data.size(), ...);
}
```

### 6.2 Object 存储结构

在 [`src/localstore/object_store.h:139-140`](src/localstore/object_store.h:139) 中：

```cpp
using container = absl::flat_hash_map<std::string, object>;
```

Object 容器使用 `absl::flat_hash_map`，key 是 object 名称（字符串）。

### 6.3 Object_key 设计结论

**Object 使用自定义字符串名称，而非 UUID：**

1. **名称来源**：由客户端在 write_request 中直接提供
2. **格式**：通常是用户定义的字符串（如块设备对象的逻辑块地址）
3. **唯一性**：需要客户端保证同一 PG 内 object_name 的唯一性

示例（在 [`src/osd/osd_stm.cc:162-164`](src/osd/osd_stm.cc:162)）：
```cpp
SPDK_INFOLOG(osd, "process write_request , pg %lu.%lu object_name %s offset %lu len %lu\n",
             request->pool_id(), request->pg_id(), request->object_name().c_str(), ...);
```

---

## 7. 关键发现总结

| 问题 | 答案 | 代码位置 |
|------|------|----------|
| 是否存在类似 CRUSH 的 hash 算法？ | **否** | 无相关实现 |
| object → PG 映射使用 hash 吗？ | **否** | 直接通过 pool_id + pg_id 指定 |
| PG 数量如何确定？ | 创建 pool 时由 pgcount 指定 | `proto/messages.proto:9` |
| PG 如何分配到 OSD？ | monitor 集中式分配 | `proto/messages.proto:94` |
| PG 如何分配到 CPU shard？ | coreindex 字段指定 | `proto/messages.proto:93` |
| object_key 是 UUID 吗？ | **否，是自定义字符串** | `request->object_name()` |
| PG 标识格式是什么？ | `"{pool_id}.{pg_id}"` | `src/raft/pg_group.cc:26` |

---

## 8. 与 Ceph CRUSH 对比

| 特性 | Ceph CRUSH | FastBlock |
|------|-----------|-----------|
| 算法类型 | 确定性 hash | 无 |
| 计算方式 | `hash(pool_id, pg_id, OSD_weight)` | 查表 |
| 数据分布 | 均匀分布 | 依赖 monitor 分配 |
| 副本放置 | 算法计算 | monitor 配置 |
| 扩展性 | 好（算法决定） | 一般（需重新配置） |

---

## 9. 结论

### 9.1 FastBlock 的设计特点

1. **集中式 PG 管理**：
   - PG 的创建、删除、osd 分配由 monitor 集中控制
   - 不使用分布式 hash 算法

2. **两层映射结构**：
   - 第一层：pool_id → pool 级别管理
   - 第二层：pg_id → PG 级别管理

3. **Object 存储**：
   - object_name 是客户端自定义的字符串
   - 不经过 hash 直接存储到指定 PG

### 9.2 优势与局限

**优势**：
- 实现简单，易于理解
- 映射关系可精确控制
- 故障恢复时可精确指定新位置

**局限**：
- 扩展性受限（PG 重平衡需要重新配置）
- 无法保证数据分布的均匀性
- 需要 monitor 准确计算 PG 分布

---

## 10. 相关文件清单

| 文件路径 | 描述 |
|----------|------|
| `src/osd/partition_manager.cc` | PG 分区管理器实现 |
| `src/osd/partition_manager.h` | PG 分区管理器头文件 |
| `src/raft/pg_group.cc` | PG 组管理实现 |
| `src/raft/pg_group.h` | PG 组管理头文件 |
| `src/osd/osd_stm.cc` | OSD 状态机，object 操作 |
| `src/osd/osd_stm.h` | OSD 状态机头文件 |
| `proto/messages.proto` | 消息协议定义 |
| `src/include/fastblock/monclient/client.h` | Monitor 客户端 |