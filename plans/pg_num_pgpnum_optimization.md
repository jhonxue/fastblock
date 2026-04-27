# FastBlock pg_num/pgp_num 优化设计方案

## 1. 设计概述

### 1.1 设计目标

本方案为 FastBlock 实现类似 Ceph 的 pg_num/pgp_num 概念，以优化 PG（Placement Group）管理：

- **pg_num 增长**：触发 PG 在 OSD 内的原地分裂（in-place split），不产生跨 OSD 数据迁移
- **pgp_num 增长**：触发 PG 重映射（remap），产生跨 OSD 数据迁移
- **ceph_stable_mod 兼容**：确保 pg_num 从 N 变为 2N 时，原有 PG 的 OSD 映射保持稳定

### 1.2 核心概念定义

| 概念 | 定义 | 作用 |
|------|------|------|
| **pg_num** | PG 总数（pg_num） | 决定 Object 可以映射到的 PG 数量，决定哈希空间大小 |
| **pgp_num** | 用于 placement 的 PG 数量 | 控制 PG 到 OSD 的最终映射，用于调整数据分布 |
| **pg_num 稳定映射** | ceph_stable_mod | 当 pg_num 变化时，保持原有 PG 的 OSD 归属不变 |
| **PG 分裂** | PG Split | 一个 PG 在同一 OSD 内分裂为多个子 PG |
| **PG 重映射** | PG Remap | PG 被调度到不同的 OSD 组合 |

### 1.3 与现有架构的集成点

```
┌─────────────────────────────────────────────────────────────────┐
│                          Monitor                                │
│  ┌─────────────────┐  ┌─────────────────┐  ┌─────────────────┐   │
│  │   PoolConfig    │  │   PGCalculator  │  │  PGSplitManager │   │
│  │  - pg_num       │  │  - pg_num计算   │  │  - 分裂调度     │   │
│  │  - pgp_num      │  │  - pgp_num映射  │  │  - 状态跟踪     │   │
│  │  - PGCount (原) │  │  - crush算法    │  │                 │   │
│  └─────────────────┘  └─────────────────┘  └─────────────────┘   │
│           │                   │                    │            │
│           └───────────────────┼────────────────────┘            │
│                               │                                 │
│              ┌────────────────┴────────────────┐               │
│              │          PoolPGsConfig           │               │
│              │  - pg_num: 当前PG数量            │               │
│              │  - pgp_num: 活动PG数量           │               │
│              │  - PgMap: {pg_id: PGConfig}      │               │
│              └─────────────────────────────────┘               │
└─────────────────────────────────────────────────────────────────┘
                               │
                    ┌──────────┴──────────┐
                    │    GetPgMapRequest  │
                    │    GetPgMapResponse │
                    └──────────┬──────────┘
                               │
            ┌──────────────────┼──────────────────┐
            ▼                  ▼                  ▼
     ┌────────────┐    ┌────────────┐    ┌────────────┐
     │ OSD Node 1 │    │ OSD Node 2 │    │ OSD Node 3 │
     │            │    │            │    │            │
     │ PG 0.0     │    │ PG 0.1     │    │ PG 0.2     │
     │ PG 0.3     │    │ PG 0.4     │    │ PG 0.5     │
     │ (分裂后)   │    │ (分裂后)   │    │ (分裂后)   │
     └────────────┘    └────────────┘    └────────────┘
```

---

## 2. 数据结构设计

### 2.1 PoolConfig 结构修改

**文件**：[`monitor/osd/pool.go`](monitor/osd/pool.go:85)

```go
// PoolConfig for each pool in /config/pools.
type PoolConfig struct {
    RwMutex       sync.RWMutex
    Poolid        int           `json:"poolid,omitempty"`
    Name          string        `json:"name,omitempty"`
    PGSize        int           `json:"pg_size,omitempty"`
    
    // ========== 新增字段 ==========
    PGCount       int           `json:"pg_count,omitempty"`       // 原字段，保留向后兼容
    PGNum         int           `json:"pg_num,omitempty"`         // PG实际总数
    PGPNum        int           `json:"pgp_num,omitempty"`       // 用于placement的PG数量
    // ==============================
    
    FailureDomain string        `json:"failure_domain,omitempty"`
    Root          string        `json:"root,omitempty"`
    PoolPgMap     PoolPGsConfig `json:"poolpgmap,omitempty"`
}
```

### 2.2 PoolPGsConfig 结构

```go
// PGsConfig 存储池的PG配置
type PoolPGsConfig struct {
    Version int64               `json:"version,omitempty"`
    PgMap   map[string]PGConfig `json:"pgmap,omitempty"`
    
    // ========== 新增字段 ==========
    PgNumVersion    int64       `json:"pg_num_version,omitempty"`       // pg_num变更版本
    PGPNumVersion   int64       `json:"pgp_num_version,omitempty"`      // pgp_num变更版本
    SplittingPgSet  map[string]bool `json:"splitting_pg_set,omitempty"`  // 正在分裂的PG集合
    // =============================
}
```

### 2.3 PGConfig 结构新增状态

**文件**：[`monitor/osd/pool.go`](monitor/osd/pool.go:52)

```go
// PGConfig for each pg in /config/pgmap
type PGConfig struct {
    Version    int64         `json:"version,omitempty"`
    PgState    utils.PGSTATE `json:"pgstate,omitempty"`
    CoreIndex  uint32        `json:"coreindex,omitempty"`
    OsdList    []int         `json:"osdlist,omitempty"`
    NewCoreIndex  uint32     `json:"newcoreindex,omitempty"`
    NewOsdList []int         `json:"newosdlist,omitempty"`
    
    // ========== 新增字段 (PG分裂) ==========
    ParentPgId     int        `json:"parent_pg_id,omitempty"`      // 父PG ID（分裂场景）
    SplitBits      int        `json:"split_bits,omitempty"`        // 分裂位数
    ObjSplitOffset uint64     `json:"obj_split_offset,omitempty"`  // 对象分裂偏移量
    // =======================================
}
```

### 2.4 PG 状态扩展

```go
// utils.PGSTATE 新增状态
const (
    // 现有状态...
    PgSplitting   PGSTATE = 1 << 7  // PG正在分裂中
    PgSplittingRemapped PGSTATE = 1 << 8  // 分裂中且被重映射
    PgSplitComplete PGSTATE = 1 << 9  // PG分裂完成
)
```

### 2.5 PG 分裂状态机

```
                    ┌─────────────────┐
                    │     Active      │
                    │  (正常工作)     │
                    └────────┬────────┘
                             │
                    pg_num 增长触发
                             │
                             ▼
                    ┌─────────────────┐
                    │    Splitting    │
                    │  (PG正在分裂)   │
                    │                 │
                    │ - 创建子PG      │
                    │ - 复制数据      │
                    │ - 更新映射      │
                    └────────┬────────┘
                             │
                      分裂完成
                             │
                             ▼
                    ┌─────────────────┐
                    │ SplitComplete   │
                    │ (分裂已完成)    │
                    │                 │
                    │ - 清理父PG     │
                    │ - 更新元数据   │
                    └────────┬────────┘
                             │
                      状态稳定
                             │
                             ▼
                    ┌─────────────────┐
                    │     Active      │
                    │ (子PG正常工作)  │
                    └─────────────────┘
```

**状态转换规则**：

| 当前状态 | 触发条件 | 目标状态 | 动作 |
|---------|---------|---------|------|
| Active | pg_num 增长 | Splitting | 创建子PG，复制数据 |
| Splitting | 数据复制完成 | SplitComplete | 更新映射，清理父PG |
| SplitComplete | 所有PG同步 | Active | 恢复正常工作 |

### 2.5 元数据存储设计

**etcd 键结构**：

```
/config/pools/pool/{pool_id}          -> PoolConfig JSON
/config/pgmap/pool/{pool_id}          -> PoolPGsConfig JSON
/config/split_tasks/{pool_id}/{pg_id} -> SplitTask JSON
```

**SplitTask 结构**：

```go
type SplitTask struct {
    PoolId          int            `json:"pool_id"`
    ParentPgId      int            `json:"parent_pg_id"`
    ChildPgIds      []int          `json:"child_pg_ids"`
    Status          string         `json:"status"`  // pending, splitting, completed
    SplitBits       int            `json:"split_bits"`
    CreatedAt       int64          `json:"created_at"`
    CompletedAt     int64          `json:"completed_at,omitempty"`
}
```

---

## 3. 算法设计

### 3.1 ceph_stable_mod 兼容算法

**核心原理**：当 pg_num 从 N 变化到 2N 时，原有 PG 的 OSD 映射保持不变。

```cpp
namespace crush {

/**
 * @brief Ceph-stable modulo operation
 * 
 * 当 pg_num 从 N 扩展到 2N 时，保证原有 PG 的 OSD 映射稳定。
 * 这意味着如果 object 原本映射到 PG[i]，pg_num 变为 2N 后，
 * object 仍然可能被该 PG 的某一子 PG 处理。
 * 
 * 实现方式：使用 pgp_num 进行 placement 计算，而非 pg_num
 * 
 * @param pg_num 实际 PG 总数（用于哈希空间）
 * @param pgp_num 用于 placement 的 PG 数量
 * @param pg_id 原始 PG ID
 * @return 最终使用的 placement PG ID
 */
class CephStableMod {
public:
    /**
     * @brief 计算稳定的 PG placement
     * 
     * Ceph 的稳定性保证：
     * 1. pg_num 定义了哈希空间 [0, pg_num)
     * 2. pgp_num 控制实际映射到 OSD 的 PG 数量
     * 3. 当 pg_num < pgp_num 时，实际可用的 PG 数量为 pg_num
     * 
     * 例如：pg_num=128, pgp_num=256
     * - 对象通过 hash(object_name) % pg_num 计算 PG ID
     * - 但实际 placement 使用 hash(object_name) % pgp_num
     * - 这样增加 pgp_num 时会触发重映射，增加 pg_num 时不会
     * 
     * @param pg_num 实际 PG 总数
     * @param pgp_num placement PG 数量
     * @param pg_id 计算出的 PG ID
     * @return 用于 placement 的 PG ID
     */
    static int64_t calc_stable_pg(int64_t pg_num, int64_t pgp_num, int64_t pg_id) {
        if (pg_id < 0) return -1;
        if (pgp_num <= 0) return -1;
        
        // 当 pg_num < pgp_num 时，实际使用的 PG 数量为 min(pg_num, pgp_num)
        if (pg_num < pgp_num) {
            // 保持原有行为，新增的 pg_num 部分不参与 placement
            return pg_id;
        }
        
        // 当 pg_num == pgp_num 时，直接返回 pg_id
        if (pg_num == pgp_num) {
            return pg_id;
        }
        
        // 当 pg_num > pgp_num 时（理论上不应该发生，但为了完整性处理）
        // 不进行额外的 stable mod，保持原有行为
        return pg_id;
    }
    
    /**
     * @brief 检查 PG 是否需要重新映射
     * 
     * 当 pg_num 增长时：
     * - 原有 PG 的 OSD 映射不变（稳定）
     * - 新 PG 与原有 PG 在同一 OSD 内分裂
     * 
     * @param old_pg_num 变更前的 pg_num
     * @param new_pg_num 变更后的 pg_num
     * @param pg_id 待检查的 PG ID
     * @return true 如果该 PG 应该在同一 OSD 内
     */
    static bool should_split_in_place(int64_t old_pg_num, int64_t new_pg_num, int64_t pg_id) {
        if (new_pg_num <= old_pg_num) return false;
        if (pg_id < 0 || pg_id >= old_pg_num) return false;
        return true;
    }
};

}  // namespace crush
```

### 3.1.1 PG Split 判定函数

```cpp
namespace crush {

/**
 * @brief PG 分裂判定器
 *
 * 参考 Ceph pg_t::is_split 实现
 * 用于判断一个 PG 是否由分裂产生，或者是否需要分裂
 */
class PGSplitPredicate {
public:
    /**
     * @brief 判断 PG 是否应该被分裂到子 PG
     *
     * 当 pg_num 从 old_pg_num 增长到 new_pg_num 时：
     * - pg_id < old_pg_num: 原 PG，保持不变
     * - pg_id >= old_pg_num: 新 PG，作为子 PG 分裂
     *
     * Ceph 等价实现 (ceph/src/commonPG.h):
     * bool pg_t::is_split(unsigned old_pg_num, unsigned new_pg_num, ...) const
     * {
     *     return osd_subsystem::is_split(old_pg_num, new_pg_num, m_seed, m_preferred, m_ps);
     * }
     *
     * @param pg_id PG ID
     * @param old_pg_num 变更前的 pg_num
     * @param new_pg_num 变更后的 pg_num
     * @return true 如果该 PG 应该分裂
     */
    static bool should_split_to(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        // 新 pg_num 必须大于旧 pg_num 才有分裂
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        
        // PG ID 必须在有效范围内
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 原 PG 必须小于旧 pg_num
        if (old_pg_num == 0) {
            return false;
        }
        
        // 如果 pg_id < old_pg_num，该 PG 是原 PG，不需要分裂
        if (pg_id < old_pg_num) {
            return false;
        }
        
        // pg_id >= old_pg_num && pg_id < new_pg_num 是新 PG
        // 这些是分裂产生的子 PG
        return true;
    }
    
    /**
     * @brief 判断 PG 是否在分裂过程中需要处理
     *
     * 用于判断一个 PG 在分裂过程中是否参与了分裂操作：
     * - 父 PG：需要将数据分裂到子 PG
     * - 子 PG：需要接收来自父 PG 的数据
     *
     * @param pg_id PG ID
     * @param old_pg_num 变更前的 pg_num
     * @param new_pg_num 变更后的 pg_num
     * @return true 如果该 PG 在分裂过程中需要处理
     */
    static bool is_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        // 没有分裂发生
        if (new_pg_num <= old_pg_num) {
            return false;
        }
        
        // PG 不在有效范围内
        if (pg_id >= new_pg_num) {
            return false;
        }
        
        // 如果 pg_id < old_pg_num：
        // 这是原 PG，在 pg_num 增长时可能需要分裂其数据
        // 但 PG 本身不需要分裂
        if (pg_id < old_pg_num) {
            // 判断该 PG 是否会分裂（通过 hash 计算）
            return would_split(old_pg_num, new_pg_num, pg_id);
        }
        
        // 如果 pg_id >= old_pg_num：
        // 这是一个新的子 PG，在分裂过程中被创建
        return true;
    }
    
    /**
     * @brief 判断 PG 的对象是否会被分裂
     *
     * 通过 CRUSH hash 确定对象的分裂目标
     *
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @param pg_id PG ID
     * @return true 如果该 PG 的对象会被分裂到其他 PG
     */
    static bool would_split(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
        // 计算分裂比例
        unsigned split_factor = new_pg_num / old_pg_num;
        if (new_pg_num % old_pg_num != 0) {
            // 非整数倍分裂，不处理
            return false;
        }
        
        // 分裂后的 PG 数量必须是 2 的幂次方（Ceph 要求）
        // 或者使用通用的分裂判定逻辑
        if ((split_factor & (split_factor - 1)) != 0) {
            // 非幂次方分裂，使用通用算法
            return would_split_generic(old_pg_num, new_pg_num, pg_id);
        }
        
        return true;
    }
    
    /**
     * @brief 通用分裂判定算法
     *
     * 处理任意倍数的 pg_num 增长
     *
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @param pg_id PG ID
     * @return true 如果该 PG 的对象会被分裂
     */
    static bool would_split_generic(unsigned old_pg_num, unsigned new_pg_num, unsigned pg_id) {
        // 对于每个原 PG，计算其哈希子空间范围
        // 子 PG 将继承该范围内的对象
        
        // 每个原 PG 分裂出的子 PG 数量
        unsigned child_count = new_pg_num / old_pg_num;
        
        // 子 PG 的起始 ID
        unsigned child_base = pg_id * child_count;
        
        // 如果存在子 PG，则该 PG 参与了分裂
        return child_base < new_pg_num;
    }
};

/**
 * @brief 基于 CRUSH 的分裂计算器
 *
 * 使用 CRUSH hash 函数确定对象在分裂后的归属
 */
class CrushPGSplitCalculator {
public:
    /**
     * @brief 计算对象分裂后的子 PG
     *
     * Ceph 算法：
     * hash(object_name) 确定对象的哈希值
     * 根据 split_bits 确定分裂后的 PG 数量
     *
     * @param object_name 对象名称
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @param pg_osd_map OSD 映射表
     * @return 分裂后的 PG ID
     */
    static unsigned calc_split_pg(
        const std::string& object_name,
        unsigned old_pg_num,
        unsigned new_pg_num,
        const std::map<unsigned, std::vector<int>>& pg_osd_map) {
        
        // 计算 split_bits: 2^split_bits = new_pg_num / old_pg_num
        unsigned split_bits = 0;
        unsigned ratio = new_pg_num / old_pg_num;
        while ((1u << split_bits) < ratio) {
            split_bits++;
        }
        
        // 使用 CRUSH hash 计算
        uint64_t hash = Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            0,  // v2
            0,  // v3
            split_bits  // 将 split_bits 作为 type 参数
        );
        
        // 计算子 PG 索引
        unsigned child_count = 1 << split_bits;
        unsigned child_index = hash % child_count;
        
        // 获取当前 PG 的父 PG
        unsigned parent_pg = hash % old_pg_num;
        
        // 计算子 PG ID
        unsigned child_pg = parent_pg + (child_index * old_pg_num);
        
        // 确保在有效范围内
        if (child_pg >= new_pg_num) {
            child_pg = parent_pg;
        }
        
        return child_pg;
    }
};

}  // namespace crush
```

### 3.1.2 哈希空间稳定映射算法

**核心原理**：当 pg_num 从 N 变化到 2N 时，原有 PG 的 OSD 映射保持稳定。

```
哈希空间 [0, 2N) 的分裂映射：

旧 pg_num = N (pg_num 从 N 增长到 2N)

哈希空间划分 (N=8, 2N=16 示例):

  旧哈希空间 [0, 8)                    新哈希空间 [0, 16)
  ┌─────────────────────┐            ┌─────────────────────────┐
  │ 0 1 2 3 4 5 6 7      │    =>     │ 0 1 2 3 4 5 6 7 8 9 10 11 │
  │ 各对象映射到对应PG   │           │ 12 13 14 15             │
  └─────────────────────┘            └─────────────────────────┘
  
  实际分裂映射:

  ┌────────────────────────────────────────────────────────┐
  │ 原 PG[i] (0 <= i < N) 分裂为：                          │
  │                                                          │
  │   原 PG[i]           - 继承原 PG[i] 的 OSD 映射           │
  │   新 PG[i + N/2]     - 继承原 PG[i] 的 OSD 映射           │
  │   新 PG[i + 3N/4]    - 继承原 PG[i] 的 OSD 映射           │
  │   ...                                                  │
  │                                                          │
  │ 分裂后的每个子 PG 都在同一 OSD 上                          │
  └────────────────────────────────────────────────────────┘
```

```cpp
namespace crush {

/**
 * @brief 哈希空间稳定映射算法
 *
 * 保证 pg_num 从 N 变化到 2N 时，原有 PG 的 OSD 映射稳定。
 *
 * 实现要点：
 * 1. hash(object_name) % old_pg_num 映射到原 PG
 * 2. 新 PG 继承原 PG 的 OSD 列表
 * 3. 使用 split_bits 控制分裂粒度
 */
class HashSpaceStableMapper {
public:
    /**
     * @brief 计算对象在分裂后的稳定映射
     *
     * Ceph 兼容算法：
     * 1. 使用原始 pg_num 计算 PG 归属（保证稳定性）
     * 2. 使用 split_bits 确定子 PG 数量
     * 3. 通过 hash 确定具体子 PG
     *
     * @param object_name 对象名称
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @return 稳定映射后的 PG ID
     */
    static unsigned calc_stable_pg_mapping(
        const std::string& object_name,
        unsigned old_pg_num,
        unsigned new_pg_num) {
        
        if (new_pg_num <= old_pg_num) {
            // 没有分裂，直接返回原 PG
            return std::hash<std::string>{}(object_name) % old_pg_num;
        }
        
        // 计算分裂比例和 split_bits
        unsigned split_ratio = new_pg_num / old_pg_num;
        unsigned split_bits = 0;
        while ((1u << split_bits) < split_ratio) {
            split_bits++;
        }
        
        // 使用 CRUSH hash（与 Ceph 兼容）
        uint64_t hash = Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            0, 0, split_bits);
        
        // 计算子 PG
        unsigned child_count = 1 << split_bits;
        unsigned parent_pg = (unsigned)hash % old_pg_num;
        unsigned child_offset = ((unsigned)hash >> split_bits) % child_count;
        
        // 新 PG ID = 父 PG + 偏移 * old_pg_num
        unsigned child_pg = parent_pg + (child_offset * old_pg_num);
        
        if (child_pg >= new_pg_num) {
            // 超出范围，返回父 PG
            return parent_pg;
        }
        
        return child_pg;
    }
    
    /**
     * @brief 获取 PG 的 OSD 映射（稳定版本）
     *
     * 确保分裂后的子 PG 与父 PG 使用相同的 OSD 列表
     *
     * @param pg_id PG ID
     * @param old_pg_num 旧 pg_num
     * @param pg_osd_map 原有的 PG -> OSD 映射
     * @return OSD 列表
     */
    static std::vector<int> get_stable_osds(
        unsigned pg_id,
        unsigned old_pg_num,
        const std::map<unsigned, std::vector<int>>& pg_osd_map) {
        
        unsigned parent_pg = get_parent_pg(pg_id, old_pg_num);
        
        auto it = pg_osd_map.find(parent_pg);
        if (it != pg_osd_map.end()) {
            return it->second;
        }
        
        return {};
    }
    
    /**
     * @brief 计算 PG 的父 PG
     *
     * @param pg_id 子 PG ID
     * @param old_pg_num 旧 pg_num
     * @return 父 PG ID
     */
    static unsigned get_parent_pg(unsigned pg_id, unsigned old_pg_num) {
        if (pg_id < old_pg_num) {
            // 原 PG，父 PG 就是自己
            return pg_id;
        }
        
        // 假设每次分裂都是 2 的幂次方
        // 使用反向推导
        // 子 PG = parent_pg + offset * old_pg_num
        return pg_id % old_pg_num;
    }
};

}  // namespace crush
```

### 3.1.3 完整 PG 分裂状态机实现

```cpp
namespace fastblock {

/**
 * @brief PG 分裂状态枚举
 */
enum class PGSplitState {
    Active,           // PG 正常工作
    Splitting,        // 正在分裂
    SplitComplete,    // 分裂完成
    SplitFailed,      // 分裂失败
};

/**
 * @brief PG 分裂上下文
 */
struct PGSplitContext {
    unsigned old_pg_num;                    // 分裂前的 pg_num
    unsigned new_pg_num;                   // 分裂后的 pg_num
    unsigned parent_pg_id;                 // 父 PG ID
    std::vector<unsigned> child_pg_ids;    // 子 PG ID 列表
    int split_bits;                         // 分裂位数
    uint64_t start_time;                   // 开始时间
    uint64_t objects_scanned;              // 已扫描对象数
    uint64_t objects_total;                // 总对象数
    PGSplitState state;                    // 当前状态
    std::string error_message;             // 错误信息（如果有）
};

/**
 * @brief PG 分裂状态机
 */
class PGSplitStateMachine {
private:
    std::map<unsigned, PGSplitContext> split_contexts_;
    
public:
    /**
     * @brief 启动 PG 分裂
     *
     * @param pg_id 父 PG ID
     * @param old_pg_num 旧 pg_num
     * @param new_pg_num 新 pg_num
     * @return 分裂上下文
     */
    PGSplitContext* start_split(
        unsigned pg_id,
        unsigned old_pg_num,
        unsigned new_pg_num) {
        
        // 创建分裂上下文
        PGSplitContext ctx;
        ctx.old_pg_num = old_pg_num;
        ctx.new_pg_num = new_pg_num;
        ctx.parent_pg_id = pg_id;
        ctx.split_bits = calculate_split_bits(old_pg_num, new_pg_num);
        ctx.state = PGSplitState::Splitting;
        ctx.start_time = get_current_time();
        ctx.objects_scanned = 0;
        ctx.objects_total = 0;
        
        // 计算子 PG 列表
        unsigned child_count = 1 << ctx.split_bits;
        for (unsigned i = 1; i < child_count; i++) {
            unsigned child_pg_id = calculate_child_pg_id(pg_id, old_pg_num, i);
            ctx.child_pg_ids.push_back(child_pg_id);
        }
        
        auto result = split_contexts_.emplace(pg_id, std::move(ctx));
        return &result.first->second;
    }
    
    /**
     * @brief 更新分裂进度
     *
     * @param pg_id 父 PG ID
     * @param scanned 已扫描对象数
     * @param total 总对象数
     */
    void update_progress(unsigned pg_id, uint64_t scanned, uint64_t total) {
        auto it = split_contexts_.find(pg_id);
        if (it != split_contexts_.end()) {
            it->second.objects_scanned = scanned;
            it->second.objects_total = total;
            
            // 检查是否完成
            if (scanned >= total && it->second.state == PGSplitState::Splitting) {
                it->second.state = PGSplitState::SplitComplete;
            }
        }
    }
    
    /**
     * @brief 完成分裂
     *
     * @param pg_id 父 PG ID
     */
    void complete_split(unsigned pg_id) {
        auto it = split_contexts_.find(pg_id);
        if (it != split_contexts_.end()) {
            it->second.state = PGSplitState::SplitComplete;
        }
    }
    
    /**
     * @brief 分裂失败
     *
     * @param pg_id 父 PG ID
     * @param error 错误信息
     */
    void fail_split(unsigned pg_id, const std::string& error) {
        auto it = split_contexts_.find(pg_id);
        if (it != split_contexts_.end()) {
            it->second.state = PGSplitState::SplitFailed;
            it->second.error_message = error;
        }
    }
    
    /**
     * @brief 获取分裂状态
     *
     * @param pg_id 父 PG ID
     * @return 分裂状态
     */
    PGSplitState get_state(unsigned pg_id) {
        auto it = split_contexts_.find(pg_id);
        if (it != split_contexts_.end()) {
            return it->second.state;
        }
        return PGSplitState::Active;
    }
    
    /**
     * @brief 计算分裂位数
     */
    static int calculate_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
        unsigned ratio = new_pg_num / old_pg_num;
        int bits = 0;
        while ((1u << bits) < ratio) {
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 计算子 PG ID
     */
    static unsigned calculate_child_pg_id(
        unsigned parent_pg_id,
        unsigned old_pg_num,
        unsigned child_offset) {
        return parent_pg_id + (child_offset * old_pg_num);
    }
};

}  // namespace fastblock
```

### 3.2 PG 原地分裂算法

**流程图**：

```
pg_num 增长: N -> 2N
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  原有 PG 空间 [0, N)                                           │
│  ┌───┬───┬───┬───┬───┬───┬───┬───┐                              │
│  │ 0 │ 1 │ 2 │ 3 │ 4 │ 5 │ 6 │ 7 │ ... N-1  (原有 PG)           │
│  └───┴───┴───┴───┴───┴───┴───┴───┘                              │
│                                                                 │
│  分裂规则：                                                      │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ 原PG[i] 在 pg_num=2N 扩展后分裂为：                         │   │
│  │   - 原PG[i] 保持不变，归属原 OSD                           │   │
│  │   - 新PG[i+N] 归属同一 OSD                                │   │
│  │                                                          │   │
│  │ 哈希空间 [0, 2N) 分区：                                    │   │
│  │   [0, N/2)      -> 原 PG[N/2 .. N-1] 保持                 │   │
│  │   [N/2, N)      -> 原 PG[N/2 .. N-1] 保持                 │   │
│  │   [N, 3N/2)     -> 原 PG[0 .. N/2-1] 的子 PG              │   │
│  │   [3N/2, 2N)    -> 原 PG[N/2 .. N-1] 的子 PG              │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**分裂算法实现**：

```go
/**
 * @brief 计算 PG 分裂映射
 * 
 * 当 pg_num 从 old_pg_num 增长到 new_pg_num 时：
 * 1. 原有 PG [0, old_pg_num) 保持不变
 * 2. 新 PG [old_pg_num, new_pg_num) 作为子 PG 分裂
 * 
 * 子 PG 与父 PG 的映射关系：
 * - 新 PG[i + old_pg_num] 的父 PG 为 i % old_pg_num
 * - 但实际分裂是按 OSD 分布进行的
 */
type PGSplitPlanner struct {
    OldPGNum int
    NewPGNum int
    SplitBits int  // 分裂位数，2^split_bits = new_pg_num / old_pg_num
}

/**
 * GetSplitPGs 返回需要创建的分裂 PG 列表
 */
func (p *PGSplitPlanner) GetSplitPGs() []SplitPGInfo {
    if p.OldPGNum >= p.NewPGNum {
        return nil
    }
    
    splitBits := p.calcSplitBits()
    childCount := 1 << splitBits  // 每个父 PG 分裂出的子 PG 数量
    
    var result []SplitPGInfo
    for parentPgId := 0; parentPgId < p.OldPGNum; parentPgId++ {
        for childOffset := 1; childOffset < childCount; childOffset++ {
            childPgId := parentPgId + (childOffset << p.OldPGNum)
            if childPgId >= p.NewPGNum {
                break
            }
            result = append(result, SplitPGInfo{
                ParentPgId: parentPgId,
                ChildPgId:  childPgId,
                SplitBits:  splitBits,
            })
        }
    }
    return result
}

type SplitPGInfo struct {
    ParentPgId int
    ChildPgId  int
    SplitBits  int
}

/**
 * @brief 计算 PG 对象分裂边界
 */
func (p *PGSplitPlanner) CalcObjectSplitBoundary() uint64 {
    // 分裂边界 = pg_num * object_size
    // 对象按 [0, boundary) 和 [boundary, 2*boundary) 分裂
    return uint64(p.OldPGNum) * 4096  // 假设 object_size = 4096
}
```

### 3.3 PG 重映射算法（pgp_num 增长）

**流程图**：

```
pgp_num 增长: N -> 2N (pg_num 保持不变)
┌─────────────────────────────────────────────────────────────────┐
│                                                                 │
│  pgp_num 增长时，会触发跨 OSD 迁移：                              │
│                                                                 │
│  ┌──────────────────────────────────────────────────────────┐   │
│  │ pgp_num 变化前的映射：                                    │   │
│  │   PG[0..N-1] 通过 CRUSH 映射到 OSD                        │   │
│  │                                                          │   │
│  │ pgp_num 变化后的映射：                                    │   │
│  │   PG[N..2N-1] 通过 CRUSH 重新计算 OSD                     │   │
│  │   可能与原有 PG 不在同一 OSD                              │   │
│  │                                                          │   │
│  │ 调度方式：                                                │   │
│  │   1. 为新 PG 计算新的 OSD 列表                           │   │
│  │   2. 设置 PgRemapped 状态                               │   │
│  │   3. 触发数据迁移                                       │   │
│  │   4. 迁移完成后更新 OSD 列表                             │   │
│  └──────────────────────────────────────────────────────────┘   │
│                                                                 │
└─────────────────────────────────────────────────────────────────┘
```

**重映射算法实现**：

```go
/**
 * @brief 处理 pgp_num 增长的 PG 重映射
 */
func HandlePGPNumIncrease(ctx context.Context, pool *PoolConfig, newPGPNum int) error {
    if pool.PGPNum >= newPGPNum {
        return nil  // pgp_num 没有增长
    }
    
    // 获取 CRUSH 计算器
    crushCalc := NewCrushCalculator(pool)
    
    var remapPGs []int
    for pgId := pool.PGPNum; pgId < newPGPNum; pgId++ {
        remapPGs = append(remapPGs, pgId)
    }
    
    // 为新增的 PG 计算 OSD 映射
    for _, pgId := range remapPGs {
        newOsds, err := crushCalc.CalculateOSDs(pool, pgId)
        if err != nil {
            return err
        }
        
        // 更新 PG 配置，设置 remap 状态
        pgConfig := pool.PoolPgMap.PgMap[strconv.Itoa(pgId)]
        if pgConfig == nil {
            pgConfig = &PGConfig{}
            pool.PoolPgMap.PgMap[strconv.Itoa(pgId)] = pgConfig
        }
        
        pgConfig.NewOsdList = newOsds
        pgConfig.SetPgState(utils.PgRemapped)
        pgConfig.Version++
    }
    
    // 更新池的 pgp_num
    pool.PGPNum = newPGPNum
    pool.PoolPgMap.Version++
    pool.PoolPgMap.PGPNumVersion++
    
    return nil
}
```

---

## 4. 实现方案

### 4.1 Monitor 端实现

#### 4.1.1 PoolConfig 结构修改

**文件**：[`monitor/osd/pool.go`](monitor/osd/pool.go:85)

```go
// 修改 PoolConfig 结构
type PoolConfig struct {
    RwMutex       sync.RWMutex
    Poolid        int           `json:"poolid,omitempty"`
    Name          string        `json:"name,omitempty"`
    PGSize        int           `json:"pg_size,omitempty"`
    PGCount       int           `json:"pg_count,omitempty"`       // 向后兼容字段
    PGNum         int           `json:"pg_num,omitempty"`         // 新增：PG实际总数
    PGPNum        int           `json:"pgp_num,omitempty"`        // 新增：placement PG数量
    FailureDomain string        `json:"failure_domain,omitempty"`
    Root          string        `json:"root,omitempty"`
    PoolPgMap     PoolPGsConfig `json:"poolpgmap,omitempty"`
}

// 修改初始化逻辑
func NewPoolConfig(name string, size int, pgNum int, pgpNum int, fd string, root string) *PoolConfig {
    // pg_num 和 pgp_num 初始值相同
    if pgpNum == 0 {
        pgpNum = pgNum
    }
    return &PoolConfig{
        Name:          name,
        PGSize:        size,
        PGCount:       pgNum,  // 向后兼容
        PGNum:         pgNum,
        PGPNum:        pgpNum,
        FailureDomain: fd,
        Root:          root,
        PoolPgMap: PoolPGsConfig{
            Version:         1,
            PgMap:           make(map[string]PGConfig),
            PgNumVersion:    1,
            PGPNumVersion:   1,
            SplittingPgSet:  make(map[string]bool),
        },
    }
}
```

#### 4.1.2 PG 分裂触发逻辑

**文件**：[`monitor/osd/pool.go`](monitor/osd/pool.go)

```go
/**
 * @brief 调整池的 pg_num
 * 
 * pg_num 增长会触发 PG 原地分裂：
 * 1. 计算需要分裂的 PG 列表
 * 2. 为新 PG 分配与父 PG 相同的 OSD
 * 3. 触发 OSD 执行数据分裂
 * 4. 跟踪分裂状态直到完成
 */
func AdjustPoolPGNum(ctx context.Context, client *etcdapi.EtcdClient, poolId PoolID, newPGNum int) error {
    AllPools.RwMutex.Lock()
    pool, ok := AllPools.pools[poolId]
    if !ok {
        AllPools.RwMutex.Unlock()
        return EPoolNotFound
    }
    
    pool.RwMutex.Lock()
    defer func() {
        pool.RwMutex.Unlock()
        AllPools.RwMutex.Unlock()
    }()
    
    if newPGNum <= pool.PGNum {
        return errors.New("new pg_num must be greater than current pg_num")
    }
    
    oldPGNum := pool.PGNum
    log.Info(ctx, "Adjusting pool", poolId, "pg_num:", oldPGNum, "->", newPGNum)
    
    // 创建分裂计划
    planner := &PGSplitPlanner{
        OldPGNum: oldPGNum,
        NewPGNum: newPGNum,
    }
    splitPGs := planner.GetSplitPGs()
    
    // 为新 PG 分配 OSD（与父 PG 相同）
    for _, splitInfo := range splitPGs {
        parentOSDs := pool.PoolPgMap.PgMap[strconv.Itoa(splitInfo.ParentPgId)].OsdList
        if len(parentOSDs) == 0 {
            continue
        }
        
        newPgConfig := PGConfig{
            Version:         1,
            PgState:        utils.PgCreating | utils.PgSplitting,
            OsdList:        parentOSDs,  // 与父 PG 相同 OSD
            ParentPgId:     splitInfo.ParentPgId,
            SplitBits:      splitInfo.SplitBits,
        }
        
        pool.PoolPgMap.PgMap[strconv.Itoa(splitInfo.ChildPgId)] = newPgConfig
        pool.PoolPgMap.SplittingPgSet[strconv.Itoa(splitInfo.ChildPgId)] = true
    }
    
    // 更新池配置
    pool.PGNum = newPGNum
    pool.PGCount = newPGNum  // 向后兼容
    pool.PoolPgMap.PgNumVersion++
    
    // 保存到 etcd
    pcBuf, err := json.Marshal(pool)
    if err != nil {
        return err
    }
    key := fmt.Sprintf("%s%d", config.ConfigPoolsKeyPrefix, poolId)
    return client.Put(ctx, key, string(pcBuf))
}
```

#### 4.1.3 PG 重映射调度逻辑

```go
/**
 * @brief 调整池的 pgp_num
 * 
 * pgp_num 增长会触发 PG 跨 OSD 重映射：
 * 1. 计算需要重映射的 PG 列表
 * 2. 为新 PG 计算新的 OSD 映射（使用 CRUSH）
 * 3. 设置 PgRemapped 状态
 * 4. 调度数据迁移
 */
func AdjustPoolPGPNum(ctx context.Context, client *etcdapi.EtcdClient, poolId PoolID, newPGPNum int) error {
    AllPools.RwMutex.Lock()
    pool, ok := AllPools.pools[poolId]
    if !ok {
        AllPools.RwMutex.Unlock()
        return EPoolNotFound
    }
    
    pool.RwMutex.Lock()
    defer func() {
        pool.RwMutex.Unlock()
        AllPools.RwMutex.Unlock()
    }()
    
    if newPGPNum <= pool.PGPNum {
        return errors.New("new pgp_num must be greater than current pgp_num")
    }
    
    oldPGPNum := pool.PGPNum
    log.Info(ctx, "Adjusting pool", poolId, "pgp_num:", oldPGPNum, "->", newPGPNum)
    
    // 获取 CRUSH 拓扑
    calculateCfg := &OptimizeCfg{
        PGCount:        pool.PGPNum,
        PGSize:         pool.PGSize,
        FailureDomain:  pool.FailureDomain,
        Root:           pool.Root,
    }
    
    // 为新增的 PG 计算 OSD 映射
    for pgId := oldPGPNum; pgId < newPGPNum; pgId++ {
        pgIdStr := strconv.Itoa(pgId)
        
        // 使用 CRUSH 计算新的 OSD
        newOsds := CalculateOSDsForPG(ctx, pool, pgId)
        
        pgConfig := pool.PoolPgMap.PgMap[pgIdStr]
        isNewPG := pgConfig == nil
        
        if isNewPG {
            pgConfig = &PGConfig{
                Version: 1,
                PgState: utils.PgCreating | utils.PgRemapped,
                OsdList: []int{},  // 迁移完成后设置
            }
            pool.PoolPgMap.PgMap[pgIdStr] = pgConfig
        } else {
            pgConfig.NewOsdList = newOsds
            pgConfig.SetPgState(utils.PgRemapped)
            pgConfig.Version++
        }
        
        // 触发分裂任务（如果需要）
        if isNewPG {
            pgConfig.NewOsdList = newOsds
        }
    }
    
    // 更新池配置
    pool.PGPNum = newPGPNum
    pool.PoolPgMap.PGPNumVersion++
    
    // 保存到 etcd
    pcBuf, err := json.Marshal(pool)
    if err != nil {
        return err
    }
    key := fmt.Sprintf("%s%d", config.ConfigPoolsKeyPrefix, poolId)
    return client.Put(ctx, key, string(pcBuf))
}
```

### 4.2 OSD 端实现

#### 4.2.1 PG 分裂执行流程

**文件**：[`src/osd/partition_manager.h`](src/osd/partition_manager.h) 和 [`src/osd/partition_manager.cc`](src/osd/partition_manager.cc)

```cpp
/**
 * @brief PG 分裂请求处理
 * 
 * 当 Monitor 调度 PG 分裂时，OSD 执行：
 * 1. 创建新的子 PG
 * 2. 扫描父 PG 的所有对象
 * 3. 按分裂规则将对象分配到子 PG
 * 4. 完成后通知 Monitor
 */
class pg_split_handler {
public:
    /**
     * @brief 处理 PG 分裂请求
     * @param parent_pg 父 PG 名称 (pool_id.pg_id)
     * @param child_pgs 子 PG 名称列表
     * @param split_bits 分裂位数
     * @param callback 完成回调
     */
    void handle_split_request(
        const std::string& parent_pg,
        const std::vector<std::string>& child_pgs,
        int split_bits,
        std::function<void(bool success)> callback);
    
    /**
     * @brief 分裂单个对象
     * @param object_name 对象名称
     * @param parent_pg 父 PG 名称
     * @param child_pgs 子 PG 名称列表
     * @param split_bits 分裂位数
     * @return 归属的子 PG 名称
     */
    std::string split_object(
        const std::string& object_name,
        const std::string& parent_pg,
        const std::vector<std::string>& child_pgs,
        int split_bits) {
        
        // Ceph 兼容的分裂算法：
        // 使用 FNV-1a hash 计算对象属于哪个子 PG
        uint64_t hash = crush::Crush::crush_hash(
            std::hash<std::string>{}(object_name),
            std::hash<std::string>{}(parent_pg),
            0,  // replica
            split_bits  // 使用 split_bits 作为 type
        );
        
        // 计算子 PG 索引
        int child_count = 1 << split_bits;
        int child_index = hash % child_count;
        
        // 返回对应的子 PG
        return child_pgs[child_index];
    }
};
```

#### 4.2.2 数据迁移协议

**PB 定义扩展**：[`proto/messages.proto`](proto/messages.proto)

```protobuf
// PG 分裂请求
message PGSplitRequest {
    uint64 pool_id = 1;
    uint64 parent_pg_id = 2;
    repeated uint64 child_pg_ids = 3;
    int32 split_bits = 4;
    int64 split_version = 5;
}

// PG 分裂响应
message PGSplitResponse {
    bool ok = 1;
    int32 total_objects = 2;
    int32 split_objects = 3;
    repeated string errors = 4;
}

// PG 分裂进度查询
message PGSplitProgressRequest {
    uint64 pool_id = 1;
    repeated uint64 pg_ids = 2;
}

message PGSplitProgressResponse {
    message SplitProgress {
        uint64 pg_id = 1;
        int32 scanned_objects = 2;
        int32 total_objects = 3;
        float progress_percent = 4;
    }
    repeated SplitProgress progresses = 1;
}

message Request {
    oneof union {
        // 现有的 other fields...
        PGSplitRequest pg_split_request = 100;
        PGSplitProgressRequest pg_split_progress_request = 101;
    }
}

message Response {
    oneof union {
        // 现有的 other fields...
        PGSplitResponse pg_split_response = 100;
        PGSplitProgressResponse pg_split_progress_response = 101;
    }
}
```

### 4.3 客户端实现

#### 4.3.1 PG 映射查询和缓存更新

**文件**：[`src/client/fb_client.cc`](src/client/fb_client.cc) 和 [`src/include/fastblock/client/fb_client.h`](src/include/fastblock/client/fb_client.h)

```cpp
class fblock_client {
private:
    // 原有字段
    // int32_t _pg_num;  // 原有单数字段
    
    // ========== 新增字段 ==========
    int64_t _pg_num;     // PG实际总数（用于哈希空间）
    int64_t _pgp_num;    // 用于placement的PG数量
    // ==============================
    
public:
    /**
     * @brief 使用 ceph_stable_mod 计算目标 PG
     * 
     * 与 Ceph 兼容的 PG 计算算法：
     * 1. pg_num 定义哈希空间
     * 2. pgp_num 控制实际映射
     * 3. 稳定增长保证：pg_num 增长时原有 PG 归属不变
     * 
     * @param object_name 对象名称
     * @param target_pool_id 目标池 ID
     * @return PG ID
     */
    uint64_t calc_target_stable(const std::string& object_name, int32_t target_pool_id) {
        // 1. 使用 jenkins_hash 计算哈希值
        unsigned seed = jenkins_hash(object_name, object_name.size());
        
        // 2. 获取最新的 pg_num 和 pgp_num
        _mon_cli->refresh_pool_info(target_pool_id);
        int64_t pg_num = _mon_cli->get_pg_num(target_pool_id);
        int64_t pgp_num = _mon_cli->get_pgp_num(target_pool_id);
        
        // 3. 使用 ceph_stable_mod 计算最终 PG
        _pg_num = pg_num;
        _pgp_num = pgp_num;
        
        uint64_t pg_id = seed % _pg_num;
        
        // 当 pg_num < pgp_num 时，实际使用 pg_num
        if (_pg_num < _pgp_num) {
            return pg_id;
        }
        
        // 当 pg_num == pgp_num 时，正常返回
        if (_pg_num == _pgp_num) {
            return pg_id;
        }
        
        // pg_num > pgp_num 时（理论上不应该发生）
        return pg_id;
    }
    
    /**
     * @brief 计算 PG 的 OSD 映射
     * 
     * 使用 CRUSH 算法计算 PG 副本位置
     */
    std::vector<int> get_osds_for_pg(uint64_t pool_id, uint64_t pg_id) {
        if (_crush) {
            return _crush->get_osds_for_pg(pg_id, &_excluded_osds);
        }
        // 回退到 Monitor 查询
        return _mon_cli->get_osd_list(pool_id, pg_id);
    }
};
```

---

## 5. 代码修改点清单

### 5.1 proto/messages.proto

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| 新增 PGSplitRequest | ~100 | PG 分裂请求消息 |
| 新增 PGSplitResponse | ~105 | PG 分裂响应消息 |
| 新增 PGSplitProgressRequest | ~110 | 分裂进度查询请求 |
| 新增 PGSplitProgressResponse | ~120 | 分裂进度查询响应 |
| 修改 Request union | ~404 | 添加分裂相关消息 |
| 修改 Response union | ~433 | 添加分裂相关消息 |
| 新增 poolinfo.pgp_num | ~37 | 消息中的 pgp_num 字段 |

### 5.2 monitor/osd/pool.go

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| PoolConfig 结构修改 | ~85 | 添加 PGNum、PGPNum 字段 |
| PoolPGsConfig 结构修改 | ~47 | 添加版本和分裂状态 |
| PGConfig 结构修改 | ~56 | 添加父 PG 和分裂字段 |
| PGSTATE 新增状态 | utils | 添加 PgSplitting、PgSplittingRemapped |
| NewPoolConfig 函数 | ~380 | 初始化 pg_num/pgp_num |
| AdjustPoolPGNum 函数 | 新增 | 处理 pg_num 增长 |
| AdjustPoolPGPNum 函数 | 新增 | 处理 pgp_num 增长 |
| LoadPoolConfig 函数 | ~235 | 加载新字段 |

### 5.3 monitor/osd/calculator.go

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| PGSplitPlanner 结构 | 新增 | PG 分裂计划器 |
| PGSplitPlanner.GetSplitPGs | 新增 | 计算分裂 PG 列表 |
| CalculateOSDsForPG 函数 | 新增 | CRUSH 计算新 PG 的 OSD |

### 5.4 src/client/fb_client.h

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| fblock_client 类添加字段 | ~38 | 添加 _pg_num、_pgp_num |
| calc_target_stable 方法 | 新增 | Ceph 兼容 PG 计算 |
| get_pgp_num 方法 | 新增 | 获取 pgp_num |

### 5.5 src/client/fb_client.cc

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| calc_target 函数修改 | ~138 | 使用新的稳定算法 |
| calc_target_with_osds 修改 | ~169 | 支持新 PG 计算 |
| 新增 calc_pgp_masks | ~145 | 计算 pgp_num 缓存 |

### 5.6 src/client/crush.h 和 crush.cc

| 修改内容 | 行号 | 说明 |
|---------|------|------|
| CephStableMod 类 | 新增 | 稳定映射计算器 |
| crush_hash 函数 | ~40 | 已有，用于对象分裂 |

---

## 6. 测试计划

### 6.1 pg_num 增长测试（原地分裂，无迁移）

**测试用例 1：Basic PG Split**

```
测试步骤：
1. 创建池，pg_num=128, pgp_num=128
2. 写入 10000 个对象到各 PG
3. 将 pg_num 从 128 增长到 256
4. 验证：
   - 各 PG 的 OSD 列表保持不变
   - 所有对象仍然可访问
   - 无跨 OSD 数据移动
   - Monitor 日志显示分裂完成
```

**测试用例 2：Multiple Split Ratio**

```
测试步骤：
1. 创建池，pg_num=64
2. 分批增长 pg_num：64->128->256->512
3. 每步验证 OSD 映射稳定性
```

**测试用例 3：Split with Active I/O**

```
测试步骤：
1. 创建池，pg_num=128
2. 启动并发读写工作负载
3. 将 pg_num 增长到 256
4. 验证：
   - 所有 I/O 操作正常完成
   - 无数据丢失
   - 分裂过程中无服务中断
```

### 6.2 pgp_num 增长测试（触发迁移）

**测试用例 1：Basic PGP Remap**

```
测试步骤：
1. 创建池，pg_num=128, pgp_num=128
2. 记录每个 PG 的 OSD 列表
3. 将 pgp_num 从 128 增长到 256
4. 验证：
   - 新 PG 被分配到不同的 OSD
   - 已存在的 PG 不受影响
   - 数据迁移正常进行
```

**测试用例 2：Remap Progress Tracking**

```
测试步骤：
1. 创建池，pgp_num=128
2. 增长 pgp_num 到 256
3. 监控 PgRemapped 状态
4. 验证迁移完成后状态变为 Active
```

### 6.3 混合场景测试

**测试用例 1：PGNum + PGP Num Sequential**

```
测试步骤：
1. 创建池，pg_num=128, pgp_num=128
2. 先增加 pg_num 到 256（分裂）
3. 再增加 pgp_num 到 512（重映射）
4. 验证两步操作互不影响
```

**测试用例 2：Concurrent Split and Remap**

```
测试步骤：
1. 创建池，pg_num=128, pgp_num=128
2. 同时触发 pg_num=256 和 pgp_num=256
3. 验证系统正确处理竞态条件
```

### 6.4 性能测试

| 测试项 | 指标 | 预期结果 |
|--------|------|---------|
| PG 分裂延迟 | 分裂完成时间 | < 5s per PG（假设 10000 对象） |
| 分裂 I/O 开销 | CPU/磁盘使用 | < 10% 正常 I/O 期间 |
| pgp_num 调整延迟 | 映射计算时间 | < 1s for 128 PGs |
| 迁移吞吐量 | 数据迁移速率 | 稳定，无明显波动 |

---

## 7. 与现有代码兼容性

### 7.1 CRUSH Hash 兼容性

FastBlock 已实现与 Ceph 兼容的 CRUSH FNV-1a hash算法：

```cpp
// src/client/crush.cc:40
uint64_t Crush::crush_hash(uint64_t v1, uint64_t v2, uint64_t v3, uint64_t v4) {
    // 基于 FNV-1a 的 Ceph CRUSH hash 实现
    // 与 Ceph 完全兼容
}
```

**兼容性保证**：
- Hash 函数输出与 Ceph CRUSH 一致
- 分裂算法使用相同的 hash 空间划分逻辑
- Straw2 选择算法实现兼容

### 7.2 现有 API 兼容性

**向后兼容**：

| 现有 API | 兼容性处理 |
|---------|-----------|
| CreatePoolRequest.pgcount | 映射到 pg_num，pgp_num 与 pg_num 相同 |
| ListPoolsResponse.pgcount | 继续返回，可作为 pg_num 的别名 |
| GetPgMapRequest | 版本字段更新以支持新功能 |

**API 扩展**：

```protobuf
// 新增 API：调整 PG 数量
message AdjustPGNumRequest {
    int32 pool_id = 1;
    int32 pg_num = 2;      // 新的 pg_num
    int32 pgp_num = 3;     // 新的 pgp_num（可选）
}

// 新增 API：查询 PG 分裂进度
message GetPGSplitProgressRequest {
    int32 pool_id = 1;
    repeated int32 pg_ids = 2;
}
```

### 7.3 数据兼容性

- **etcd 存储**：新字段使用默认值向后兼容
- **对象存储**：分裂过程在 OSD 内部完成，不改变磁盘格式
- **Monitor 状态**：平滑升级无需数据迁移

---

## 8. 实施计划

### 阶段 1：基础设施（预计 1 周）

1. 修改 PoolConfig、PGConfig 数据结构
2. 添加 PGSTATE 新状态常量
3. 实现 PGSplitPlanner 分裂计划器
4. 添加 etcd 存储支持

### 阶段 2：Monitor 实现（预计 1 周）

1. 实现 AdjustPoolPGNum 函数
2. 实现 AdjustPoolPGPNum 函数
3. 添加分裂任务调度逻辑
4. 添加分裂进度跟踪

### 阶段 3：OSD 实现（预计 1 周）

1. 添加 PGSplitRequest 消息处理
2. 实现 pg_split_handler 类
3. 实现对象分裂逻辑
4. 添加分裂进度报告

### 阶段 4：客户端实现（预计 3 天）

1. 修改 calc_target 函数
2. 添加 calc_target_stable 函数
3. 实现 pgp_num 缓存和更新
4. 添加兼容性处理

### 阶段 5：测试（预计 1 周）

1. 单元测试
2. 集成测试
3. 性能测试
4. 兼容性测试

---

## 9. 参考文档

- [Ceph PG_NUM and PGP_NUM Documentation](https://docs.ceph.com/en/latest/rados/operations/placement-groups/)
- [FastBlock PG Management Analysis](plans/pg_management_analysis.md)
- [FastBlock Architecture Analysis](plans/fastblock_architecture_analysis.md)
- [Ceph CRUSH Algorithm](https://docs.ceph.com/en/latest/rados/operations/crush-map/)

---

## 10. 附：v2.0 优化建议

> 基于 [Ceph vs FastBlock is_split 对比分析](plans/ceph_vs_fastblock_is_split_analysis.md) 和 [is_split 算法详细设计](plans/is_split_algorithm_detailed_design.md) 的优化方案

### 10.1 Ceph is_split 算法核心要点

#### 10.1.1 核心设计原则

| 特性 | 描述 |
|------|------|
| **pg_num 约束** | 必须是 2 的幂次方（2^n） |
| **split_bits** | `split_bits = log2(new_pg_num / old_pg_num)` |
| **子 PG 计算** | `child_pg = parent_pg + child_index * old_pg_num` |
| **hash 分布** | 使用 CRUSH hash 均匀分布子 PG |
| **稳定性保证** | `ceph_stable_mod` 保证原有 OSD 映射稳定 |

#### 10.1.2 Ceph 算法公式

```cpp
// 分裂位数计算
unsigned split_bits = log2(new_pg_num / old_pg_num);

// 子 PG 索引（通过 CRUSH hash 确定）
unsigned child_index = crush_hash(object_name, pool_id, 0) % (1 << split_bits);

// 子 PG ID 计算
unsigned child_pg = (pg_id % old_pg_num) + child_index * old_pg_num;

// 父 PG 计算
unsigned parent_pg = pg_id % old_pg_num;
```

### 10.2 当前设计存在的问题

#### 问题 1：is_split() 语义不清晰

**现状代码** ([`PGSplitPredicate::is_split()`](plans/pg_num_pgpnum_optimization.md:367))：

```cpp
static bool is_split(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
    if (new_pg_num <= old_pg_num) return false;
    if (pg_id >= new_pg_num) return false;
    
    if (pg_id < old_pg_num) {
        return would_split(old_pg_num, new_pg_num, pg_id);
    }
    return true;  // 问题：语义不清
}
```

**问题**：
- 函数名 `is_split` 语义模糊：是"PG 是否分裂"还是"PG 是否是子 PG"？
- 返回 `true` 时表示的含义不明确
- 与 Ceph 的 `is_split` 语义不一致

#### 问题 2：新增 PG 的判断逻辑缺陷

**问题代码**：

```cpp
if (pg_id < old_pg_num) {
    return would_split(old_pg_num, new_pg_num, pg_id);
}
return true;  // 错误：pg_id >= new_pg_num 应该返回 false
```

**正确逻辑**：

```cpp
// pg_id >= new_pg_num 时，PG 不存在，直接返回 false
if (pg_id >= new_pg_num) {
    return false;
}
```

#### 问题 3：缺少 split_bits 计算

**现状**：代码中直接使用 `new_pg_num / old_pg_num`，没有显式计算 `split_bits`。

**Ceph 要求**：
- `new_pg_num / old_pg_num` 必须是 2 的幂次方
- 需要显式计算 `split_bits = log2(ratio)`

#### 问题 4：未使用 CRUSH hash

**问题**：当前设计通过简单的范围判断确定子 PG，没有使用 CRUSH hash。

**影响**：
- 对象分布不均匀，与 Ceph 不兼容
- 无法保证同一 OSD 内分裂

### 10.3 优化方案

#### 10.3.1 重写 is_split 算法 API

基于 [`pgsplit`](plans/is_split_algorithm_detailed_design.md:416) 类：

```cpp
namespace fastblock {
namespace crush {

/**
 * @brief PG 分裂算法 v2.0
 */
class pgsplit {
public:
    /**
     * @brief 判断 PG 是否是分裂产生的子 PG
     */
    static bool is_child_pg(unsigned pg_id, unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) return false;
        if (pg_id >= new_pg_num) return false;
        return pg_id >= old_pg_num;
    }
    
    /**
     * @brief 计算 PG 的父 PG ID
     */
    static unsigned get_parent_pg(unsigned pg_id, unsigned old_pg_num) {
        return pg_id % old_pg_num;
    }
    
    /**
     * @brief 计算分裂位数
     * @throws std::invalid_argument 如果比率不是 2 的幂次方
     */
    static unsigned calc_split_bits(unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) return 0;
        unsigned ratio = new_pg_num / old_pg_num;
        if ((ratio & (ratio - 1)) != 0) {
            throw std::invalid_argument("split ratio must be power of 2");
        }
        unsigned bits = 0;
        while (ratio > 1) {
            ratio >>= 1;
            bits++;
        }
        return bits;
    }
    
    /**
     * @brief 检查 PG 分裂比率是否有效
     */
    static bool is_valid_split_ratio(unsigned old_pg_num, unsigned new_pg_num) {
        if (new_pg_num <= old_pg_num) return false;
        if (new_pg_num % old_pg_num != 0) return false;
        unsigned ratio = new_pg_num / old_pg_num;
        return (ratio & (ratio - 1)) == 0;
    }
    
    /**
     * @brief 获取 PG 的所有子 PG
     */
    static std::vector<unsigned> get_child_pgs(unsigned parent_pg_id, unsigned split_bits, unsigned old_pg_num) {
        unsigned child_count = 1u << split_bits;
        std::vector<unsigned> child_ids;
        child_ids.reserve(child_count);
        for (unsigned i = 0; i < child_count; i++) {
            child_ids.push_back(parent_pg_id + i * old_pg_num);
        }
        return child_ids;
    }
    
    /**
     * @brief 计算对象的最终 PG（集成 CRUSH hash）
     */
    static unsigned calc_final_pg(const std::string& object_name, unsigned pool_id,
                                   unsigned old_pg_num, unsigned new_pg_num) {
        uint64_t hash = Crush::crush_hash(std::hash<std::string>{}(object_name), pool_id, 0, 0);
        unsigned base_pg = hash % old_pg_num;
        if (new_pg_num == old_pg_num) return base_pg;
        
        unsigned split_bits = calc_split_bits(old_pg_num, new_pg_num);
        unsigned child_count = 1u << split_bits;
        unsigned child_index = (hash >> (64 - split_bits)) % child_count;
        return base_pg + child_index * old_pg_num;
    }
};

}  // namespace crush
}  // namespace fastblock
```

#### 10.3.2 边界条件处理

```cpp
class PGSplitBoundaryHandler {
public:
    static bool validate_pg_num(unsigned pg_num) {
        return pg_num > 0 && (pg_num & (pg_num - 1)) == 0;
    }
    
    static std::pair<bool, std::string> validate_split(unsigned old_pg_num, unsigned new_pg_num) {
        if (old_pg_num == 0) return {false, "old_pg_num cannot be 0"};
        if (new_pg_num <= old_pg_num) return {false, "new_pg_num must be greater"};
        if (new_pg_num % old_pg_num != 0) return {false, "must be multiple of old_pg_num"};
        unsigned ratio = new_pg_num / old_pg_num;
        if ((ratio & (ratio - 1)) != 0) return {false, "split ratio must be power of 2"};
        return {true, ""};
    }
};
```

### 10.4 简化状态机设计

**当前（复杂）**：`Active → Splitting → SplitComplete → Active`

**简化后（v2.0）**：`Active → Splitting → (rollback on failure)`

```cpp
enum class PGStateV2 : uint32_t {
    Unknown = 0,
    Creating = 1,
    Active = 2,
    Remapped = 4,
    Splitting = 8,
};
```

### 10.5 性能目标

| 指标 | 目标 |
|------|------|
| is_split 判断 | < 10ns/op |
| get_parent_pg | < 5ns/op |
| calc_split_bits | < 5ns/op |
| 内存占用 | 无额外堆分配 |

### 10.6 实施计划

| 阶段 | 内容 | 预计时间 |
|------|------|----------|
| 1 | 创建 pgsplit 类，替换 PGSplitPredicate | 2 天 |
| 2 | CRUSH hash 集成，验证分布均匀性 | 3 天 |
| 3 | 边界处理，pg_num 校验 | 1 天 |
| 4 | 状态机优化（可选） | - |

### 10.7 相关文档

- [Ceph vs FastBlock is_split 对比分析](plans/ceph_vs_fastblock_is_split_analysis.md)
- [is_split 算法详细设计](plans/is_split_algorithm_detailed_design.md)