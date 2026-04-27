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

#include "fastblock/client/fb_client.h"

#include <spdk/log.h>

#include <tuple>

// jenkins hash function
// code is borrowed from http://burtleburtle.net/bob/hash/evahash.html
// copyright belongs to the Robert J. Jenkins Jr

SPDK_LOG_REGISTER_COMPONENT(libblk)
/* The mixing step */
#define mix(a, b, c)       \
    {                      \
        a = a - b;         \
        a = a - c;         \
        a = a ^ (c >> 13); \
        b = b - c;         \
        b = b - a;         \
        b = b ^ (a << 8);  \
        c = c - a;         \
        c = c - b;         \
        c = c ^ (b >> 13); \
        a = a - b;         \
        a = a - c;         \
        a = a ^ (c >> 12); \
        b = b - c;         \
        b = b - a;         \
        b = b ^ (a << 16); \
        c = c - a;         \
        c = c - b;         \
        c = c ^ (b >> 5);  \
        a = a - b;         \
        a = a - c;         \
        a = a ^ (c >> 3);  \
        b = b - c;         \
        b = b - a;         \
        b = b ^ (a << 10); \
        c = c - a;         \
        c = c - b;         \
        c = c ^ (b >> 15); \
    }

unsigned jenkins_hash(const std::string &str, unsigned length)
{
    const unsigned char *k = (const unsigned char *)str.c_str();
    uint32_t a, b, c; /* the internal state */
    uint32_t len;     /* how many key bytes still need mixing */

    /* Set up the internal state */
    len = length;
    a = 0x9e3779b9; /* the golden ratio; an arbitrary value */
    b = a;
    c = 0; /* variable initialization of internal state */

    /* handle most of the key */
    while (len >= 12)
    {
        a = a + (k[0] + ((uint32_t)k[1] << 8) + ((uint32_t)k[2] << 16) +
                 ((uint32_t)k[3] << 24));
        b = b + (k[4] + ((uint32_t)k[5] << 8) + ((uint32_t)k[6] << 16) +
                 ((uint32_t)k[7] << 24));
        c = c + (k[8] + ((uint32_t)k[9] << 8) + ((uint32_t)k[10] << 16) +
                 ((uint32_t)k[11] << 24));
        mix(a, b, c);
        k = k + 12;
        len = len - 12;
    }

    /* handle the last 11 bytes */
    c = c + length;
    switch (len)
    { /* all the case statements fall through */
    case 11:
        c = c + ((uint32_t)k[10] << 24);
        [[fallthrough]];
    case 10:
        c = c + ((uint32_t)k[9] << 16);
        [[fallthrough]];
    case 9:
        c = c + ((uint32_t)k[8] << 8);
        /* the first byte of c is reserved for the length */
        [[fallthrough]];
    case 8:
        b = b + ((uint32_t)k[7] << 24);
        [[fallthrough]];
    case 7:
        b = b + ((uint32_t)k[6] << 16);
        [[fallthrough]];
    case 6:
        b = b + ((uint32_t)k[5] << 8);
        [[fallthrough]];
    case 5:
        b = b + k[4];
        [[fallthrough]];
    case 4:
        a = a + ((uint32_t)k[3] << 24);
        [[fallthrough]];
    case 3:
        a = a + ((uint32_t)k[2] << 16);
        [[fallthrough]];
    case 2:
        a = a + ((uint32_t)k[1] << 8);
        [[fallthrough]];
    case 1:
        a = a + k[0];
        /* case 0: nothing left to add */
    }
    mix(a, b, c);

    return c;
}

// count bits (set + any 0's that follow)
template <class T>
inline typename std::enable_if<
    (std::is_integral<T>::value &&
     sizeof(T) <= sizeof(unsigned)),
    unsigned>::type
cbits(T v)
{
    if (v == 0)
        return 0;
    return (sizeof(v) * 8) - __builtin_clz(v);
}

unsigned fblock_client::calc_target(const std::string &sstr, int32_t target_pool_id)
{
    unsigned seed = jenkins_hash(sstr, sstr.size());
    calc_pg_masks(target_pool_id);
    return (seed % _pg_num);
}

void fblock_client::calc_pg_masks(int32_t target_pool_id)
{
    _pg_num = _mon_cli->get_pg_num(target_pool_id);
    _pg_mask = (1 << cbits(_pg_num - 1)) - 1;
    return;
}

// ==================== PG 稳定映射实现 (Ceph 兼容) ====================

unsigned fblock_client::calc_target_stable(const std::string &object_name, int32_t target_pool_id)
{
    // 1. 计算哈希值 (使用 jenkins_hash)
    uint64_t hash = jenkins_hash(object_name, object_name.size());
    
    // 2. 获取最新的 pg_num 和 pgp_num
    // 注: FastBlock 当前使用统一的 pg_num,pgp_num 可能与 pg_num 相同
    // 如果未来需要分离 pgp_num,可以从 Monitor 获取单独的 pgp_num 值
    int64_t pg_num = _mon_cli->get_pg_num(target_pool_id);
    int64_t pgp_num = pg_num;  // 当前实现中 pgp_num 与 pg_num 相同
    
    // 3. 验证 pg_num 为 2 的幂次方，如果无效则修正
    if (!fastblock::client::pgsplit::is_valid_pg_num(static_cast<unsigned>(pg_num))) {
        // 修正为推荐的 pg_num
        pg_num = fastblock::client::pgsplit::next_recommended_pg_num(static_cast<unsigned>(pg_num));
        pgp_num = pg_num;  // 同时修正 pgp_num
        SPDK_DEBUGLOG(libblk,
            "calc_target_stable: pg_num corrected to %ld for pool %d\n",
            pg_num, target_pool_id);
    }
    
    // 4. ceph_stable_mod: 使用 min(pg_num, pgp_num) 进行映射
    // 这是 Ceph 在 PG 变化时保证稳定性的核心算法
    // 在 PG 变化过程中,pgp_num < pg_num,使用 pgp_num 确保数据访问稳定
    int64_t effective_pgp = std::min(pg_num, pgp_num);
    
    // 防止除零错误
    if (effective_pgp <= 0) {
        SPDK_ERRLOG("calc_target_stable: effective_pgp <= 0 (pg_num=%ld, pgp_num=%ld)\n",
            pg_num, pgp_num);
        effective_pgp = 1;
    }
    
    unsigned pg_id = hash % effective_pgp;
    
    SPDK_DEBUGLOG(libblk,
        "calc_target_stable: object='%s' pool=%d pg_num=%ld pgp_num=%ld effective_pgp=%ld pg=%u\n",
        object_name.c_str(), target_pool_id, pg_num, pgp_num, effective_pgp, pg_id);
    
    return pg_id;
}

unsigned fblock_client::calc_split_pg(uint64_t hash, unsigned old_pg_num, unsigned split_bits)
{
    // split_bits = log2(new_pg_num / old_pg_num)
    // 分裂后的新 PG 数量: new_pg_num = old_pg_num * (1 << split_bits)
    
    if (split_bits == 0 || old_pg_num == 0) {
        return hash % old_pg_num;
    }
    
    // 计算原始 PG ID
    unsigned parent_pg = hash % old_pg_num;
    
    // 计算在父 PG 子 PG 中的索引
    // 使用 hash 的高位来确定分裂后的子 PG 索引
    unsigned child_index = 0;
    if (split_bits > 0) {
        // 取 hash 的高位作为子 PG 索引
        // 这与 Ceph 的 CRUSH 分裂算法兼容
        unsigned mask = (1u << split_bits) - 1;
        // 使用哈希值的高 split_bits 位
        child_index = (hash >> (64 - split_bits)) & mask;
    }
    
    // 计算分裂后的 PG ID: child_pg = parent_pg + child_index * old_pg_num
    return parent_pg + child_index * old_pg_num;
}

unsigned fblock_client::recalc_after_split(
    const std::string &object_name,
    int32_t target_pool_id,
    unsigned old_pg_num)
{
    // 1. 计算哈希值
    uint64_t hash = jenkins_hash(object_name, object_name.size());
    
    // 2. 获取最新的 pg_num
    unsigned new_pg_num = _mon_cli->get_pg_num(target_pool_id);
    
    // 3. 验证 old_pg_num 有效
    if (old_pg_num == 0 || !fastblock::client::pgsplit::is_valid_pg_num(old_pg_num)) {
        SPDK_ERRLOG("recalc_after_split: invalid old_pg_num=%u\n", old_pg_num);
        return hash % new_pg_num;
    }
    
    // 4. 验证 new_pg_num 有效
    if (!fastblock::client::pgsplit::is_valid_pg_num(new_pg_num)) {
        new_pg_num = fastblock::client::pgsplit::next_recommended_pg_num(new_pg_num);
    }
    
    // 5. 如果没有变化，直接返回
    if (new_pg_num <= old_pg_num) {
        return hash % old_pg_num;
    }
    
    // 6. 计算分裂位数
    unsigned split_bits = fastblock::client::pgsplit::calc_split_bits(old_pg_num, new_pg_num);
    
    if (split_bits == 0) {
        // 不支持的分裂方式，使用旧的 hash % new_pg_num
        SPDK_WARNLOG("recalc_after_split: unsupported split ratio, old=%u new=%u\n",
            old_pg_num, new_pg_num);
        return hash % new_pg_num;
    }
    
    // 7. 使用 split_bits 计算分裂后的 PG
    unsigned pg_id = calc_split_pg(hash, old_pg_num, split_bits);
    
    SPDK_DEBUGLOG(libblk,
        "recalc_after_split: object='%s' old_pg=%u new_pg=%u split_bits=%u pg=%u\n",
        object_name.c_str(), old_pg_num, new_pg_num, split_bits, pg_id);
    
    return pg_id;
}

// ==================== CRUSH相关实现 ====================

/**
 * @brief 使用CRUSH算法计算目标OSD列表
 *
 * 通过组合jenkins_hash计算PG ID，再使用CRUSH算法确定OSD副本位置。
 * 客户端可以直接计算，无需查询Monitor确定数据位置。
 *
 * NOTE: 此方法要求客户端的CRUSH拓扑配置与Monitor服务器端一致。
 * 当OSD拓扑发生变化时（如新增OSD、OSD故障、PG迁移等），客户端需要
 * 通过set_crush_map()更新CRUSH配置，以保持与服务器端一致。
 * 在初始化时应从Monitor获取完整的CRUSH映射配置。
 *
 * @param sstr 对象的唯一标识字符串 (例如: object_name)
 * @param target_pool_id 目标池ID
 * @return OSD ID列表，包含replica_count个OSD
 */
std::vector<int> fblock_client::calc_target_with_osds(const std::string &sstr, int32_t target_pool_id)
{
    // 1. 使用jenkins_hash计算PG ID (与服务器端Monitor协商一致的哈希算法)
    unsigned seed = jenkins_hash(sstr, sstr.size());
    calc_pg_masks(target_pool_id);
    unsigned pg_id = (seed % _pg_num);
    
    // 2. 如果CRUSH未初始化，使用默认配置
    if (!_crush) {
        init_crush();
    }
    
    // 3. 使用CRUSH算法获取OSD列表
    std::vector<int> osds;
    if (_crush) {
        osds = _crush->get_osds_for_pg(pg_id, &_excluded_osds);
    }
    
    SPDK_DEBUGLOG(libblk,
        "calc_target_with_osds: object='%s' pool=%d pg=%u osds=[%d,%d,%d]\n",
        sstr.c_str(), target_pool_id, pg_id,
        osds.size() > 0 ? osds[0] : -1,
        osds.size() > 1 ? osds[1] : -1,
        osds.size() > 2 ? osds[2] : -1);
    
    return osds;
}

/**
 * @brief 根据PG ID计算目标OSD列表
 *
 * @param pg_id PG ID
 * @param avoid 要避免的OSD集合
 * @return OSD ID列表
 */
std::vector<int> fblock_client::calc_osds_for_pg(unsigned pg_id,
                                                  const std::unordered_set<int>* avoid)
{
    // 如果CRUSH未初始化，使用默认配置
    if (!_crush) {
        init_crush();
    }
    
    if (_crush) {
        return _crush->get_osds_for_pg(pg_id, avoid);
    }
    
    return std::vector<int>();
}

/**
 * @brief 初始化CRUSH算法实例
 *
 * 创建默认的CRUSH配置。在生产环境中，应该从Monitor获取拓扑信息。
 */
void fblock_client::init_crush()
{
    // 创建CRUSH映射和规则
    _crush_map = crush::create_default_crush_map();
    _crush_rule = std::make_shared<crush::CrushRule>(_crush_replica_count);
    _crush_rule->make_replicated_rule();
    
    // 创建CRUSH实例
    _crush = std::make_shared<crush::Crush>(_crush_map, _crush_rule);
    
    SPDK_INFOLOG(libblk, "CRUSH initialized with %d replicas\n", _crush_replica_count);
}

/**
 * @brief 设置CRUSH映射
 *
 * @param crush_map CRUSH映射
 */
void fblock_client::set_crush_map(std::shared_ptr<crush::CrushMap> crush_map)
{
    _crush_map = crush_map;
    if (_crush_rule) {
        _crush = std::make_shared<crush::Crush>(_crush_map, _crush_rule);
    }
    SPDK_INFOLOG(libblk, "CRUSH map updated\n");
}

/**
 * @brief 添加故障域排除的OSD
 *
 * 被排除的OSD将不会在CRUSH选择中被选中
 *
 * @param osd_id OSD ID
 */
void fblock_client::add_excluded_osd(int osd_id)
{
    _excluded_osds.insert(osd_id);
    SPDK_DEBUGLOG(libblk, "Added excluded OSD: %d\n", osd_id);
}

/**
 * @brief 清除故障域排除的OSD
 */
void fblock_client::clear_excluded_osds()
{
    _excluded_osds.clear();
    SPDK_DEBUGLOG(libblk, "Cleared all excluded OSDs\n");
}
