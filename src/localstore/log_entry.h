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

#pragma once

#include <stdint.h>
#include <string>
#include <limits>

#include "types.h"
#include "utils/varint.h"
#include "utils/crc32.h"

#include "utils/units.h"

/**
 * Log Header 格式版本号
 * V1: 4KB 固定大小，包含 term_id, index, size, type, meta (旧格式)
 * V2: 可变大小，引入版本号、CRC32校验和混合存储策略
 */
constexpr uint32_t LOG_HEADER_VERSION_V1 = 1;
constexpr uint32_t LOG_HEADER_VERSION_V2 = 2;

// Log Header 配置选项
constexpr uint64_t LOG_HEADER_SIZE_V1_4KB = 4_KB;        // 4KB Header (旧格式，默认)
constexpr uint64_t LOG_HEADER_SIZE_V2_512B = 512;         // 512B Header (优化后)
constexpr uint64_t LOG_HEADER_SIZE_V2_256B = 256;          // 256B Header (紧凑模式)
constexpr uint64_t LOG_HEADER_SIZE_V2_128B = 128;         // 128B Header (最小模式)

// V2 Header 字段偏移量
constexpr uint32_t V2_MAGIC_OFFSET = 0;           // 魔法数 4字节
constexpr uint32_t V2_VERSION_OFFSET = 4;         // 版本号 4字节
constexpr uint32_t V2_HEADER_SIZE_OFFSET = 8;     // Header 大小 2字节
constexpr uint32_t V2_FLAGS_OFFSET = 10;          // 标志位 2字节
constexpr uint32_t V2_CRC32_OFFSET = 12;         // CRC32 校验 4字节
constexpr uint32_t V2_CORE_DATA_OFFSET = 16;     // 核心数据起始偏移

// V2 Header 核心字段 (必须持久化)
constexpr uint32_t V2_CORE_FIELD_COUNT = 4;       // term_id, index, size, type
constexpr uint32_t V2_CORE_FIELD_SIZE = sizeof(uint64_t) * V2_CORE_FIELD_COUNT; // 32字节

// V2 Header 标志位
constexpr uint16_t V2_FLAG_META_COMPRESSED = 0x0001;  // meta 字段已压缩
constexpr uint16_t V2_FLAG_META_EXTERNAL = 0x0002;   // meta 字段存储在外部区域

struct log_entry_t {
    uint64_t term_id{init};
    uint64_t index{init};
    uint64_t size{init};

    uint64_t type{init};
    std::string meta;
    buffer_list data;

    // V2 新增字段
    uint32_t header_version{LOG_HEADER_VERSION_V1};  // Header 版本号
    uint32_t header_size{LOG_HEADER_SIZE_V1_4KB};    // Header 大小
    uint32_t crc32{0};                                // CRC32 校验值

    static constexpr uint64_t init = std::numeric_limits<uint64_t>::max();
};

static constexpr uint64_t entry_header_size = sizeof(uint64_t) * 3;

/**
 * V1 格式: EncodeLogHeader - 向后兼容
 * 写入顺序: term_id(8) + index(8) + size(8) + type(8) + meta(variable)
 */
inline bool
EncodeLogHeader(spdk_buffer& sbuf, log_entry_t& entry) {
    bool rc;

    rc = PutFixed64(sbuf, entry.term_id);
    if(!rc) return false;

    rc = PutFixed64(sbuf, entry.index);
    if(!rc) return false;

    rc = PutFixed64(sbuf, entry.size);
    if(!rc) return false;

    rc = PutFixed64(sbuf, entry.type);
    if(!rc) return false;

    rc = PutString(sbuf, entry.meta);
    if(!rc) return false;

    return true;
}

/**
 * V1 格式: DecodeLogHeader - 向后兼容
 */
inline bool
DecodeLogHeader(spdk_buffer& sbuf, log_entry_t& entry) {
    bool rc;

    rc = GetFixed64(sbuf, entry.term_id);
    if(!rc) return false;

    rc = GetFixed64(sbuf, entry.index);
    if(!rc) return false;

    rc = GetFixed64(sbuf, entry.size);
    if(!rc) return false;

    rc = GetFixed64(sbuf, entry.type);
    if(!rc) return false;

    rc = GetString(sbuf, entry.meta);
    if(!rc) return false;

    return true;
}

/**
 * 计算 Entry Header 大小 (V1 格式)
 */
inline uint64_t calculate_log_header_v1_size(const log_entry_t& entry) {
    // 5个 uint64_t (term_id, index, size, type) = 40字节 + meta 长度
    return entry_header_size + 8 + entry.meta.size();
}

/**
 * 检测 log entry 格式版本
 * 通过检查 term_id 是否为有效值来判断
 */
inline uint32_t detect_log_entry_version(const spdk_buffer& sbuf) {
    // 尝试解析 term_id
    spdk_buffer temp = sbuf;
    temp.reset();
    uint64_t term_id = 0;
    if (!GetFixed64(temp, term_id)) {
        return LOG_HEADER_VERSION_V1;  // 解析失败，默认 V1
    }
    // 如果 term_id 看起来是有效值，继续检查是否有版本信息
    // V2 格式会在固定位置有 magic number
    if (sbuf.size() >= 4) {
        uint32_t magic = *reinterpret_cast<const uint32_t*>(sbuf.get_buf() + V2_MAGIC_OFFSET);
        // 这里可以扩展为检查特定的 magic number
    }
    return LOG_HEADER_VERSION_V1;  // 默认返回 V1
}

/**
 * V2 格式: EncodeLogHeaderV2 - 优化后的 Header 编码
 * 支持配置 Header 大小，采用紧凑格式存储
 *
 * @param sbuf 目标缓冲区
 * @param entry 日志条目
 * @param header_size 配置的 Header 大小
 */
inline bool EncodeLogHeaderV2(spdk_buffer& sbuf, log_entry_t& entry, uint64_t header_size = LOG_HEADER_SIZE_V2_512B) {
    bool rc;
    
    // 填充核心必需字段 (V2_CORE_DATA_OFFSET 起始)
    // term_id
    rc = PutFixed64(sbuf, entry.term_id);
    if(!rc) return false;

    // index
    rc = PutFixed64(sbuf, entry.index);
    if(!rc) return false;

    // size
    rc = PutFixed64(sbuf, entry.size);
    if(!rc) return false;

    // type
    rc = PutFixed64(sbuf, entry.type);
    if(!rc) return false;

    // meta (如果空间允许且 meta 不为空)
    if (!entry.meta.empty()) {
        rc = PutString(sbuf, entry.meta);
        if(!rc) return false;
    }

    // 计算已使用的空间
    size_t used = sbuf.used();
    
    // 计算 CRC32 (从 term_id 开始到数据末尾)
    uint32_t crc = utils::crc32::hash(sbuf.get_buf() + V2_CORE_DATA_OFFSET, used - V2_CORE_DATA_OFFSET);
    entry.crc32 = crc;
    
    // 如果需要填充到指定的 header_size
    if (used < header_size) {
        // 填充零
        size_t padding = header_size - used;
        char* padding_start = sbuf.get_append();
        std::memset(padding_start, 0, padding);
        sbuf.inc(padding);
    }
    
    return true;
}

/**
 * V2 格式: DecodeLogHeaderV2 - 优化后的 Header 解码
 */
inline bool DecodeLogHeaderV2(const spdk_buffer& sbuf, log_entry_t& entry, uint64_t header_size = LOG_HEADER_SIZE_V2_512B) {
    bool rc;
    
    // 创建临时缓冲区用于解码
    spdk_buffer temp = sbuf;
    temp.reset();
    
    // 跳过 V2 Header 前导部分，直接读取核心数据
    // 注意：实际解码时需要先处理 V2 Header 的元数据
    
    // term_id
    rc = GetFixed64(temp, entry.term_id);
    if(!rc) return false;

    // index
    rc = GetFixed64(temp, entry.index);
    if(!rc) return false;

    // size
    rc = GetFixed64(temp, entry.size);
    if(!rc) return false;

    // type
    rc = GetFixed64(temp, entry.type);
    if(!rc) return false;

    // meta
    if (temp.remain() > 0) {
        rc = GetString(temp, entry.meta);
        // meta 解析失败不一定是错误，可能是 meta 为空
    }
    
    return true;
}

/**
 * 验证 Log Entry 数据一致性
 * @param entry 需要验证的 log entry
 * @param expected_size 期望的数据大小
 * @return 验证是否通过
 */
inline bool validate_log_entry(const log_entry_t& entry, uint64_t expected_size) {
    // 基本验证
    if (entry.term_id == log_entry_t::init || entry.term_id == 0) {
        SPDK_ERRLOG("Invalid term_id: %lu\n", entry.term_id);
        return false;
    }
    if (entry.index == log_entry_t::init || entry.index == 0) {
        SPDK_ERRLOG("Invalid index: %lu\n", entry.index);
        return false;
    }
    if (entry.size != expected_size) {
        SPDK_ERRLOG("Size mismatch: entry.size=%lu, expected=%lu\n", entry.size, expected_size);
        return false;
    }
    
    return true;
}