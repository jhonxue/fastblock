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

#include "blob_pool.h"

#include <boost/property_tree/ptree.hpp>
#include <boost/property_tree/json_parser.hpp>
#include <spdk/log.h>
#include <string>

// 全局配置存储
static blob_pool_config g_global_blob_pool_config;

void load_blob_pool_config(const std::string& config_path) {
    try {
        boost::property_tree::ptree pt;
        boost::property_tree::read_json(config_path, pt);
        
        // 读取 blob_pool 相关配置
        if (pt.find("blob_pool_init_blob_num") != pt.not_found()) {
            g_global_blob_pool_config.init_blob_num = 
                pt.get<uint32_t>("blob_pool_init_blob_num");
        }
        
        if (pt.find("blob_pool_min_free_blob_num") != pt.not_found()) {
            g_global_blob_pool_config.min_free_blob_num = 
                pt.get<uint32_t>("blob_pool_min_free_blob_num");
        }
        
        if (pt.find("blob_pool_max_blob_num") != pt.not_found()) {
            g_global_blob_pool_config.max_blob_num = 
                pt.get<uint32_t>("blob_pool_max_blob_num");
        }
        
        if (pt.find("blob_pool_alloc_batch_size") != pt.not_found()) {
            g_global_blob_pool_config.alloc_batch_size = 
                pt.get<uint32_t>("blob_pool_alloc_batch_size");
        }
        
        if (pt.find("blob_pool_blob_clusters") != pt.not_found()) {
            g_global_blob_pool_config.blob_clusters = 
                pt.get<uint32_t>("blob_pool_blob_clusters");
        }
        
        if (pt.find("blob_pool_poller_period_us") != pt.not_found()) {
            g_global_blob_pool_config.poller_period_us = 
                pt.get<uint64_t>("blob_pool_poller_period_us");
        }
        
        if (pt.find("blob_pool_async_refill_enabled") != pt.not_found()) {
            g_global_blob_pool_config.async_refill_enabled = 
                pt.get<bool>("blob_pool_async_refill_enabled");
        }
        
        SPDK_NOTICELOG("blob_pool config loaded: init_blob_num=%u, min_free=%u, max=%u, "
                       "batch_size=%u, blob_clusters=%u, poller_period=%lu, async_refill=%s\n",
                       g_global_blob_pool_config.init_blob_num,
                       g_global_blob_pool_config.min_free_blob_num,
                       g_global_blob_pool_config.max_blob_num,
                       g_global_blob_pool_config.alloc_batch_size,
                       g_global_blob_pool_config.blob_clusters,
                       g_global_blob_pool_config.poller_period_us,
                       g_global_blob_pool_config.async_refill_enabled ? "true" : "false");
    } catch (const std::exception& e) {
        SPDK_WARNLOG("Failed to load blob_pool config from %s: %s, using defaults\n",
                     config_path.c_str(), e.what());
    }
}

blob_pool_config get_global_blob_pool_config() {
    return g_global_blob_pool_config;
}

blob_pool_config blob_pool_config::from_json(const std::string& json_path) {
    blob_pool_config config;
    try {
        boost::property_tree::ptree pt;
        boost::property_tree::read_json(json_path, pt);
        
        if (pt.find("blob_pool_init_blob_num") != pt.not_found()) {
            config.init_blob_num = pt.get<uint32_t>("blob_pool_init_blob_num");
        }
        
        if (pt.find("blob_pool_min_free_blob_num") != pt.not_found()) {
            config.min_free_blob_num = pt.get<uint32_t>("blob_pool_min_free_blob_num");
        }
        
        if (pt.find("blob_pool_max_blob_num") != pt.not_found()) {
            config.max_blob_num = pt.get<uint32_t>("blob_pool_max_blob_num");
        }
        
        if (pt.find("blob_pool_alloc_batch_size") != pt.not_found()) {
            config.alloc_batch_size = pt.get<uint32_t>("blob_pool_alloc_batch_size");
        }
        
        if (pt.find("blob_pool_blob_clusters") != pt.not_found()) {
            config.blob_clusters = pt.get<uint32_t>("blob_pool_blob_clusters");
        }
        
        if (pt.find("blob_pool_poller_period_us") != pt.not_found()) {
            config.poller_period_us = pt.get<uint64_t>("blob_pool_poller_period_us");
        }
        
        if (pt.find("blob_pool_async_refill_enabled") != pt.not_found()) {
            config.async_refill_enabled = pt.get<bool>("blob_pool_async_refill_enabled");
        }
    } catch (const std::exception& e) {
        SPDK_WARNLOG("Failed to load blob_pool config from %s: %s\n", 
                     json_path.c_str(), e.what());
    }
    return config;
}
