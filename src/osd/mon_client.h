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

#include "fastblock/monclient/client.h"
#include <vector>
#include <functional>

class partition_manager;

class monitor_client : public monitor::client {
public:
    monitor_client(
      const std::vector<monitor::client::endpoint>& endpoints,
      std::shared_ptr<partition_manager> pm,
      int osd_id,
      const size_t max_fail,
      const bool auto_reconnect,
      const std::chrono::system_clock::duration dur)
    : monitor::client(endpoints, std::nullopt, osd_id, max_fail, auto_reconnect, dur)
    , _pm(pm) {
        _pm->init_pg_split_handler();
    }

    void emplace_osd_boot_request(
      const int,
      const std::string&,
      const std::map<uint32_t, std::pair<uint32_t, uint32_t>>&,
      const std::string&,
      const int64_t,
      const uint32_t,
      const std::string&,
      on_response_callback_type&&);

    void send_data_statistics_request(
      std::map<std::string, utils::cluster_io> &ios);

    void load_pgs() override;

    bool is_terminate() noexcept override;

    void connect_osd(std::unique_ptr<monitor::client::response_stack> &, utils::osd_info_t &, std::shared_ptr<msg::Response>) override;
    void remove_osd_connect(int , utils::complete_fun&& ) override;

    void delete_pg_from_osd(const google::protobuf::Map<google::protobuf::int32, msg::PGInfos> &, 
            uint64_t,
            std::unordered_map<monitor::client::pg_map::pg_id_type, std::unique_ptr<utils::pg_info_type>> &) override;

    void create_pg(monitor::client::pg_map::pool_id_type pool_id, 
                  std::string& pool_name,
                  monitor::client::pg_map::version_type pool_version,
                  const msg::PGInfo &info) override;

    void remove_pg(monitor::client::pg_map::pool_id_type pool_id, 
                  monitor::client::pg_map::pg_id_type pg_id, 
                  monitor::client::pg_map::version_type pool_version) override; 

    void change_pg_membership(const msg::PGInfo &, 
                    monitor::client::pg_map::pool_id_type,
                    monitor::client::pg_map::version_type,
                    monitor::client::pg_map::pg_id_type) override; 

    void check_and_active_pg(monitor::client::pg_map::pool_id_type pool_id, monitor::client::pg_map::pg_id_type pg_id,
                              monitor::client::pg_map::version_type pool_version, const msg::PGInfo &info) override;
    
    bool in_monitor_list(const msg::PGInfo &info) override;
    
    // ========== PG Split Handler Methods ==========
    
    /**
     * @brief 处理 PG 分裂映射消息
     *
     * 当 OSD 接收到 Monitor 发来的 PGSplitMapping 消息时调用此函数
     *
     * @param pool_id 池 ID
     * @param parent_pg_id 父 PG ID
     * @param child_pg_ids 子 PG ID 列表
     * @param old_pg_num 分裂前的 pg_num
     * @param new_pg_num 分裂后的 pg_num
     */
    void handle_pg_split_mapping(
        uint64_t pool_id,
        uint64_t parent_pg_id,
        const std::vector<uint64_t>& child_pg_ids,
        unsigned old_pg_num,
        unsigned new_pg_num);
    
    /**
     * @brief 获取活跃分裂任务数量
     * @return 分裂任务数
     */
    size_t get_active_split_count() const {
        auto handler = _pm->get_pg_split_handler();
        if (handler) {
            return handler->get_active_split_count();
        }
        return 0;
    }
    
    /**
     * @brief 通知 Monitor PG 分裂完成
     *
     * 当 PG 分裂操作完成（成功或失败）时，调用此方法通知 Monitor
     *
     * @param pool_id 池 ID
     * @param parent_pg_id 父 PG ID
     * @param child_pg_ids 子 PG ID 列表
     * @param success 是否成功完成
     * @param error_code 错误码（如果失败）
     */
    void notify_pg_split_complete(
        uint64_t pool_id,
        uint64_t parent_pg_id,
        const std::vector<uint64_t>& child_pg_ids,
        bool success,
        int error_code);
    
private:
    std::shared_ptr<partition_manager> _pm;
};

