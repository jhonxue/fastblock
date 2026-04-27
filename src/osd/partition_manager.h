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
#include "raft/pg_group.h"
#include "osd/osd_stm.h"
#include "fastblock/base/core_sharded.h"
#include "raft/pg_group.h"

#include <memory>
#include <atomic>
#include <mutex>

// 前向声明
namespace fastblock::osd {
class pg_split_handler;
}
    uint32_t _shard;
    int64_t _revision;
};

enum class osd_state {
    OSD_STARTING,
    OSD_ACTIVE,
    OSD_DOWN
};

class monitor_client;

using pm_complete = std::function<void (void *, int)>;

class partition_manager : public std::enable_shared_from_this<partition_manager> {
public:
    partition_manager(int node_id, std::shared_ptr<connect_cache> conn_cache,
            int raft_heartbeat_period_time_msec = DEFAULT_HEARTBEAT_TIMER_PERIOD_MSEC,
            int raft_lease_time_msec = DEFAULT_LEASE_MAINTENANCE_GRACE,
            int raft_election_timeout_msec = DEFAULT_ELECTION_TIMER_PERIOD_MSEC)
      : _pgs(node_id, conn_cache,
        raft_heartbeat_period_time_msec == 0 ? DEFAULT_HEARTBEAT_TIMER_PERIOD_MSEC : raft_heartbeat_period_time_msec,
        raft_lease_time_msec == 0 ? DEFAULT_LEASE_MAINTENANCE_GRACE : raft_lease_time_msec,
        raft_election_timeout_msec == 0 ? DEFAULT_ELECTION_TIMER_PERIOD_MSEC : raft_election_timeout_msec)
      , _shard(core_sharded::get_core_sharded())
      , _shard_cores(core_sharded::get_shard_cores())
      , _state(osd_state::OSD_STARTING) {
          uint32_t i = 0;
          auto shard_num = _shard_cores.size();
          for(i = 0; i < shard_num; i++){
              _sm_table.push_back(std::map<std::string, std::shared_ptr<osd_stm>>());
          }
      }

    void start(utils::context *complete, std::shared_ptr<monitor_client> mon_client);

    void stop(utils::complete_fun fun, void *arg);
    void stop_stm(uint64_t shard_id, utils::complete_fun fun, void *arg);

    int create_partition(uint64_t pool_id, uint64_t pg_id, uint32_t core_index, std::vector<utils::osd_info_t>&& osds,
                        int64_t revision_id, pm_complete&& cb_fn, void *arg);
    int delete_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);
    int load_partition(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        object_store::container objects, pm_complete&& func, void *arg);
    int active_partition(uint64_t pool_id, uint64_t pg_id, pm_complete&& cb_fn, void *arg);

    bool get_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t &shard_id);

    void load_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id, struct spdk_blob* blob,
                        object_store::container objects, pm_complete cb_fn, void *arg);
    void create_pg(uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> osds, uint32_t shard_id,
                        int64_t revision_id, pm_complete cb_fn, void *arg);
    void delete_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg);
    void active_pg(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, pm_complete cb_fn, void *arg);

    std::shared_ptr<osd_stm> get_osd_stm(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id){
        std::string name = pg_id_to_name(pool_id, pg_id);
        if(_sm_table[shard_id].count(name) == 0)
            return nullptr;
        return _sm_table[shard_id][name];
    }

    std::shared_ptr<raft_server_t> get_pg(uint32_t shard_id, uint64_t pool_id, uint64_t pg_id){
        std::string name = pg_id_to_name(pool_id, pg_id);
        return _pgs.get_pg(shard_id, name);
    }

    core_sharded& get_shard(){
        return _shard;
    }

    pg_group_t& get_pg_group(){
        return _pgs;
    }

    void add_osd_stm(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, std::shared_ptr<osd_stm> sm){
        auto name = pg_id_to_name(pool_id, pg_id);
        _sm_table[shard_id][std::move(name)] = sm;
    }

    void del_osd_stm(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id){
        auto name = pg_id_to_name(pool_id, pg_id);
        auto iter = _sm_table[shard_id].find(name);
        if(iter == _sm_table[shard_id].end())
            return;
        auto stm = iter->second;
        stm->stop(
          [this, shard_id, name](void *, int){
            _sm_table[shard_id].erase(name);
          },
          nullptr
        );
    }

    int get_current_node_id(){
        return _pgs.get_current_node_id();
    }

    void set_osd_state(osd_state state){
        _state = state;
    }

    int change_pg_membership(uint64_t pool_id, uint64_t pg_id, std::vector<utils::osd_info_t> new_osds, utils::context* complete);

    void load_pgs_map(std::map<uint64_t, std::vector<utils::pg_info_type>> &pools){
        _pgs.load_pgs_map(pools);
    }

    int add_pg_shard(uint64_t pool_id, uint64_t pg_id, uint32_t shard_id, int64_t revision_id){
        std::string name = pg_id_to_name(pool_id, pg_id);
        _shard_table[std::move(name)] = shard_revision{shard_id, revision_id};
        return 0;
    }

    int remove_pg_shard(uint64_t pool_id, uint64_t pg_id){
        std::string name = pg_id_to_name(pool_id, pg_id);
        auto ret = _shard_table.erase(std::move(name));
        if(ret == 0)
            return -EEXIST;
        return 0;
    }

    std::shared_ptr<monitor_client> get_mon_client(){
        return _mon_client;
    }

    bool is_terminated() {
        return _is_terminated;
    }

    // ========== PG Split Handler Methods ==========
    
    /**
     * @brief 初始化 PG 分裂处理器
     */
    void init_pg_split_handler();
    
    /**
     * @brief 获取 PG 分裂处理器
     * @return pg_split_handler 指针
     */
    fastblock::osd::pg_split_handler* get_pg_split_handler() {
        return _split_handler.get();
    }
    
    /**
     * @brief 获取 Pool PG Num 信息
     *
     * @param pool_id 池 ID
     * @return pair<old_pg_num, pg_num>
     */
    std::pair<unsigned, unsigned> get_pool_pg_nums(uint64_t pool_id) {
        auto it = _pool_pg_nums.find(pool_id);
        if (it != _pool_pg_nums.end()) {
            return it->second;
        }
        return {0, 0};
    }
    
    /**
     * @brief 设置 Pool PG Num 信息
     *
     * @param pool_id 池 ID
     * @param old_pg_num 旧的 pg_num（分裂前）
     * @param pg_num 当前的 pg_num（分裂后）
     */
    void set_pool_pg_nums(uint64_t pool_id, unsigned old_pg_num, unsigned pg_num) {
        _pool_pg_nums[pool_id] = {old_pg_num, pg_num};
    }
private:
    int osd_state_is_not_active();

    // PG分裂处理器初始化标志（用于线程安全的单次初始化）
    std::once_flag _split_handler_init_flag;

    pg_group_t _pgs;
    //记录pg到cpu核的对应关系
    std::map<std::string, shard_revision> _shard_table;
    core_sharded&  _shard;
    std::vector<uint32_t> _shard_cores;
    std::vector<std::map<std::string, std::shared_ptr<osd_stm>>> _sm_table;
    osd_state _state;
    std::shared_ptr<monitor_client> _mon_client;
    bool _is_terminated{false};
    
    // PG 分裂处理器
    std::unique_ptr<fastblock::osd::pg_split_handler> _split_handler;
    
    // Pool PG Num 信息（用于支持 PG 分裂特性）
    // key: pool_id, value: {old_pg_num, new_pg_num}
    std::map<uint64_t, std::pair<unsigned, unsigned>> _pool_pg_nums;
};
