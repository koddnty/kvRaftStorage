//
// Created by koddnty on 2026/12/6.
//
#pragma once
#include "node_core.hpp"
#include "tasks.hpp"


namespace craft {

class RaftNodeClient : public std::enable_shared_from_this<RaftNodeClient> {
public:
    explicit RaftNodeClient(RaftNodeCore::ptr node) : m_node(std::move(node)) {}

    m_sylar::Task<void> init(craft::RPC::RpcDefine& define, int node_id, const std::string& log_path);



    // api
    m_sylar::Task<AppendEntriesTask::State> put(const std::string& cmd);     // 发送命令


    m_sylar::Task<void, m_sylar::TaskBeginExecuter> startElection();            // 拉票
    /*
     * log 处理流程：leader向其他节点发送日志复制请求->leader收到大部分节点的success响应->
     *              leader本地commit日志，推动commitIdx->leader通知其他节点commit当前日志。
     */
    /**
     * @brief 作为leader向其他节点发送日志复制请求，如果日志前缀不匹配，会自动复制历史日志，但会拖慢当前日志复制请求速度
     */
    m_sylar::Task<AppendEntriesTask::State> appendEntries(uint64_t begin, uint64_t count);          // 日志复制
    /**
     * @brief 函数执行无须加锁，TODO 线程安全。
     * @param target 目标节点索引列表
     * @param begin 起始日志索引
     * @param count 若为0，发送空包（无关begin）
     */
    m_sylar::Task<AppendEntriesTask::State> appendEntriesTo(const std::vector<uint64_t>& target, uint64_t begin, uint64_t count);          // 为节点i同步日志        // leadre心跳发送
    /**
     * 心跳 直接进入appendEntries函数，并设置count等于0，完成后检查状态并进行日志复制操作，返回值响应可能不及时
     *
     */
    m_sylar::Task<void, m_sylar::TaskBeginExecuter> heartBeat();

private:
    std::shared_ptr<RaftNodeCore> m_node;
    // 定时器设置
    uint64_t m_election_interval_time {0};
    m_sylar::TimeTask::ptr m_election_timer {nullptr};      // 选举定时器
    m_sylar::TimeTask::ptr m_leader_timer {nullptr};        // 成为leader后的周期定时器
    std::atomic<uint64_t> m_recent_leader_heart {0};
};

}