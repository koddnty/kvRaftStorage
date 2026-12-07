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

    m_sylar::Task<void, m_sylar::TaskBeginExecuter> startElection();            // 拉票


    // api
    m_sylar::Task<AppendEntriesTask::State> put(const std::string& cmd);     // 发送命令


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

private:
    std::shared_ptr<RaftNodeCore> m_node;
};

}