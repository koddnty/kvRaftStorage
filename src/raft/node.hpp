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

    // 生命周期
    /**
     * @brief 初始化 Core、RPC 路由和选举/心跳定时器。
     * @param define 集群节点与地址配置。
     * @param node_id 当前节点 ID。
     * @param log_path 日志存储根目录。
     */
    m_sylar::Task<void> init(craft::RPC::RpcDefine& define, NodeId node_id, const std::string& log_path);

    // 客户端写入
    struct PutResult {
        AppendEntriesTask::State state {AppendEntriesTask::State::Invalid};
        LogIndex                 index {0};      // 被提交的日志索引
    };

    /**
     * @brief 写入一个键值对；本节点不是 Leader 时自动转发请求。
     * @param client_id 客户端 ID，用于幂等去重。
     * @param seq 客户端请求序号，用于幂等去重。
     */
    m_sylar::Task<PutResult> put(const std::string& key, const std::string& value,
                                 ClientId client_id = 0, ClientRequestSeq seq = 0);

    /** @brief 接收其他节点转发的 put 请求，只执行本地写入。 */
    m_sylar::Task<void> handlePutRpc(std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session);

    // 选举与 Leader 运行
    /** @brief 发起一轮选举并收集其他节点的投票。 */
    m_sylar::Task<void, m_sylar::TaskBeginExecuter> startElection();

    /** @brief 周期性发送心跳并触发必要的日志复制。 */
    m_sylar::Task<void, m_sylar::TaskBeginExecuter> heartBeat();

    // 日志复制
    /**
     * @brief 作为 Leader 向其他节点复制日志，并处理日志前缀不匹配。
     * @param begin 起始日志索引。
     * @param count 要复制的日志条数，0 表示发送心跳。
     */
    m_sylar::Task<AppendEntriesTask::State> appendEntries(LogIndex begin, LogCount count);

    /**
     * @brief 向指定节点复制日志；调用方不需要额外加锁。
     * @param target 目标节点 ID 列表。
     * @param begin 起始日志索引。
     * @param count 要复制的日志条数，0 表示发送空包。
     */
    m_sylar::Task<AppendEntriesTask::State> appendEntriesTo(const std::vector<NodeId>& target,
                                                             LogIndex begin, LogCount count);

    /** @brief 当选 Leader 后查询各 Peer 的日志状态并初始化复制进度。 */
    m_sylar::Task<void> refreshPeerStates();

private:
    // 只在本节点是 leader 时调用
    m_sylar::Task<PutResult> localPut(const std::string& key, const std::string& value,
                                      ClientId client_id, ClientRequestSeq seq);

private:
    std::shared_ptr<RaftNodeCore> m_node;
    // 定时器设置
    TimestampMs m_election_interval_time {0};
    m_sylar::TimeTask::ptr m_election_timer {nullptr};      // 选举定时器
    m_sylar::TimeTask::ptr m_leader_timer {nullptr};        // 成为leader后的周期定时器
    std::atomic<TimestampMs> m_recent_leader_heart {0};
};

}
