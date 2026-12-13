#pragma once
#include <vector>
#include <coroutine/coro20/task.hpp>
#include <sylar/basic/sync/lock.hpp>

#include "controller.hpp"
#include "rpc/rpcManager.hpp"
#include "log.hpp"
#include "types.pb.h"
#include "monitor/status_types.hpp"
#include "state.hpp"
#include "raft_types.hpp"

namespace craft {
class CraftTask;
class AppendEntriesTask;
class RaftNodeClient;
// 节点总控 ----------------------------------------
class RaftNodeCore : public std::enable_shared_from_this<RaftNodeCore> {
public:
    using ptr = std::shared_ptr<RaftNodeCore>;
    RaftNodeCore() = default;
    ~RaftNodeCore() = default;

    enum class RespCode {
        SUCCESS,            // 成功
        InvalidState,       // 状态错误：如非leader节点为发送了复制日志请求
        MisMatchLog,        // 日志不匹配
        TimedOut,           // 回复超时
        RPCFailed,          // 通信错误
        PersistError,       // 持久化错误
        CommitError,        // 提交错误
        Continue,           // 需要进一步操作，已经移交
        Other               // 其他
    };

    friend class CraftTask;
    friend class AppendEntriesTask;
    friend class RaftNodeClient;

    // 生命周期
    /**
     * @brief 初始化节点状态、日志、RPC 客户端和 RPC 路由。
     * @param define 集群节点与地址配置。
     * @param node_id 当前节点 ID。
     * @param log_path 日志存储根目录。
     */
    m_sylar::Task<void> init(craft::RPC::RpcDefine& define, NodeId node_id, const std::string& log_path);
    void start();  // 启动 RPC 服务。

    /** @brief 停止节点的 RPC 服务和后台任务。 */
    m_sylar::Task<void> stop();

    // 日志和状态变更
    /**
     * @brief 追加一条日志，并在需要时确认当前节点仍是 Leader。
     * @param cmd 要追加的状态机命令。
     * @param require_leader 是否在持锁后再次确认 Leader 身份。
     * @return 追加成功返回持久化日志索引，失败返回 0。
     */
    m_sylar::Task<LogIndex> appendLog(const std::string& cmd, bool require_leader = false);

    /** @brief 将节点切换为 Follower，并使旧 Leader 任务失效。 */
    m_sylar::Task<bool> becomeFollower(Term term);
    /** @brief 开始新一轮选举并切换为 Candidate。 */
    m_sylar::Task<bool> becomeCandidate();
    /** @brief 在赢得选举后切换为 Leader。 */
    m_sylar::Task<bool> becomeLeader();

    // RPC 请求处理
    /** @brief 处理来自其他节点的投票请求。 */
    m_sylar::Task<void> handleRequestVote(std::shared_ptr<RPC::Request> req,
                                           RPC::RPCSession::ptr session);
    /** @brief 处理 AppendEntries 请求并串行修改本地日志状态。 */
    m_sylar::Task<void> handleAppendEntries(std::shared_ptr<RPC::Request> req,
                                             RPC::RPCSession::ptr session);
    /** @brief 处理对端日志状态查询请求。 */
    m_sylar::Task<void> handleLogState(std::shared_ptr<RPC::Request> req,
                                       RPC::RPCSession::ptr session);

    // 节点状态设置
    void renewElectionDeadline(TimestampMs now, TimestampMs interval_ms) {
        m_recent_leader_heart.store(now, std::memory_order_relaxed);
        m_election_interval_time = interval_ms;
    }  // 刷新选举截止时间。

    // 节点状态查询
    [[nodiscard]] m_sylar::Task<craft::web::NodeView> statusView();
    [[nodiscard]] m_sylar::Task<LogIndex> getLastLogIdx();  // 获取最后一条日志索引。
    [[nodiscard]] NodeState::State getState() const { return m_state->getState(); }  // 获取节点角色。
    [[nodiscard]] NodeState::ptr getNodeState() const { return m_state; }  // 获取节点状态对象。
    [[nodiscard]] RPC::RPCClient::ptr getClient() const { return m_mgr->getClient(); }  // 获取 RPC 客户端。
    [[nodiscard]] RPC::RPCServer::ptr getServer() const { return m_mgr->getServer(); }  // 获取 RPC 服务端。
    [[nodiscard]] NodeId getLeaderId() const { return m_leader_id.load(std::memory_order_acquire); }  // 获取当前 Leader ID。
    [[nodiscard]] NodeCount getNodeCount() const { return m_node_count; }  // 获取集群节点数。
    [[nodiscard]] NodeLog::ptr getNodeLog() const { return m_log; }  // 获取日志对象。
    [[nodiscard]] NodeId getId() const { return m_id; }  // 获取当前节点 ID。
    [[nodiscard]] bool electionTimeout(TimestampMs now) const {  // 判断是否超过选举超时。
        return now - m_recent_leader_heart.load(std::memory_order_relaxed) > m_election_interval_time;
    }

protected:
    // 任务控制状态查询
    [[nodiscard]] LeaderEpoch getLeaderEpoch() const {
        return m_leader_epoch.load(std::memory_order_acquire);
    }  // 获取 Leader 任务世代。
    [[nodiscard]] bool isLeaderEpoch(Term term, LeaderEpoch epoch) const {
        return m_state->getState() == NodeState::State::Leader
            && m_state->getTerm() == term
            && getLeaderEpoch() == epoch;
    }  // 判断任务是否仍属于当前 Leader 世代。

    [[nodiscard]] Controller::ptr getController() const { return m_controller; }  // 获取状态控制器。

    // Peer 状态同步
    /** @brief 写入对端日志状态，并校验 Leader 世代仍然有效。 */
    m_sylar::Task<void> setPeerLogState(NodeId id, LogIndex last_index, Term last_term,
                                        LeaderEpoch expected_leader_epoch = 0);

    /** @brief 获取指定 Peer 的网络 RPC 锁。 */
    m_sylar::Task<void> acquirePeerRpc(NodeId id);
    void releasePeerRpc(NodeId id);  // 释放指定 Peer 的网络 RPC 锁。
    ReplicationSeq beginPeerReplication(NodeId id);  // 开始指定 Peer 的新复制世代。
    [[nodiscard]] ReplicationSeq getPeerReplicationSeq(NodeId id) const;  // 获取指定 Peer 的复制序号。
    [[nodiscard]] bool isPeerReplicationCurrent(NodeId id, ReplicationSeq seq) const;  // 检查复制序号是否仍有效。

    // 核心状态修改
    /** @brief 校验心跳任期并生成 AppendEntries 响应。 */
    m_sylar::Task<AppendEntriesReply> handleHeartBeat(const AppendEntriesArgs& entry);
    /** @brief 更新 Peer 复制进度；调用方必须持有 Controller 锁。 */
    void setPeerProgress(NodeId id, LogIndex last_index, Term last_term,
                         LogIndex next_index, LogIndex match_index, PeerState::State state);

    // Peer 状态查询；调用方必须持有 Controller 锁。
    [[nodiscard]] LogIndex getPeerNextIndex(NodeId id) const;  // 获取 Peer 的 nextIndex。
    [[nodiscard]] LogIndex getPeerMatchIndex(NodeId id) const;  // 获取 Peer 的 matchIndex。
    [[nodiscard]] LogIndex getPeerLastLogIndex(NodeId id) const;  // 获取 Peer 的最后日志索引。
    [[nodiscard]] Term getPeerLastLogTerm(NodeId id) const;  // 获取 Peer 的最后日志任期。


private:
    m_sylar::CoMutex m_mutex;       // 资源锁

    NodeId m_id {-1};                                                           // 节点 ID。
    NodeState::ptr m_state;
    NodeLog::ptr m_log;      // 日志记录
    NodeCount m_node_count {0};                                                 // 总节点数。
    std::atomic<int> m_rpc_state {0};           // -1 错误, 0 未初始化， 1 未开始， 2 已启动， 3 stop
    craft::RPCManager* m_mgr {nullptr};
    std::vector<PeerState> m_peers_state;      // 对端节点状态
    // 每个 Peer 一把网络阶段的串行锁：不同 Peer 可以并行，同一 Peer 不交错发送请求。
    std::vector<std::shared_ptr<m_sylar::CoMutex>> m_peer_rpc_mutexes;


    // 控制器
    Controller::ptr m_controller = std::make_shared<Controller>(m_mutex);

    // 选举时间状态（外壳通过 electionTimeout / renewElectionDeadline 访问）
    TimestampMs m_election_interval_time {0};
    std::atomic<TimestampMs> m_recent_leader_heart {0};
    std::atomic<NodeId> m_leader_id {-1};               // 当前 Leader 的 ID。
    std::atomic<LeaderEpoch> m_leader_epoch {0};      // 失去 Leader 身份后使旧任务失效。
};



}
