#pragma once
#include <coroutine/coro20/task.hpp>
#include "controller.hpp"
#include "node_core.hpp"
#include "state.hpp"        // NodeState

namespace craft { class RaftNodeCore; }   // 前向声明：node_core.hpp 也包含本文件


namespace craft {
template<class FormateData>
std::shared_ptr<std::string> FormateToRaw(const FormateData& origin) {
    std::shared_ptr<std::string> value = std::make_shared<std::string>();
    *value = origin.SerializeAsString();
    return value;
}
template<class FormateData>
FormateData RawToFormate(const std::shared_ptr<std::string>& raw) {
    if (!raw) {return {}; }
    FormateData value;
    value.ParseFromString(*raw);
    return value;
}


// 操作集合
class CraftTask {
public:
    friend Controller;
    using ptr = std::shared_ptr<CraftTask>;
    enum class TaskState{       // 操作状态（不是操作结果）
        SUCCESS,
        TIMEOUT,
        CHANGED,
        UNKNOWN         // 其他错误
    };
    explicit CraftTask(const std::shared_ptr<RaftNodeCore>& node) : m_node(node) {};
    CraftTask(const CraftTask& other) = default;

    /** @brief 保存任务执行前的核心状态快照。 */
    virtual bool storeState(std::shared_ptr<RaftNodeCore> node) = 0;
    /** @brief 检查网络 I/O 返回后核心状态是否仍与快照一致。 */
    virtual TaskState checkState(std::shared_ptr<RaftNodeCore> node) = 0;
    /** @brief 执行任务主体；网络阶段由具体任务组织。 */
    virtual m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node,
                                     std::shared_ptr<std::string> req,
                                     std::shared_ptr<std::string> resp) = 0;
    /** @brief 状态发生变化时取消或收尾任务。 */
    virtual m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node,
                                         TaskState state, NodeState::ptr curr_state);

    /** @brief 判断当前任务是否仍可向指定 Peer 发起 RPC。 */
    virtual bool canIssueRpc(const std::shared_ptr<RaftNodeCore>& node, int peer_id) const {
        (void)node;
        (void)peer_id;
        return true;
    }

    /** @brief 解锁状态控制器，执行任务，再重新检查状态。 */
    m_sylar::Task<void> run(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp);

    /**
     * @brief 向全部 Peer 发起 RPC，并在返回后重新获取状态锁。
     * @return 成功收到响应的节点 ID。
     */
    m_sylar::Task<std::vector<NodeId>> call(std::string service, std::string method,
                                               std::shared_ptr<std::string> req,
                                               std::vector<std::shared_ptr<std::string>>& resp);

    /**
     * @brief 向指定 Peer 发起 RPC，并在返回后重新获取状态锁。
     * @param peers 目标节点 ID 列表。
     * @return 成功收到响应的节点 ID。
     */
    m_sylar::Task<std::vector<NodeId>> call(std::string service, std::string method,
                                               std::shared_ptr<std::string> req,
                                               std::vector<std::shared_ptr<std::string>>& resp,
                                               const std::vector<NodeId>& peers);

    [[nodiscard]] bool getValid() const { return m_valid; }  // 获取任务有效性。
protected:
    std::shared_ptr<RaftNodeCore> getNode() const {return m_node; }
private:
    bool m_valid = true;
    std::shared_ptr<RaftNodeCore> m_node;
};




// 具体操作
// 选举任务 ========================================
class ElectionTask : public CraftTask {
public:
    explicit ElectionTask(std::shared_ptr<RaftNodeCore> node) : CraftTask(std::move(node)) {}
    bool storeState(std::shared_ptr<RaftNodeCore> node) override;
    TaskState checkState(std::shared_ptr<RaftNodeCore> node) override;
    m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node,
                             std::shared_ptr<std::string> req,
                             std::shared_ptr<std::string> resp) override;
    m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node,
                                 TaskState state, NodeState::ptr curr_state) override;

private:
    NodeState::State m_state {NodeState::State::InValid};
    Term m_term {0};
    NodeId m_candidate {-1};
    LogIndex m_last_log_idx {0};
    Term m_last_log_term {0};
};


// 日志复制任务 ========================================
class AppendEntriesTask : public CraftTask {
public:
    enum class State{           // 操作结果
        Success,
        NoLog,
        Failed,
        BadState,
        Continue,
        CommitFailed,           // 提交但失败了
        Invalid             //  不合法的状态
    };

    enum class PeerState {      // 单个节点的执行状态（索引 = 节点 id）
        Pending,                // 还没处理
        Success,                // 已追平
        Behind,                 // 日志落后（可回退重试）
        RpcFailed,              // 没拿到回包
        HigherTerm              // 对方 term 更高
    };

    explicit AppendEntriesTask(const std::shared_ptr<RaftNodeCore>& node,
                               LogIndex begin, LogCount count);
    bool storeState(std::shared_ptr<RaftNodeCore> node) override;
    CraftTask::TaskState checkState(std::shared_ptr<RaftNodeCore> node) override;
    m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node,
                             std::shared_ptr<std::string> req,
                             std::shared_ptr<std::string> resp) override;
    m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node,
                                 TaskState state, NodeState::ptr curr_state) override;
    bool canIssueRpc(const std::shared_ptr<RaftNodeCore>& node, int peer_id) const override;

    void setTarget(const std::vector<NodeId>& peers);  // 设置本轮复制目标。

    [[nodiscard]] State getResult() const { return m_code; }  // 获取本轮任务结论。
    [[nodiscard]] const std::vector<PeerState>& getPeerStates() const {
        return m_peer_state;
    }  // 获取各 Peer 的执行状态。

private:
    void markPeer(NodeId id, PeerState st);
    // 把 [from, last] 这一批发给 m_batch 里的节点；返回 false 表示本轮应终止（状态坏了）
    m_sylar::Task<bool> sendBatch(std::shared_ptr<RaftNodeCore> node, LogIndex from,
                                  LogIndex last, bool withEntries);

    // 复制失败时直接查对端日志状态，返回 last_log_index（失败返回 0）。
    // 只在 AppendEntriesTask 内部用，调用时持有 Controller 锁。
    m_sylar::Task<LogIndex> refreshPeer(std::shared_ptr<RaftNodeCore> node, NodeId id);

private:
    Term m_term {0};
    LeaderEpoch m_leader_epoch {0};
    NodeState::State m_state {NodeState::State::InValid};
    std::vector<NodeId> m_targets{};
    std::vector<PeerState> m_peer_state;   // 每节点状态
    std::vector<LogIndex> m_next;          // 每个节点的 nextIndex（0 = 放弃）
    std::vector<LogIndex> m_match;         // 每个节点已确认的 matchIndex
    std::vector<uint8_t>  m_retry;         // 每个节点刷新状态的次数
    std::vector<ReplicationSeq> m_peer_seq;  // 本任务在每个 Peer 上的复制序号
    std::vector<NodeId> m_batch;            // 本轮实际发送的节点

    LogIndex m_begin {0};
    LogCount m_count {0};
    State m_code {State::Invalid};          // 任务结论
};



;}
