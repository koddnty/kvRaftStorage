//
// Created by koddnty on 2026/11/30.
//
#pragma once
#include <atomic>
#include <memory>
#include <coroutine/coro20/task.hpp>
#include "log.hpp"
#include "raft_types.hpp"


namespace craft {


// 节点状态 ----------------------------------------
class NodeState {
public:
    using ptr = std::shared_ptr<NodeState>;
    enum class State {
        InValid,        // 不可用状态
        Follower,
        Candidate,
        Leader
    };

    enum class VoteState {
        RETRY,
        SUCCESS,
        FAILED
    };

    NodeState() = default;
    ~NodeState() = default;


    friend std::ostream& operator<<(std::ostream& os, const NodeState& p);

    m_sylar::Task<void> init(NodeId id, NodeCount node_count, const std::string& log_path);

    m_sylar::Task<bool> becomeFollower(Term term);  // 任意
    m_sylar::Task<bool> becomeCandidate();  // follower
    m_sylar::Task<bool> becomeLeader();  // candidate

    VoteState gainVote(NodeId id, Term term);  // 从 id 节点获得投票。
    m_sylar::Task<VoteState> castVote(NodeId id, Term term, const NodeLog& log,
                                      LogIndex last_log_index, Term last_log_term);

    void setTerm(Term term) { m_term = term; }  // 设置当前任期。

    [[nodiscard]] State getState() const { return m_node_state.load(std::memory_order_acquire); }
    [[nodiscard]] NodeId getId() const { return m_id; }
    [[nodiscard]] Term getTerm() const { return m_term; }
    [[nodiscard]] NodeId getVotedFor() const { return m_voted_for; }  // 获取投票对象。
    [[nodiscard]] int getVoteCount() const { return m_vote_count.load(); }
    [[nodiscard]] NodeCount getNodeCount() const { return m_votes.size(); }

private:
    std::atomic<State> m_node_state {State::InValid};             // 节点核心身份（跨协程读，用原子）
    NodeId m_id {-1};
    NodeId m_voted_for {-1};  // 投票给的节点。
    Term m_term {0};  // 当前任期。

    std::vector<uint8_t> m_votes {0};  // 节点投票信息。
    std::atomic<int> m_vote_count {1};                          // 当前节点收到的投票数, 更新任期后重置为1

    StateMeta m_meta;                           // 持久化
};


struct PeerState {
public:
    enum class State {
        Ready,      // 就绪
        Init        // 初始化中
    };
    LogIndex last_log_index = 0;
    Term last_log_term = 0;  // 对端最后一条日志的任期。
    LogIndex commit_log_index = 0;
    LogIndex next_index = 0;  // Leader 视角：下次给该 Peer 发日志的起始索引。
    LogIndex match_index = 0;  // Leader 视角：已确认复制到该 Peer 的最高索引。
    // 当前 Peer 复制请求的世代号。旧请求返回时如果序号不一致，结果必须丢弃。
    ReplicationSeq replication_seq = 0;
    State state {State::Init};
};


};
