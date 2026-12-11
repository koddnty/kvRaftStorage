//
// Created by koddnty on 2026/11/30.
//
#pragma once
#include <atomic>
#include <memory>
#include <coroutine/coro20/task.hpp>
#include "log.hpp"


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

    m_sylar::Task<void>  init(int id, size_t node_count, const std::string& log_path);

    m_sylar::Task<bool> becomeFollower(uint64_t term);         // 任意
    m_sylar::Task<bool> becomeCandidate();                     // follower
    m_sylar::Task<bool> becomeLeader();                        // candidate

    VoteState gainVote(int id, size_t term); // 从id节点获得了投票
    m_sylar::Task<NodeState::VoteState> castVote(int id, size_t term, const NodeLog& log,size_t last_log_index, size_t last_log_term); // 给身在term的节点一票

    void setTerm(const size_t term) {m_term = term;}

    [[nodiscard]] State getState() const {return m_node_state.load(std::memory_order_acquire);}
    [[nodiscard]] int getId() const {return m_id;}
    [[nodiscard]] size_t getTerm() const { return m_term; }
    [[nodiscard]] int64_t getVotedFor() const { return m_voted_for; }     // changed: 监控/调试用
    [[nodiscard]] int getVoteCount() const { return m_vote_count.load(); }
    [[nodiscard]] int getNodeCount() const {return m_votes.size(); }

private:
    std::atomic<State> m_node_state {State::InValid};             // 节点核心身份（跨协程读，用原子）
    int m_id {-1};
    int m_voted_for {-1};                            // 投票给的节点
    size_t m_term {0};                                          // 当前任期

    std::vector<size_t> m_votes {0};                             // 节点投票信息
    std::atomic<int> m_vote_count {1};                          // 当前节点收到的投票数, 更新任期后重置为1

    StateMeta m_meta;                           // 持久化
};


struct PeerState {
public:
    enum class State {
        Ready,      // 就绪
        Init        // 初始化中
    };
    uint64_t last_log_index = 0;
    uint64_t last_log_term = 0;   // 对端最后一条日志的任期（用于判断前缀是否一致）
    uint64_t commit_log_index = 0;
    uint64_t next_index = 0;      // leader 视角：下次给该 peer 发日志的起始索引
    uint64_t match_index = 0;     // leader 视角：已确认复制到该 peer 的最高索引
    State state {State::Init};
};


};