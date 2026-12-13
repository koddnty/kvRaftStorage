#include "state.hpp"


namespace craft {
static auto g_logger = M_SYLAR_LOG_NAME("craft");


// 节点状态 ----------------------------------------
std::ostream& operator<<(std::ostream& os, const NodeState& p) {
    os << "term: " << p.m_term
        << "\nvote for: " << p.m_voted_for
        << "\nrole: ";
    switch (p.m_node_state.load(std::memory_order_acquire)) {
        case NodeState::State::Follower:
            os << "Follower";
            break;
        case NodeState::State::Candidate:
            os << "Candidate";
            break;
        case NodeState::State::Leader:
            os << "Leader";
            break;
        default:
            os << "Unknown";
            break;
    }
    return os;
}



m_sylar::Task<void> NodeState::init(NodeId id, NodeCount node_count, const std::string& log_path) {
    m_id = id;
    m_votes.resize(node_count, 0);

    StateMeta::State st =  co_await m_meta.load(id, log_path);
    if (st == StateMeta::State::Failed) {
        M_SYLAR_LOG_FATAL(g_logger) << "加载节点状态信息失败";
        exit(1);
    }
    else if (st == StateMeta::State::Create) {
        M_SYLAR_LOG_INFO(g_logger) << "初始化新的节点";
    }

    m_voted_for = m_meta.getVotedFor();
    m_term = m_meta.getCurrentTerm();

    M_SYLAR_LOG_INFO(g_logger) << "NodeState 初始化成功";
}

m_sylar::Task<bool> NodeState::becomeFollower(Term term) {
    if (term < m_term) {
        M_SYLAR_LOG_ERROR(g_logger) << "变为follower时term减小";
        co_return false;
    }

    if (term > m_term) {
        // changed: 任期前进 ⇒ 本任期还没投票；先落盘（否则重启后可能重复投票）
        m_term = term;
        m_voted_for = -1;
        m_node_state.store(State::Follower, std::memory_order_release);
        m_meta.setCurrentTerm(m_term);
        m_meta.setVotedFor(m_voted_for);
        if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {
            M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
            exit(1);
        }
    }
    else {
        // changed: 同任期只是降级，投票记录保持不变（本任期确实投过票）
        m_node_state.store(State::Follower, std::memory_order_release);
    }
    M_SYLAR_LOG_INFO(g_logger) << "节点状态更新:\n" << *this;
    co_return true;
}


m_sylar::Task<bool>  NodeState::becomeCandidate() {
    m_node_state.store(State::Candidate, std::memory_order_release);
    m_voted_for = m_id;

    m_term++;
    // 重置投票列表
    for (uint8_t& m_vote : m_votes) {
        m_vote = 0;
    }
    m_votes[m_id] = 1;
    m_vote_count = 1;

    m_meta.setCurrentTerm(m_term);
    m_meta.setVotedFor(m_id);
    if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {   // changed: 落盘失败直接停
        M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
        exit(1);
    }
    M_SYLAR_LOG_INFO(g_logger) << "节点状态更新:\n" << *this;
    co_return true;
}


m_sylar::Task<bool>  NodeState::becomeLeader() {
    M_SYLAR_LOG_INFO(g_logger) << "节点 " << m_id << " 成为leader";
    if (m_node_state.load(std::memory_order_acquire) != State::Candidate) {
        M_SYLAR_LOG_WARN(g_logger) << "无效状态：无法从非candidate状态转换到leader状态，当前状态：" << static_cast<int>(m_node_state.load(std::memory_order_acquire));
        co_return false;
    }

    m_node_state.store(State::Leader, std::memory_order_release);
    m_voted_for = m_id;

    m_meta.setCurrentTerm(m_term);
    m_meta.setVotedFor(m_id);
    if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {   // changed: 落盘失败直接停
        M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
        exit(1);
    }
    M_SYLAR_LOG_INFO(g_logger) << "节点状态更新:\n" << *this;
    co_return true;
}


// 从id节点获得了一票
NodeState::VoteState NodeState::gainVote(NodeId id, Term term) {
    if (term != m_term || m_node_state.load(std::memory_order_acquire) != State::Candidate) {
        return VoteState::FAILED;
    }

    if (id < 0 || static_cast<size_t>(id) >= m_votes.size()) {
        return VoteState::FAILED;
    }

    if (m_votes[id] != 0) {
        return VoteState::FAILED;
    }

    m_votes[id] = 1;
    ++m_vote_count;
    return VoteState::SUCCESS;
}


m_sylar::Task<NodeState::VoteState> NodeState::castVote(NodeId id, Term term,
                                                        const NodeLog& log,
                                                        LogIndex last_log_index,
                                                        Term last_log_term) {
    if (term < m_term) {
        co_return VoteState::FAILED;
    }

    if (term > m_term) {
        m_term = term;
        m_node_state.store(State::Follower, std::memory_order_release);
        m_voted_for = -1;
        // changed: 任期前进必须先落盘再返回 RETRY（否则崩溃后任期回退，可能重复投票）
        m_meta.setCurrentTerm(m_term);
        m_meta.setVotedFor(m_voted_for);
        if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {
            M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
            exit(1);
        }
        co_return VoteState::RETRY;
    }

    if (m_voted_for != -1 && m_voted_for != id) {
        co_return VoteState::FAILED;
    }

    if (last_log_term < log.getLastLogTerm()) {
        co_return VoteState::FAILED;
    }

    if (last_log_term == log.getLastLogTerm() &&
        last_log_index < log.getLastLogIdx()) {
        co_return VoteState::FAILED;
    }

    m_voted_for = id;

    m_meta.setCurrentTerm(m_term);
    m_meta.setVotedFor(id);
    if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {   // changed: 授票必须先落盘再回复
        M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
        exit(1);
    }
    co_return VoteState::SUCCESS;
}

};
