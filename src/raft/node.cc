//
// Created by koddnty on 2026/12/6.
//
#include <random>
#include "node.hpp"

namespace craft {
static auto g_logger = M_SYLAR_LOG_NAME("craft");

static inline m_sylar::ConfigVar<size_t>::ptr g_followerElectionTimeMin =
    m_sylar::ConfigManager::LookUp<size_t>
    ("kRaftTimer.followerElectionTimeMin", 400, kRpcConfId,
                                           "最短选举超时定时器时间ms");
static inline m_sylar::ConfigVar<size_t>::ptr g_followerElectionTimeMax =
    m_sylar::ConfigManager::LookUp<size_t>
    ("kRaftTimer.followerElectionTimeMax", 650, kRpcConfId,
                                           "最长选举超时定时器时间ms");
static inline m_sylar::ConfigVar<size_t>::ptr g_leaderHeartBeatTime =
    m_sylar::ConfigManager::LookUp<size_t>
    ("kRaftTimer.leaderHeartBeatTime", 150, kRpcConfId,
                                           "leader心跳循环时间ms");

static uint64_t getRandFollowerElectionTimeMs() {
    static std::mt19937 m_rng(std::random_device{}());
    static std::uniform_int_distribution<uint64_t> m_election_dist(g_followerElectionTimeMin->getValue(),
                                                                   g_followerElectionTimeMax->getValue());
    return m_election_dist(m_rng);
}




m_sylar::Task<void> RaftNodeClient::init(craft::RPC::RpcDefine& define, int node_id, const std::string& log_path) {
    // 先初始化 core（日志/状态/RPC），再建定时器
    co_await m_node->init(define, node_id, log_path);

    // 选举的时间状态放在 core，这里只负责刷新
    m_node->renewElectionDeadline(m_sylar::GetCurrentTime_ms(), getRandFollowerElectionTimeMs());

    auto self = shared_from_this();

    // 选举定时器：每个 tick 检查一次是否真的超时
    if (m_election_timer != nullptr) { m_election_timer->cancel(); m_election_timer = nullptr; }
    m_election_timer = m_sylar::TimeTask::create(getRandFollowerElectionTimeMs(), true,
        [self](m_sylar::TimeTask::ptr) -> m_sylar::Task<void> {
            if (self->m_node->getState() == NodeState::State::Leader) { co_return; }

            const uint64_t curr = m_sylar::GetCurrentTime_ms();
            if (!self->m_node->electionTimeout(curr)) { co_return; }

            // 超时：重新随机下一次截止时间，再发起选举
            self->m_node->renewElectionDeadline(curr, getRandFollowerElectionTimeMs());
            m_sylar::IOManager::getInstance()->schedule(m_sylar::TaskCoro20::create_coro(
                std::bind(&RaftNodeClient::startElection, self)));
            co_return;
        });
    m_sylar::TimeManager::getInstance()->addTimer(m_election_timer);

    // 心跳定时器：只有 leader 才发
    if (m_leader_timer != nullptr) { m_leader_timer->cancel(); m_leader_timer = nullptr; }
    m_leader_timer = m_sylar::TimeTask::create(g_leaderHeartBeatTime->getValue(), true,
        [self](m_sylar::TimeTask::ptr) -> m_sylar::Task<void> {
            if (self->m_node->getState() != NodeState::State::Leader) { co_return; }
            m_sylar::IOManager::getInstance()->schedule(m_sylar::TaskCoro20::create_coro(
                std::bind(&RaftNodeClient::heartBeat, self)));
            co_return;
        });
    m_sylar::TimeManager::getInstance()->addTimer(m_leader_timer);
    co_return;
}

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::put(const std::string& cmd) {
    // 使用函数
    if (m_node->getState() != NodeState::State::Leader) {co_return AppendEntriesTask::State::BadState; }
    // 日志和任期匹配,进行日志复制
    // 日志追加
    uint64_t rt = co_await m_node->appendLog(cmd, /*require_leader=*/true);
    if (rt == 0) {
        co_return AppendEntriesTask::State::Failed;
    }
    AppendEntriesTask::State st = co_await appendEntries(rt, 1);
    co_return st; 
}



// 选举函数,选举超时后使用
m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeClient::startElection() {
    ElectionTask::ptr election = std::make_shared<ElectionTask>(m_node);
    std::shared_ptr<std::string> m_req = std::make_shared<std::string>();
    std::shared_ptr<std::string> m_resp = std::make_shared<std::string>();
    co_await election->run(m_req, m_resp);

    if (m_node->getState() != NodeState::State::Leader) { co_return; }

    // 当选后追加一条 no-op（空命令）并复制：
    // 它是本任期条目，被多数派确认后 commit 会一并追上所有历史日志。
    // 否则断电/换届后 commit 会一直停在 0，直到第一条用户写入。
    const uint64_t noop_idx = co_await m_node->appendLog("", /*require_leader=*/true);
    if (noop_idx == 0) {
        M_SYLAR_LOG_WARN(g_logger) << "leader 追加 no-op 失败, term=" << m_node->getNodeState()->getTerm();
        co_return;
    }
    M_SYLAR_LOG_DEBUG(g_logger) << "leader " << m_node->getId() << " 追加 no-op, idx=" << noop_idx;

    co_await appendEntries(noop_idx, 1);
    co_return;
}

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntries(uint64_t begin, uint64_t count) {
    std::vector<uint64_t> targets;
    for (uint64_t i = 0; i < m_node->getNodeCount(); ++i) { targets.push_back(i); }

    co_return co_await appendEntriesTo(targets, begin, count);
}

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntriesTo
                (const std::vector<uint64_t>& target, uint64_t begin, uint64_t count) {
    auto task = std::make_shared<AppendEntriesTask>(m_node, begin, count);
    task->setTarget(target);
    co_await task->run(nullptr, nullptr);
    co_return task->getResult();
}

m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeClient::heartBeat() {
    if (m_node->getState() != NodeState::State::Leader) { co_return; }

    std::vector<uint64_t> targets;
    for (uint64_t i = 0; i < m_node->getNodeCount(); ++i) { targets.push_back(i); }

    const uint64_t log_idx = co_await m_node->lastLogIdx();   // 锁内取

    // count == 0：空包心跳
    auto task = std::make_shared<AppendEntriesTask>(m_node, log_idx, 0);
    task->setTarget(targets);
    co_await task->run(nullptr, nullptr);

    if (task->getResult() != AppendEntriesTask::State::Success) {
        M_SYLAR_LOG_ERROR(g_logger) << "心跳请求失败， reason: " << (int)task->getResult();
        co_return;
    }

    // 有心跳发现落后：补一次真实复制（不用每个 peer 各发一次）
    bool behind = false;
    for (auto id : targets) {
        if (id < task->getPeerStates().size() &&
            task->getPeerStates()[id] == AppendEntriesTask::PeerState::Behind) {
            behind = true;
            break;
        }
    }
    if (behind) { co_await appendEntries(log_idx, 1); }
    co_return;
}



}
