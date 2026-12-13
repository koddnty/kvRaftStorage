//
// Created by koddnty on 2026/12/6.
//
#include <cstring>
#include <random>
#include "node.hpp"
#include "kv/command.pb.h"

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




m_sylar::Task<void> RaftNodeClient::init(craft::RPC::RpcDefine& define, NodeId node_id, const std::string& log_path) {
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

    // 转发 put 的 RPC 入口（注册在 Raft 服务上，只做本地写入）
    m_node->getServer()->registeRoute("craft", "put",
        std::bind(&RaftNodeClient::handlePutRpc, this,
                  std::placeholders::_1, std::placeholders::_2));
    co_return;
}

// 把 put 组装成日志命令（Command{put}）
static std::string encodePutCommand(const std::string& key, const std::string& value,
                                    ClientId client_id, ClientRequestSeq seq) {
    craft::Command cmd;
    auto* p = cmd.mutable_put();
    p->set_client_id(client_id);
    p->set_seq(seq);
    p->set_key(key);
    p->set_value(value);
    return cmd.SerializeAsString();
}

// 只在本节点是 leader 时调用：追加 -> 复制 -> 等提交
m_sylar::Task<RaftNodeClient::PutResult> RaftNodeClient::localPut(const std::string& key,
                                                                 const std::string& value,
                                                                 ClientId client_id, ClientRequestSeq seq) {
    PutResult r;
    if (m_node->getState() != NodeState::State::Leader) {
        r.state = AppendEntriesTask::State::BadState;
        co_return r;
    }

    const std::string cmd = encodePutCommand(key, value, client_id, seq);
    const LogIndex idx = co_await m_node->appendLog(cmd, /*require_leader=*/true);
    if (idx == 0) {
        r.state = AppendEntriesTask::State::Failed;
        co_return r;
    }

    r.index = idx;
    r.state = co_await appendEntries(idx, 1);
    co_return r;
}

m_sylar::Task<RaftNodeClient::PutResult> RaftNodeClient::put(const std::string& key,
                                                             const std::string& value,
                                                             ClientId client_id, ClientRequestSeq seq) {
    // 自己是 leader：直接写
    if (m_node->getState() == NodeState::State::Leader) {
        co_return co_await localPut(key, value, client_id, seq);
    }

    // 否则转发给当前 leader
    const NodeId leader = m_node->getLeaderId();
    if (leader < 0 || leader == m_node->getId()) {
        co_return PutResult{AppendEntriesTask::State::BadState, 0};
    }

    auto req_bytes = std::make_shared<std::string>(
        encodePutCommand(key, value, client_id, seq));
    auto resp_bytes = std::make_shared<std::string>();
    co_await m_node->acquirePeerRpc(leader);
    if (m_node->getLeaderId() != leader) {
        m_node->releasePeerRpc(leader);
        co_return PutResult{AppendEntriesTask::State::BadState, 0};
    }
    auto st = co_await m_node->getClient()->call(leader, "craft", "put", req_bytes, resp_bytes);
    m_node->releasePeerRpc(leader);
    if (st != RPC::CallState::SUCCESS || resp_bytes->size() != sizeof(uint64_t)) {
        co_return PutResult{AppendEntriesTask::State::Failed, 0};
    }

    uint64_t idx = 0;
    std::memcpy(&idx, resp_bytes->data(), sizeof(idx));
    if (idx == 0) {
        co_return PutResult{AppendEntriesTask::State::Failed, 0};
    }
    co_return PutResult{AppendEntriesTask::State::Success, idx};
}

m_sylar::Task<void> RaftNodeClient::handlePutRpc(std::shared_ptr<RPC::Request> req,
                                                 RPC::RPCSession::ptr session) {
    uint64_t idx = 0;

    craft::Command cmd;
    if (cmd.ParseFromString(req->data()) && cmd.has_put()) {
        const auto& p = cmd.put();
        PutResult r = co_await localPut(p.key(), p.value(), p.client_id(), p.seq());  // 只本地写
        if (r.state == AppendEntriesTask::State::Success) { idx = r.index; }
    }

    RPC::Response resp;
    resp.set_id(req->id());
    resp.set_code(0);
    resp.set_data(std::string(reinterpret_cast<const char*>(&idx), sizeof(idx)));
    co_await session->co_sendRpcMessage(resp);
    co_return;
}


// 选举函数,选举超时后使用
m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeClient::startElection() {
    ElectionTask::ptr election = std::make_shared<ElectionTask>(m_node);
    std::shared_ptr<std::string> m_req = std::make_shared<std::string>();
    std::shared_ptr<std::string> m_resp = std::make_shared<std::string>();
    co_await election->run(m_req, m_resp);

    if (m_node->getState() != NodeState::State::Leader) { co_return; }

    // 日志进度对齐
    co_await refreshPeerStates();

    // 空命令追加
    const LogIndex noop_idx = co_await m_node->appendLog("", /*require_leader=*/true);
    if (noop_idx == 0) {
        M_SYLAR_LOG_WARN(g_logger) << "leader 追加 no-op 失败, term=" << m_node->getNodeState()->getTerm();
        co_return;
    }
    M_SYLAR_LOG_DEBUG(g_logger) << "leader " << m_node->getId() << " 追加 no-op, idx=" << noop_idx;

    co_await appendEntries(noop_idx, 1);
    co_return;
}

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntries(LogIndex begin, LogCount count) {
    std::vector<NodeId> targets;
    for (NodeId i = 0; i < static_cast<NodeId>(m_node->getNodeCount()); ++i) { targets.push_back(i); }

    co_return co_await appendEntriesTo(targets, begin, count);
}

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntriesTo
                (const std::vector<NodeId>& target, LogIndex begin, LogCount count) {
    auto task = std::make_shared<AppendEntriesTask>(m_node, begin, count);
    task->setTarget(target);
    co_await task->run(nullptr, nullptr);
    co_return task->getResult();
}

m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeClient::heartBeat() {
    if (m_node->getState() != NodeState::State::Leader) { co_return; }

    std::vector<NodeId> targets;
    for (NodeId i = 0; i < static_cast<NodeId>(m_node->getNodeCount()); ++i) { targets.push_back(i); }

    const LogIndex log_idx = co_await m_node->getLastLogIdx();   // 锁内取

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
        if (id >= 0 && static_cast<size_t>(id) < task->getPeerStates().size() &&
            task->getPeerStates()[id] == AppendEntriesTask::PeerState::Behind) {
            behind = true;
            break;
        }
    }
    if (behind) { co_await appendEntries(log_idx, 1); }
    co_return;
}




// 当选 leader 后，主动查询每个 peer 的日志状态，交给 core 写入本地进度。
// RPC 属于外壳职责，core 只负责"拿到状态后怎么记"。
m_sylar::Task<void> RaftNodeClient::refreshPeerStates() {
    const uint64_t leader_epoch = m_node->getLeaderEpoch();
    for (size_t i = 0; i < m_node->getNodeCount(); ++i) {
        if (static_cast<int>(i) == m_node->getId()) { continue; }
        if (m_node->getState() != NodeState::State::Leader) { co_return; }

        auto req_bytes  = std::make_shared<std::string>();
        auto resp_bytes = std::make_shared<std::string>();
        co_await m_node->acquirePeerRpc(static_cast<int>(i));
        if (m_node->getState() != NodeState::State::Leader
            || m_node->getLeaderEpoch() != leader_epoch) {
            m_node->releasePeerRpc(static_cast<int>(i));
            co_return;
        }
        auto cs = co_await m_node->getClient()->call(static_cast<int>(i), "craft", "logState",
                                                     req_bytes, resp_bytes);
        m_node->releasePeerRpc(static_cast<int>(i));
        if (cs != RPC::CallState::SUCCESS) { continue; }
        if (m_node->getState() != NodeState::State::Leader
            || m_node->getLeaderEpoch() != leader_epoch) {
            co_return;
        }

        craft::LogState st;
        if (!st.ParseFromString(*resp_bytes)) { continue; }

        co_await m_node->setPeerLogState(static_cast<int>(i),
                                           st.last_log_index(), st.last_log_term(),
                                           leader_epoch);
    }
    co_return;
}

}
