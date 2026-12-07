//
// Created by koddnty on 2026/12/4.
//
#include "tasks.hpp"
#include "node_core.hpp"   // 任务实现需要 RaftNodeCore 完整定义

namespace craft {
static auto g_logger = M_SYLAR_LOG_NAME("craft");


m_sylar::Task<void> CraftTask::complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) {
    M_SYLAR_LOG_INFO(g_logger) << "未处理的状态不匹配问题，任务取消";
    co_return ;
}

m_sylar::Task<void> CraftTask::run(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) {
    co_await m_node->getController()->acquire();
    m_valid = true;
    try {
        co_await task(m_node, req, resp);
    } catch (const std::exception& e) {
        M_SYLAR_LOG_ERROR(g_logger) << "task 异常: " << e.what();
    } catch (...) {
        M_SYLAR_LOG_ERROR(g_logger) << "task 未知异常";
    }
    co_await m_node->getController()->release();
}

// 解锁任务队列-执行网络IO-检查状态-继续任务/返回状态
m_sylar::Task<std::vector<uint64_t>> CraftTask::call(const std::string service, const std::string method,
                        std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp) {
    auto peers = std::vector<size_t>(m_node->getNodeCount());
    for (int i = 0; i < peers.size(); i++) {
        peers[i] = i;
    }
    co_return co_await call(service, method, req, resp, peers);
}

m_sylar::Task<std::vector<uint64_t>> CraftTask::call(const std::string service, const std::string method,
                        std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp, const std::vector<uint64_t>& peers) {
    // 存储当前状态
    storeState(m_node);
    // 状态解锁
    co_await m_node->getController()->release();
    // 执行IO操作 TODO升级为并发请求
    std::vector<uint64_t> result;
    resp.resize(m_node->getNodeCount());
    for (auto& r : resp) {
        if (!r) { r = std::make_shared<std::string>(); }    // ← 出参必须先分配
    }
    for (auto node_id : peers) {
        if (m_node->getNodeState()->getId() == node_id) {
            result.push_back(node_id);
            continue;
        }

        RPC::CallState st = co_await m_node->getClient()->call(node_id, service, method, req, resp[node_id]);
        if (st != RPC::CallState::SUCCESS) {
            M_SYLAR_LOG_DEBUG(g_logger) << "和节点 " << node_id << " 通信发生错误: " << (uint64_t)st;
            continue;
        }

        // 成功
        result.push_back(node_id);
    }

    // 状态锁定
    co_await m_node->getController()->acquire();
    // 状态对比
    auto st = checkState(m_node);
    if (TaskState::SUCCESS != st) {
        // 失败进入completeion(reason), 取消任务
        co_await complete(m_node, st, m_node->getNodeState());
        m_valid = false;
    }
    // 成功继续
    co_return result;
}



// ========================================
bool ElectionTask::storeState(std::shared_ptr<RaftNodeCore> node) {
    m_term = node->getNodeState()->getTerm();
    m_candidate = node->getNodeState()->getId();
    m_state = node->getNodeState()->getState();
    m_last_log_idx = node->getNodeLog()->getLastLogIdx();
    m_last_log_term = node->getNodeLog()->getLastLogTerm();
    return true;
}

ElectionTask::TaskState ElectionTask::checkState(std::shared_ptr<RaftNodeCore> node) {
    if (m_term == node->getNodeState()->getTerm() &&
        m_state == node->getNodeState()->getState() &&
        m_candidate == node->getNodeState()->getId() &&
        m_last_log_idx == node->getNodeLog()->getLastLogIdx() &&
        m_last_log_term == node->getNodeLog()->getLastLogTerm()) {
        return TaskState::SUCCESS;
    }
    return TaskState::CHANGED;
}

m_sylar::Task<void> ElectionTask::task(RaftNodeCore::ptr node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) {
    // 成为candidatte
    if (node->getState() == NodeState::State::Leader) { 
        co_return;
    }
    co_await node->becomeCandidate();
    // 装配请求
    auto req_bytes = std::make_shared<std::string>();
    craft::RequestVoteArgs req_vote;
    req_vote.set_term(node->getNodeState()->getTerm());                      // 任期
    req_vote.set_candidate_id(node->getNodeState()->getId());                 // 节点id
    req_vote.set_last_log_index(node->getNodeLog()->getLastLogIdx());
    req_vote.set_last_log_term(node->getNodeLog()->getLastLogTerm());
    *req_bytes = req_vote.SerializeAsString();




    // 轮训所有节点, 发送成为leader的请求.
    std::vector<std::shared_ptr<std::string>> resp_bytes;
    // TODO 改为并行发送请求
    auto successed = co_await call("craft", "requestVote", req_bytes, resp_bytes);
    if (!getValid()) {co_return; }
    for (auto id : successed) {
        auto reply = RawToFormate<RequestVoteReply>(resp_bytes[id]);
        if (node->getNodeState()->getTerm() < reply.term()) {
            M_SYLAR_LOG_INFO(g_logger) << "节点 " << id << " 的 term(" << reply.term()
                                       << ") 更高，终止选举并回退为 follower";
            co_await node->becomeFollower(reply.term());
            co_return;
        }
        if (reply.vote_granted() != true) {
            M_SYLAR_LOG_DEBUG(g_logger) << "节点 " << id << " 拒绝了投票 (term=" << reply.term() << ")";
            continue;
        }
        if (node->getNodeState()->gainVote(id, reply.term()) == NodeState::VoteState::SUCCESS) {
            // 从i中获得了一个投票
            M_SYLAR_LOG_DEBUG(g_logger) << "从节点 " << id << " 中获得一个投票，当前状态：term "
                << node->getNodeState()->getTerm()
                << " votes: " << node->getNodeState()->getVoteCount() << "/" << node->getNodeState()->getNodeCount();
        }
        else {
            M_SYLAR_LOG_INFO(g_logger) << "未能从节点 " << id << " 中获得投票";
        }
    }

    // 投票结果完成
    if (node->getNodeState()->getVoteCount() * 2 > node->getNodeState()->getNodeCount()) {
        co_await node->becomeLeader();
    }
    // 同步状态信息
    co_return;
}

m_sylar::Task<void> ElectionTask::complete(RaftNodeCore::ptr node, TaskState state, NodeState::ptr curr_state) {
    if (state != TaskState::SUCCESS) {
        M_SYLAR_LOG_INFO(g_logger) << "选举失败";
    }
    co_return;
}



// ========================================
AppendEntriesTask::AppendEntriesTask(const std::shared_ptr<RaftNodeCore>& node, uint64_t begin, uint64_t count) :
    CraftTask(node), m_begin(begin), m_count(count) {
    m_targets.resize(node->getNodeCount());
    for (int i = 0; i < m_targets.size(); i++) {
        m_targets[i] = i;
    }
    m_peer_state.assign(node->getNodeCount(), PeerState::Pending);
}

bool AppendEntriesTask::storeState(std::shared_ptr<RaftNodeCore> node) {
    m_term = node->getNodeState()->getTerm();
    m_state = node->getNodeState()->getState();
    return true;
}

CraftTask::TaskState AppendEntriesTask::checkState(std::shared_ptr<RaftNodeCore> node) {
    if (m_term == node->getNodeState()->getTerm() &&
        m_state == node->getNodeState()->getState()) {
        return TaskState::SUCCESS;
    }
    return TaskState::CHANGED;
}

m_sylar::Task<void> AppendEntriesTask::task(RaftNodeCore::ptr node,
                                            std::shared_ptr<std::string> req,
                                            std::shared_ptr<std::string> resp) {
    const uint64_t last_log = node->getNodeLog()->getLastLogIdx();

    if (m_begin > last_log) {
        M_SYLAR_LOG_ERROR(g_logger) << "尝试复制不存在的日志，索引为: " << m_begin
                                    << "  当前最新索引: " << last_log;
        m_code = State::NoLog;
        co_return;
    }
    if (node->getState() != NodeState::State::Leader) {
        m_code = State::BadState;
        co_return;
    }
    if (m_count > 0 && m_begin == 0) {          // 0 是哨兵，不能作为复制起点
        m_code = State::NoLog;
        co_return;
    }

    const uint64_t last = (m_count > 0) ? (m_begin + m_count - 1) : m_begin;
    if (last > last_log) { m_code = State::NoLog; co_return; }

    const size_t n = node->getNodeCount();
    const int self = node->getId();

    // 每个节点的 nextIndex：初始 = begin；自己视为已追平
    m_next.assign(n, m_begin);
    if (self >= 0 && static_cast<size_t>(self) < n) { m_next[self] = last + 1; }

    // 心跳（count == 0）：一轮空包，不回退
    if (m_count == 0) {
        m_batch = m_targets;
        if (!co_await sendBatch(node, m_begin, m_begin, /*withEntries=*/false)) { co_return; }
        m_code = State::Success;
        co_return;
    }

    // 复制：按 per-peer nextIndex 分组发送，失败的回退一格后重发
    while (true) {
        uint64_t from = 0;
        bool any = false;
        for (auto id : m_targets) {
            if (m_next[id] == 0 || m_next[id] > last) { continue; }
            if (!any || m_next[id] < from) { from = m_next[id]; any = true; }
        }
        if (!any) { break; }                     // 都追平或都放弃

        m_batch.clear();
        for (auto id : m_targets) { if (m_next[id] == from) { m_batch.push_back(id); } }

        if (!co_await sendBatch(node, from, last, /*withEntries=*/true)) { co_return; }
    }

    // 多数派：自己 + 已追平到 last 的节点
    int ok = 1;
    for (auto id : m_targets) { if (m_next[id] > last) { ++ok; } }

    if (ok * 2 > static_cast<int>(n)) {
        const uint64_t term = node->getNodeState()->getTerm();
        if (node->getState() == NodeState::State::Leader
            && node->getNodeLog()->getTermAt(last).value_or(0) == term
            && last > node->getNodeLog()->getCommitIndex()) {
            if (!node->getNodeLog()->commitLog(last)) {
                M_SYLAR_LOG_ERROR(g_logger) << "日志提交失败 idx=" << last;
                m_code = State::CommitFailed;
                co_return;
            }
            M_SYLAR_LOG_DEBUG(g_logger) << "leader " << node->getId()
                                        << " 日志提交至 " << last;
        }
        m_code = State::Success;
        co_return;
    }

    m_code = State::NoLog;                       // 没凑齐多数派（回退已在内部做完）
    co_return;
}

m_sylar::Task<bool> AppendEntriesTask::sendBatch(RaftNodeCore::ptr node, uint64_t from,
                                                 uint64_t last, bool withEntries) {
    const uint64_t prev = (from == 0) ? 0 : from - 1;

    AppendEntriesArgs args;
    args.set_leader_id(node->getId());
    args.set_term(node->getNodeState()->getTerm());
    args.set_leader_commit(node->getNodeLog()->getCommitIndex());
    args.set_prev_log_index(prev);
    args.set_prev_log_term(prev == 0 ? 0 : node->getNodeLog()->getTermAt(prev).value_or(0));

    if (withEntries && last >= from) {
        auto entries = node->getNodeLog()->getEntriesFrom(from, static_cast<int32_t>(last - from + 1));
        for (auto& e : entries) { args.add_entries()->CopyFrom(e); }
    }

    auto req_bytes = std::make_shared<std::string>(args.SerializeAsString());
    std::vector<std::shared_ptr<std::string>> resp_bytes;

    auto successed = co_await call("craft", "appendEntries", req_bytes, resp_bytes, m_batch);
    if (!getValid()) {                 // 放锁期间 term/角色变了
        m_code = State::Failed;
        co_return false;
    }

    // 本批节点先都按"没回包"处理，有回包再覆盖
    for (auto id : m_batch) {
        markPeer(id, PeerState::RpcFailed);
        m_next[id] = 0;
    }

    for (auto id : successed) {
        if (static_cast<int>(id) == node->getId()) { continue; }   // call 会把自己也放进结果

        auto reply = RawToFormate<AppendEntriesReply>(resp_bytes[id]);

        if (reply.term() > node->getNodeState()->getTerm()) {
            markPeer(id, PeerState::HigherTerm);
            m_next[id] = 0;
            co_await node->becomeFollower(reply.term());
            m_code = State::BadState;
            co_return false;
        }
        if (!reply.success()) {
            markPeer(id, PeerState::Behind);
            m_next[id] = (from > 1) ? (from - 1) : 0;    // 回退一格；退到底就放弃
            continue;
        }
        markPeer(id, PeerState::Success);
        m_next[id] = last + 1;                           // 已追平
    }
    co_return true;
}

m_sylar::Task<void> AppendEntriesTask::complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) {
    m_code = State::Failed;         // 状态在 I/O 期间变了，本轮作废
    co_return;
}

void AppendEntriesTask::setTarget(const std::vector<uint64_t>& peers) {
    m_targets = peers;
}

void AppendEntriesTask::markPeer(uint64_t id, PeerState st) {
    if (id < m_peer_state.size()) { m_peer_state[id] = st; }
}

}