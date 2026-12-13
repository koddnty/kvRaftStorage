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
m_sylar::Task<std::vector<NodeId>> CraftTask::call(const std::string service, const std::string method,
                                                   std::shared_ptr<std::string> req,
                                                   std::vector<std::shared_ptr<std::string>>& resp) {
    auto peers = std::vector<NodeId>(m_node->getNodeCount());
    for (NodeId i = 0; i < static_cast<NodeId>(peers.size()); i++) {
        peers[i] = i;
    }
    co_return co_await call(service, method, req, resp, peers);
}

m_sylar::Task<std::vector<NodeId>> CraftTask::call(const std::string service, const std::string method,
                                                   std::shared_ptr<std::string> req,
                                                   std::vector<std::shared_ptr<std::string>>& resp,
                                                   const std::vector<NodeId>& peers) {
    // 存储当前状态
    storeState(m_node);
    // 状态解锁
    co_await m_node->getController()->release();
    // 执行IO操作 TODO升级为并发请求
    std::vector<NodeId> result;
    resp.resize(m_node->getNodeCount());
    for (auto& r : resp) {
        if (!r) { r = std::make_shared<std::string>(); }    // ← 出参必须先分配
    }
    for (auto node_id : peers) {
        if (m_node->getNodeState()->getId() == node_id) {
            result.push_back(node_id);
            continue;
        }

        // 同一个 Peer 的网络请求串行执行；不同 Peer 仍可由各自的锁并行。
        // Leader 任务退台后，旧任务在真正发包前会被 Epoch 栅栏拦截。
        if (!canIssueRpc(m_node, static_cast<int>(node_id))) {
            break;
        }
        co_await m_node->acquirePeerRpc(static_cast<int>(node_id));
        if (!canIssueRpc(m_node, static_cast<int>(node_id))) {
            m_node->releasePeerRpc(static_cast<int>(node_id));
            break;
        }
        RPC::CallState st = co_await m_node->getClient()->call(node_id, service, method, req, resp[node_id]);
        m_node->releasePeerRpc(static_cast<int>(node_id));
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
    if (static_cast<NodeCount>(node->getNodeState()->getVoteCount()) * 2 > node->getNodeState()->getNodeCount()) {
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
AppendEntriesTask::AppendEntriesTask(const std::shared_ptr<RaftNodeCore>& node, LogIndex begin, LogCount count) :
    CraftTask(node), m_begin(begin), m_count(count) {
    m_targets.resize(node->getNodeCount());
    for (NodeId i = 0; i < static_cast<NodeId>(m_targets.size()); i++) {
        m_targets[i] = i;
    }
    m_peer_state.assign(node->getNodeCount(), PeerState::Pending);
}

bool AppendEntriesTask::storeState(std::shared_ptr<RaftNodeCore> node) {
    m_term = node->getNodeState()->getTerm();
    m_leader_epoch = node->getLeaderEpoch();
    m_state = node->getNodeState()->getState();
    return true;
}

CraftTask::TaskState AppendEntriesTask::checkState(std::shared_ptr<RaftNodeCore> node) {
    if (m_term != node->getNodeState()->getTerm()
        || m_state != node->getNodeState()->getState()
        || m_leader_epoch != node->getLeaderEpoch()) {
        return TaskState::CHANGED;
    }
    for (auto id : m_targets) {
        if (static_cast<int>(id) == node->getId()) { continue; }
        if (id < 0 || static_cast<size_t>(id) >= m_peer_seq.size() ||
            !node->isPeerReplicationCurrent(static_cast<int>(id), m_peer_seq[id])) {
            return TaskState::CHANGED;
        }
    }
    return TaskState::SUCCESS;
}

bool AppendEntriesTask::canIssueRpc(const std::shared_ptr<RaftNodeCore>& node,
                                    int peer_id) const {
    if (!node->isLeaderEpoch(m_term, m_leader_epoch)) {
        return false;
    }
    if (peer_id < 0 || static_cast<size_t>(peer_id) >= m_peer_seq.size()) {
        return false;
    }
    return node->isPeerReplicationCurrent(peer_id, m_peer_seq[peer_id]);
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

    // 为本轮涉及的每个 Peer 创建一个复制世代号。后启动的新任务会使旧任务的
    // 响应失效；旧任务即使已经在网络中，也不能再覆盖新的 next/match 进度。
    m_peer_seq.assign(n, 0);
    for (auto id : m_targets) {
        if (static_cast<int>(id) == self) { continue; }
        m_peer_seq[id] = node->beginPeerReplication(static_cast<int>(id));
    }

    // 每个节点的 nextIndex / matchIndex：优先用节点上维护的进度。
    // 进度由 leader 当选后 refreshPeerStates() 和对端 announce 得到，
    // 不再需要从末尾一格一格试探。
    m_next.assign(n, m_begin);
    m_match.assign(n, 0);
    m_retry.assign(n, 0);
    for (auto id : m_targets) {
        const uint64_t saved = node->getPeerNextIndex(static_cast<int>(id));
        if (saved != 0) { m_next[id] = (saved > last) ? (last + 1) : saved; }
        m_match[id] = node->getPeerMatchIndex(static_cast<int>(id));
    }
    if (self >= 0 && static_cast<size_t>(self) < n) {
        m_next[self] = last + 1;
        m_match[self] = last;
    }

    // 心跳包发送
    if (m_count == 0) {
        m_batch = m_targets;
        if (!co_await sendBatch(node, m_begin, m_begin, /*withEntries=*/false)) { co_return; }
        m_code = State::Success;
        co_return;
    }

    // 复制：按 nextIndex 分组，next 相同的 peer 共用一份请求（sendBatch 的批）。
    // 起始进度不同的节点会先各自发 1 批（每批最多 128 条）把缺失的第一条对齐，
    // 之后它们的 next 相同，就能继续合批、直接广播相同区间。
    while (true) {
        uint64_t from = 0;
        bool any = false;
        for (auto id : m_targets) {
            if (static_cast<int>(id) == self) { continue; }
            if (m_next[id] == 0 || m_next[id] > last) { continue; }
            if (!any || m_next[id] < from) { from = m_next[id]; any = true; }
        }
        if (!any) { break; }                     // 都追平或都放弃

        m_batch.clear();
        for (auto id : m_targets) {
            if (static_cast<int>(id) == self) { continue; }
            if (m_next[id] == from) { m_batch.push_back(id); }
        }

        if (!co_await sendBatch(node, from, last, /*withEntries=*/true)) { co_return; }
    }

    // 日志提交
    int ok = 1;
    for (auto id : m_targets) { if (m_match[id] >= last) { ++ok; } }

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

// 单次 AppendEntries 最多带多少条日志。
// 落后很多时（比如重启后差 2 万条）分批发，避免一个几百 KB 的大帧跨几十次 recv，
// 也符合 Raft 常见的 batch 上限做法。
static constexpr uint64_t kMaxEntriesPerBatch = 128;

m_sylar::Task<bool> AppendEntriesTask::sendBatch(RaftNodeCore::ptr node, LogIndex from,
                                                 LogIndex last, bool withEntries) {
    const uint64_t prev = (from == 0) ? 0 : from - 1;

    AppendEntriesArgs args;
    args.set_leader_id(node->getId());
    args.set_term(node->getNodeState()->getTerm());
    args.set_leader_commit(node->getNodeLog()->getCommitIndex());
    args.set_prev_log_index(prev);
    args.set_prev_log_term(prev == 0 ? 0 : node->getNodeLog()->getTermAt(prev).value_or(0));

    uint64_t batch_last = last;                 // 本批实际覆盖到的最后一条
    if (withEntries && last >= from) {
        const uint64_t want = last - from + 1;
        const uint64_t cnt  = std::min<uint64_t>(want, kMaxEntriesPerBatch);
        auto entries = node->getNodeLog()->getEntriesFrom(from, static_cast<int32_t>(cnt));
        for (auto& e : entries) { args.add_entries()->CopyFrom(e); }
        batch_last = from + cnt - 1;
    }

    auto req_bytes = std::make_shared<std::string>(args.SerializeAsString());
    std::vector<std::shared_ptr<std::string>> resp_bytes;

    auto successed = co_await call("craft", "appendEntries", req_bytes, resp_bytes, m_batch);
    if (!getValid()) {                 // 放锁期间 term/角色变了
        // 任务本身已经失效时，不能再更新 next/match/commit；但是对端返回的
        // 更高任期仍然是 Raft 必须处理的控制信息，不能因为任务失效而丢弃。
        for (auto id : successed) {
            if (static_cast<int>(id) == node->getId() || static_cast<size_t>(id) >= resp_bytes.size()
                || !resp_bytes[id]) {
                continue;
            }
            AppendEntriesReply reply;
            if (!reply.ParseFromString(*resp_bytes[id])) { continue; }
            if (reply.term() > node->getNodeState()->getTerm()) {
                co_await node->becomeFollower(reply.term());
                break;
            }
        }
        m_code = State::Failed;
        co_return false;
    }

    // 本批节点先都按"没回包"处理，有回包再覆盖
    for (auto id : m_batch) {
        markPeer(id, PeerState::RpcFailed);
        node->setPeerProgress(static_cast<int>(id),
                              node->getPeerLastLogIndex(static_cast<int>(id)),
                              node->getPeerLastLogTerm(static_cast<int>(id)),
                              m_next[id], m_match[id], ::craft::PeerState::State::Init);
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

            // 优先用 follower 给的冲突提示（标准 Raft）：
            //   - 有 conflict_term：leader 若有该任期的日志，跳到该任期最后一条之后；
            //   - 否则跳到 conflict_index（对方日志起点/冲突任期起点）；
            //   - 都没有（老版本对端）才退回"查一次日志状态"。
            uint64_t next = 0;
            const uint64_t c_term = reply.conflict_term();
            const uint64_t c_idx  = reply.conflict_index();

            if (c_term != 0) {
                const uint64_t idx = node->getNodeLog()->findLastIndexOfTerm(c_term, last);
                next = (idx != 0) ? (idx + 1) : c_idx;
            } else if (c_idx != 0) {
                next = c_idx;
            }

            if (next == 0) {
                if (++m_retry[id] > 2) { m_next[id] = 0; continue; }

                const uint64_t peer_last = co_await refreshPeer(node, static_cast<int>(id));
                if (peer_last == 0) { m_next[id] = 0; continue; }

                const uint64_t peer_term = node->getPeerLastLogTerm(static_cast<int>(id));
                const uint64_t our_term  = node->getNodeLog()->getTermAt(peer_last).value_or(UINT64_MAX);
                if (peer_last <= last && our_term == peer_term) {
                    m_match[id] = peer_last;
                }
                next = (peer_last >= last) ? (last + 1) : (peer_last + 1);
            }

            if (next > last + 1) { next = last + 1; }
            m_next[id] = next;
            node->setPeerProgress(static_cast<int>(id),
                                  node->getPeerLastLogIndex(static_cast<int>(id)),
                                  node->getPeerLastLogTerm(static_cast<int>(id)),
                                  m_next[id], m_match[id], ::craft::PeerState::State::Init);
            continue;
        }
        markPeer(id, PeerState::Success);
        m_next[id]  = batch_last + 1;                    // 本批追平；没到 last 的话下一轮继续
        m_match[id] = batch_last;
        // 追到 leader 当前末尾才算 Ready，否则还在补日志（Init）
        node->setPeerProgress(static_cast<int>(id), batch_last,
                              node->getNodeLog()->getTermAt(batch_last).value_or(0),
                              batch_last + 1, batch_last,
                              (batch_last >= node->getNodeLog()->getLastLogIdx())
                                  ? ::craft::PeerState::State::Ready
                                  : ::craft::PeerState::State::Init);
    }
    co_return true;
}

m_sylar::Task<void> AppendEntriesTask::complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) {
    m_code = State::Failed;         // 状态在 I/O 期间变了，本轮作废
    co_return;
}

void AppendEntriesTask::setTarget(const std::vector<NodeId>& peers) {
    m_targets = peers;
}

void AppendEntriesTask::markPeer(NodeId id, PeerState st) {
    if (id >= 0 && static_cast<size_t>(id) < m_peer_state.size()) { m_peer_state[id] = st; }
}


// 复制失败时直接问对端要日志状态：
// 一次 RPC 就能把 nextIndex 对齐到真实位置，替代盲目逐格回退。
m_sylar::Task<LogIndex> AppendEntriesTask::refreshPeer(RaftNodeCore::ptr node, NodeId id) {
    if (!canIssueRpc(node, id)) { co_return 0; }
    co_await node->acquirePeerRpc(id);
    if (!canIssueRpc(node, id)) {
        node->releasePeerRpc(id);
        co_return 0;
    }
    auto req_bytes  = std::make_shared<std::string>();
    auto resp_bytes = std::make_shared<std::string>();

    auto cs = co_await node->getClient()->call(id, "craft", "logState", req_bytes, resp_bytes);
    node->releasePeerRpc(id);
    if (cs != RPC::CallState::SUCCESS) { co_return 0; }
    if (!canIssueRpc(node, id)) { co_return 0; }

    craft::LogState st;
    if (!st.ParseFromString(*resp_bytes)) { co_return 0; }

    node->setPeerProgress(id, st.last_log_index(), st.last_log_term(),
                          st.last_log_index() + 1, 0, ::craft::PeerState::State::Init);
    co_return st.last_log_index();
}

}
