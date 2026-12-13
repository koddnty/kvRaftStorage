#include "node_core.hpp"
#include <functional>

#include <random>


namespace craft {


static auto g_logger = M_SYLAR_LOG_NAME("craft");



static std::ostream& operator<< (std::ostream& os, const AppendEntriesArgs& entries) {
    os  << "entries info: \n"
        << "\nleader_id" << entries.leader_id()
        << "\nleader_commit" << entries.leader_commit()
        << "\nprev_log_idx" << entries.prev_log_index()
        << "\nprev_log_term" << entries.prev_log_term()
        << "\nentries number count: " << entries.entries().size() << "\n";
    return  os;
}

static std::ostream& operator<< (std::ostream& os, const SyncMessageReply& message) {
    os  << "\ncommit_log_index: " << message.commit_log_index()
        << "\nlast_log_index:  " << message.last_log_index() << "\n";
    return  os;
}



// 节点总控 ----------------------------------------
// 流程控制
m_sylar::Task<void> RaftNodeCore::init(craft::RPC::RpcDefine& define, NodeId node_id, const std::string& log_path) {
    if (m_rpc_state != 0) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: from unexpected(uninit) to start";
    }

    // 初始化节点状态信息
    m_node_count = define.nodes.size();
    // 必须 co_await（init 是协程）；状态文件与段文件放同一个节点目录 {log_path}{id}/
    m_state = std::make_shared<NodeState>();
    co_await m_state->init(node_id, m_node_count, log_path + std::to_string(node_id));
    m_peers_state.resize(m_node_count);
    m_peer_rpc_mutexes.clear();
    m_peer_rpc_mutexes.reserve(m_node_count);
    for (size_t i = 0; i < m_node_count; ++i) {
        m_peer_rpc_mutexes.emplace_back(std::make_shared<m_sylar::CoMutex>());
    }

    // 初始化manager
    m_id = node_id;
    m_mgr = craft::RPCManager::GetInstanceWithOutInit();
    m_mgr->create();

    // 节点数据初始化
    m_log = std::make_shared<NodeLog>();
    co_await m_log->init(m_id, log_path + std::to_string(m_id));

    // 初始化client,server
    co_await m_mgr->getClient()->init(define, m_id);
    int rt = co_await m_mgr->getServer()->init(define, m_id);
    if (rt == -1) {
        M_SYLAR_LOG_ERROR(g_logger) << " failed to init server";
        m_rpc_state = -1;
        co_return;
    }



    // 路由注册
    // 投票请求
    RPCManager::GetInstanceWithOutInit()->getServer()->
        registeRoute("craft", "requestVote",std::bind(
            &RaftNodeCore::handleRequestVote,
            this,
            std::placeholders::_1,
            std::placeholders::_2
    ));

    // appendEntries
    RPCManager::GetInstanceWithOutInit()->getServer()->
        registeRoute("craft", "appendEntries",std::bind(
            &RaftNodeCore::handleAppendEntries,
            this,
            std::placeholders::_1,
            std::placeholders::_2
    ));

    // 日志状态查询 / 启动时上报
    RPCManager::GetInstanceWithOutInit()->getServer()->
        registeRoute("craft", "logState", std::bind(
            &RaftNodeCore::handleLogState,
            this,
            std::placeholders::_1,
            std::placeholders::_2));

    // 其他变量设置
    m_rpc_state = 1;
    co_return;
}


void RaftNodeCore::start() {
    if (m_rpc_state != 1) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: from unexpected(unstart) to start";
    }
    m_rpc_state = 2;
}


m_sylar::Task<void> RaftNodeCore::stop() {
    m_rpc_state = 3;
    co_return;
}



m_sylar::Task<LogIndex> RaftNodeCore::getLastLogIdx() {
    if (m_rpc_state.load() != 2) { co_return 0; }
    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();
    co_return m_log->getLastLogIdx();
}

// 监控快照：持锁读取，供 src/web/monitor 轮询（GET /status）
m_sylar::Task<craft::web::NodeView> RaftNodeCore::statusView() {
    craft::web::NodeView v;
    // 初始化未完成时不要去读 NodeLog/NodeState（它们可能正在被 m_log->init/m_state->init 改写）
    if (m_rpc_state.load() != 2) {
        v.id = m_id;
        v.role = (m_rpc_state.load() == -1) ? "Error" : "Starting";
        co_return v;
    }
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();

        v.id = m_id;
        switch (m_state->getState()) {
            case NodeState::State::Leader:    v.role = "Leader";    break;
            case NodeState::State::Candidate: v.role = "Candidate"; break;
            case NodeState::State::Follower:  v.role = "Follower";  break;
            default:                          v.role = "InValid";   break;
        }
        v.term          = m_state->getTerm();
        v.voted_for     = m_state->getVotedFor();
        v.commit_idx    = m_log->getCommitIndex();
        v.applied_idx   = 0;                    // 状态机还没接，先固定 0
        v.last_log_idx  = m_log->getLastLogIdx();
        v.last_log_term = m_log->getLastLogTerm();
        v.persist_idx   = m_log->getPersistIndex();
        v.first_idx     = m_log->getFirstIdx();
        v.seg_count     = m_log->getSegCount();
        v.election_interval_ms = m_election_interval_time;

        const uint64_t now = m_sylar::GetCurrentTime_ms();
        const uint64_t hb  = m_recent_leader_heart.load();
        v.since_heartbeat_ms = (now > hb) ? (now - hb) : 0;

        for (size_t i = 0; i < m_peers_state.size(); ++i) {
            if (static_cast<int>(i) == m_id) { continue; }
            craft::web::PeerView p;
            p.id             = static_cast<int>(i);
            p.last_log_index = m_peers_state[i].last_log_index;
            p.match_index    = m_peers_state[i].match_index;
            p.state = (m_peers_state[i].state == PeerState::State::Ready) ? "Ready" : "Init";
            v.peers.push_back(std::move(p));
        }
    }
    co_return v;
}

m_sylar::Task<LogIndex> RaftNodeCore::appendLog(const std::string& cmd, bool require_leader) {
    LogEntry entry;
    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();

    // 锁内再确认一次：锁外检查通过后、拿到锁之前，角色可能已经变了
    if (require_leader && getNodeState()->getState() != NodeState::State::Leader) {
        co_return 0;
    }

    entry.set_term(getNodeState()->getTerm());
    entry.set_command(cmd);
    getNodeLog()->appendLog(entry);

    LogIndex idx = getNodeLog()->getLastLogIdx();
    if (m_sylar::IOState::SUCCESS != m_log->persistLog(idx)) {
        m_log->truncateFrom(idx);
        M_SYLAR_LOG_ERROR(g_logger) << "日志添加失败";
        co_return 0;
    }
    co_return idx;
}

m_sylar::Task<void> RaftNodeCore::handleRequestVote
        (std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session) {
    // 解析请求
    RequestVoteArgs req_vote;
    req_vote.ParseFromString(req->data());

    RequestVoteReply reply;
    // 节点状态设置与响应构建
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        // 更新状态并设置响应内容
        NodeState::VoteState vote_granted = NodeState::VoteState::RETRY;
        while (vote_granted == NodeState::VoteState::RETRY) {
            vote_granted = co_await m_state->castVote(req_vote.candidate_id(), req_vote.term(),
                                                    *m_log,
                                                    req_vote.last_log_index(), req_vote.last_log_term());
        }
        reply.set_vote_granted(vote_granted == NodeState::VoteState::SUCCESS);
        reply.set_term(m_state->getTerm());

        if (vote_granted == NodeState::VoteState::SUCCESS) {
            // 定时器改变
            co_await becomeFollower(req_vote.term());
        }
    }

    // 响应回复
    RPC::Response resp;
    resp.set_id(req->id());
    resp.set_code(static_cast<int>(RPC::RpcCode::OK));
    resp.set_data(reply.SerializeAsString());

    m_sylar::IOState st = co_await session->co_sendRpcMessage(resp);
    if (st != m_sylar::IOState::SUCCESS) {
        M_SYLAR_LOG_WARN(g_logger) <<  "选举响应失败";
    }
    co_return ;
}

m_sylar::Task<void> RaftNodeCore::handleAppendEntries
            (std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session) {
    // 日志处理函数
    AppendEntriesArgs entries;
    entries.ParseFromString(req->data());

    // 日志处理
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        RPC::Response resp;
        AppendEntriesReply reply = co_await handleHeartBeat(entries);
        if (!reply.success()) {         // 心跳处理出现不匹配: 日志不匹配/任期不匹配
            w_lock.unlock();
            resp.set_data(reply.SerializeAsString());
            resp.set_id(req->id());
            co_await session->co_sendRpcMessage(resp);
            co_return;
        }

        // 日志和任期匹配,进行日志复制
        // 日志追加
        for (int i = 0; i < entries.entries_size(); i++) {
            if (m_log->getTermAt(entries.prev_log_index() + i + 1).has_value() &&
                entries.entries(i).term() == m_log->getTermAt(entries.prev_log_index() + i + 1)) {
                continue;
            }
            if (m_sylar::IOState::SUCCESS !=  m_log->truncateFrom(entries.prev_log_index() + i + 1)) {
                M_SYLAR_LOG_ERROR(g_logger) << "截断失败，程序停止";
                assert(false);
            }
            m_log->appendLog(entries.entries(i));
        }
        // 日志持久化
        if (m_sylar::IOState::SUCCESS == m_log->persistLog(m_log->getLastLogIdx())) {
            // 节点信息更新
            // 日志提交
            m_log->commitLog(std::min(entries.leader_commit(), m_log->getLastLogIdx()));

            // 日志复制完成, 返回成功报文
            AppendEntriesReply reply;
            reply.set_success(true);
            reply.set_term(m_state->getTerm());
            w_lock.unlock();
            resp.set_data(reply.SerializeAsString());
        }
        else {
            M_SYLAR_LOG_ERROR(g_logger) << "日志复制失败：磁盘写入错误";
            AppendEntriesReply reply;
            reply.set_success(false);
            reply.set_term(m_state->getTerm());
            w_lock.unlock();
            resp.set_data(reply.SerializeAsString());
        }


        resp.set_id(req->id());
        resp.set_code(static_cast<int>(RPC::RpcCode::OK));
        co_await session->co_sendRpcMessage(resp);
    }
    co_return;
}

LogIndex RaftNodeCore::getPeerNextIndex(NodeId id) const {
    return (id >= 0 && static_cast<size_t>(id) < m_peers_state.size())
           ? m_peers_state[id].next_index : 0;
}
LogIndex RaftNodeCore::getPeerMatchIndex(NodeId id) const {
    return (id >= 0 && static_cast<size_t>(id) < m_peers_state.size())
           ? m_peers_state[id].match_index : 0;
}
LogIndex RaftNodeCore::getPeerLastLogIndex(NodeId id) const {
    return (id >= 0 && static_cast<size_t>(id) < m_peers_state.size())
           ? m_peers_state[id].last_log_index : 0;
}
Term RaftNodeCore::getPeerLastLogTerm(NodeId id) const {
    return (id >= 0 && static_cast<size_t>(id) < m_peers_state.size())
           ? m_peers_state[id].last_log_term : 0;
}




m_sylar::Task<AppendEntriesReply> RaftNodeCore::handleHeartBeat(const AppendEntriesArgs& entries) {
    M_SYLAR_LOG_DEBUG(g_logger) << "节点 " << m_id << " 收到主节点 " << entries.leader_id() << " 的心跳， term: " << m_state->getTerm();
    AppendEntriesReply reply;
    reply.set_term(m_state->getTerm());
    // 更新定时器信息
    if (entries.term() < m_state->getTerm()) {
        reply.set_success(false);
        co_return reply;
    }

    // 成为follower并更新定时器信息
    co_await becomeFollower(entries.term());
    m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
    m_leader_id.store(entries.leader_id(), std::memory_order_release);
    reply.set_term(m_state->getTerm());

    // 检查日志状态
    if (!m_log->matchLog(entries.prev_log_index(), entries.prev_log_term())) {       // 日志匹配
        reply.set_success(false);
        // 冲突提示：标准 Raft 做法，让 leader 一次跳过整段冲突，而不是逐格回退。
        const uint64_t prev = entries.prev_log_index();
        const uint64_t last = m_log->getLastLogIdx();
        if (prev > last) {
            reply.set_conflict_index(last + 1);     // 我方日志太短
            reply.set_conflict_term(0);
        } else {
            const uint64_t t = m_log->getTermAt(prev).value_or(0);
            const uint64_t first = m_log->findFirstIndexOfTerm(t, prev);
            reply.set_conflict_index(first != 0 ? first : prev);
            reply.set_conflict_term(t);
        }
        co_return reply;
    }

    reply.set_success(true);
    co_return reply;
}



m_sylar::Task<bool> RaftNodeCore::becomeFollower(Term term) {
    const auto old_role = m_state->getState();
    const Term old_term = m_state->getTerm();
    m_leader_id.store(-1, std::memory_order_release);      // 下台后 leader 未知，等心跳再更新
    if (m_state->getState() == NodeState::State::Follower && term == m_state->getTerm()) {
        m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
        co_return true;
    }
    // 定时器由外壳按角色自行判断，core 只维护时间状态
    const bool ok = co_await m_state->becomeFollower(term);
    if (ok && (old_role != NodeState::State::Follower || old_term != term)) {
        // 使旧 Leader/Candidate 任务失效；已经发出的网络请求仍可返回，
        // 但返回结果不能再更新当前节点的复制状态。
        m_leader_epoch.fetch_add(1, std::memory_order_acq_rel);
    }
    co_return ok;
}

m_sylar::Task<bool>  RaftNodeCore::becomeCandidate() {
    // if (m_state->getState() == NodeState::State::Candidate) {
    //     co_return true;
    // }

    m_recent_leader_heart = m_sylar::GetCurrentTime_ms();   // 本轮选举已开始，重置截止时间
    m_leader_id.store(-1, std::memory_order_release);
    const bool ok = co_await m_state->becomeCandidate();
    if (ok) {
        m_leader_epoch.fetch_add(1, std::memory_order_acq_rel);
    }
    co_return ok;

}

m_sylar::Task<bool>  RaftNodeCore::becomeLeader() {
    if (m_state->getState() == NodeState::State::Leader) {
        co_return true;
    }
    bool rt = co_await m_state->becomeLeader();
    if (!rt) {co_return rt; }
    m_leader_id.store(m_id, std::memory_order_release);
    m_leader_epoch.fetch_add(1, std::memory_order_acq_rel);

    // TODO 发送no - op日志
    co_return true;
}


m_sylar::Task<void> RaftNodeCore::acquirePeerRpc(NodeId id) {
    if (id < 0 || static_cast<size_t>(id) >= m_peer_rpc_mutexes.size()
        || !m_peer_rpc_mutexes[id]) {
        co_return;
    }
    co_await m_peer_rpc_mutexes[id]->lock();
    co_return;
}

void RaftNodeCore::releasePeerRpc(NodeId id) {
    if (id < 0 || static_cast<size_t>(id) >= m_peer_rpc_mutexes.size()
        || !m_peer_rpc_mutexes[id]) {
        return;
    }
    m_peer_rpc_mutexes[id]->unlock();
}

ReplicationSeq RaftNodeCore::beginPeerReplication(NodeId id) {
    if (id < 0 || static_cast<size_t>(id) >= m_peers_state.size()) {
        return 0;
    }
    return ++m_peers_state[id].replication_seq;
}

ReplicationSeq RaftNodeCore::getPeerReplicationSeq(NodeId id) const {
    if (id < 0 || static_cast<size_t>(id) >= m_peers_state.size()) {
        return 0;
    }
    return m_peers_state[id].replication_seq;
}

bool RaftNodeCore::isPeerReplicationCurrent(NodeId id, ReplicationSeq seq) const {
    return id >= 0 && static_cast<size_t>(id) < m_peers_state.size()
        && seq != 0 && m_peers_state[id].replication_seq == seq;
}

// ==================== 日志状态同步 ====================

// 锁内读取本节点日志状态
static craft::LogState captureLogState(RaftNodeCore* self, int id,
                                       const NodeLog::ptr& log) {
    craft::LogState st;
    st.set_node_id(id);
    st.set_last_log_index(log->getLastLogIdx());
    st.set_last_log_term(log->getLastLogTerm());
    st.set_first_log_index(log->getFirstIdx());
    st.set_commit_index(log->getCommitIndex());
    (void)self;
    return st;
}

m_sylar::Task<void> RaftNodeCore::handleLogState(std::shared_ptr<RPC::Request> req,
                                                 RPC::RPCSession::ptr session) {
    craft::LogState st;
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        st = captureLogState(this, m_id, m_log);
    }
    RPC::Response resp;
    resp.set_id(req->id());
    resp.set_code(0);
    resp.set_data(st.SerializeAsString());
    co_await session->co_sendRpcMessage(resp);
    co_return;
}

m_sylar::Task<void> RaftNodeCore::setPeerLogState(NodeId id, LogIndex last_index,
                                                  Term last_term,
                                                  LeaderEpoch expected_leader_epoch) {
    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();
    if (expected_leader_epoch != 0
        && (m_state->getState() != NodeState::State::Leader
            || m_leader_epoch.load(std::memory_order_acquire) != expected_leader_epoch)) {
        co_return;
    }
    setPeerProgress(id, last_index, last_term, last_index + 1, 0, PeerState::State::Init);
    co_return;
}

void RaftNodeCore::setPeerProgress(NodeId id, LogIndex last_index, Term last_term,
                                   LogIndex next_index, LogIndex match_index, PeerState::State state) {
    if (id < 0 || static_cast<size_t>(id) >= m_peers_state.size()) { return; }
    m_peers_state[id].last_log_index = last_index;
    m_peers_state[id].last_log_term  = last_term;
    m_peers_state[id].next_index     = next_index;
    m_peers_state[id].match_index    = match_index;
    m_peers_state[id].state          = state;
}

}   // namespace craft
