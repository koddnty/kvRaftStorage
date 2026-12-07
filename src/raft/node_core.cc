#include "node_core.hpp"
#include <functional>

#include <random>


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
m_sylar::Task<void> RaftNodeCore::init(craft::RPC::RpcDefine& define, int node_id, const std::string& log_path) {
    if (m_rpc_state != 0) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: from unexpected(uninit) to start";
    }

    // 初始化节点状态信息
    m_node_count = define.nodes.size();
    // 必须 co_await（init 是协程）；状态文件与段文件放同一个节点目录 {log_path}{id}/
    m_state = std::make_shared<NodeState>();
    co_await m_state->init(node_id, m_node_count, log_path + std::to_string(node_id));
    m_peers_state.resize(m_node_count);

    // 初始化manager
    m_id = node_id;
    m_mgr = craft::RPCManager::GetInstanceWithOutInit();
    m_mgr->create();

    // 节点数据初始化
    m_log = std::make_shared<NodeLog>();
    co_await m_log->init(m_id, log_path + std::to_string(m_id));

    // 初始化client,server
    const int peers = co_await m_mgr->getClient()->init(define, m_id);
    int rt = co_await m_mgr->getServer()->init(define, m_id);
    if (rt == -1) {
        M_SYLAR_LOG_ERROR(g_logger) << " failed to init server";
        m_rpc_state = -1;
        co_return;
    }

    // 初始化定时器
    // 配置节点定时器时间
    m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
    m_election_interval_time = getRandFollowerElectionTimeMs();
    // 选举定时器配置
    if (m_election_timer != nullptr) { m_election_timer->cancel(); m_election_timer = nullptr; }
    m_election_timer = m_sylar::TimeTask::create(m_election_interval_time, true,
        [node = shared_from_this()](m_sylar::TimeTask::ptr task) -> m_sylar::Task<void> {
            // 检查leader心跳
            uint64_t curr_time = m_sylar::GetCurrentTime_ms();
            if (node->getState() == NodeState::State::Leader) {
                M_SYLAR_LOG_DEBUG(g_logger) << "当前节点是leader却在尝试发送选举请求";
                co_return;
            }
            if (curr_time - node->m_recent_leader_heart > node->m_election_interval_time) {
                // 选举定时器超时， 调度选举处理函数
                m_sylar::IOManager::getInstance()->schedule(m_sylar::TaskCoro20::create_coro(
                    std::bind(&RaftNodeCore::startElection, node)));
            }
            co_return;
        }
    );
    m_sylar::TimeManager::getInstance()->addTimer(m_election_timer);

    // leader心跳定时器配置
    if (m_leader_timer != nullptr) { m_leader_timer->cancel(); m_leader_timer = nullptr; }
    m_leader_timer = m_sylar::TimeTask::create(g_leaderHeartBeatTime->getValue(), true,
        [node = shared_from_this()](m_sylar::TimeTask::ptr task) -> m_sylar::Task<void> {
            // TODO 调度心跳处理函数
            m_sylar::IOManager::getInstance()->schedule(
                m_sylar::TaskCoro20::create_coro(
                    std::bind(&RaftNodeCore::heartBeat, node)));
            co_return;
        }
    );


    // leader 定时器必须注册到 TimeManager，否则 restart()/创建后永远不会触发（心跳发不出去）
    m_sylar::TimeManager::getInstance()->addTimer(m_leader_timer);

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



// 监控快照：持锁读取，供 src/web/monitor 轮询（GET /status）
m_sylar::Task<craft::web::NodeView> RaftNodeCore::statusView() {
    craft::web::NodeView v;
    // changed: 初始化未完成时不要去读 NodeLog/NodeState（它们可能正在被 m_log->init/m_state->init 改写）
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
            p.match_index    = m_peers_state[i].last_log_index;   // TODO: 有 match_index 后换成它
            p.state = (m_peers_state[i].state == PeerState::State::Ready) ? "Ready" : "Init";
            v.peers.push_back(std::move(p));
        }
    }
    co_return v;
}

m_sylar::Task<uint64_t> RaftNodeCore::appendLog(const std::string& cmd) {
    LogEntry entry;
    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();

    m_mutex.lock();
    entry.set_term(getNodeState()->getTerm());
    entry.set_command(cmd);
    getNodeLog()->appendLog(entry);

    uint64_t idx = getNodeLog()->getLastLogIdx();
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
        for (uint64_t i = 0; i < entries.entries_size(); i++) {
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


        w_lock.unlock();
        resp.set_id(req->id());
        resp.set_code(static_cast<int>(RPC::RpcCode::OK));
        co_await session->co_sendRpcMessage(resp);
    }
    co_return;
}

m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeCore::heartBeat() {
    // 心跳构造

    std::shared_ptr<AppendEntriesArgs> entries = std::make_shared<AppendEntriesArgs>();

    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        // 状态检查
        if (m_state->getState() != NodeState::State::Leader) {
            co_return;
        }
        M_SYLAR_LOG_DEBUG(g_logger) << "leader 调度了心跳函数";

        entries->set_term(m_state->getTerm());
        entries->set_leader_commit(m_log->getCommitIndex());
        entries->set_leader_id(m_id);
        entries->set_prev_log_index(m_log->getLastLogIdx());
        entries->set_prev_log_term(m_log->getLastLogTerm());
    }

    m_sylar::IOManager::getInstance()->schedule(
            m_sylar::TaskCoro20::create_coro(std::bind(&RaftNodeCore::appendDetectEntries, this)));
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
    reply.set_term(m_state->getTerm());

    // 检查日志状态
    if (!m_log->matchLog(entries.prev_log_index(), entries.prev_log_term())) {       // 日志匹配
        reply.set_success(false);
        co_return reply;
    }

    reply.set_success(true);
    co_return reply;
}



m_sylar::Task<bool> RaftNodeCore::becomeFollower(uint64_t term) {
    if (m_state->getState() == NodeState::State::Follower && term == m_state->getTerm()) {
        m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
        co_return true;
    }
    if (!m_leader_timer->getIsCanceled()) {
        m_leader_timer->cancel();
    }
    if (m_election_timer->getIsCanceled()) {
        m_election_timer->restart();
    }
    co_return co_await m_state->becomeFollower(term);
}

m_sylar::Task<bool>  RaftNodeCore::becomeCandidate() {
    // if (m_state->getState() == NodeState::State::Candidate) {
    //     co_return true;
    // }

    if (!m_leader_timer->getIsCanceled()) {
        m_leader_timer->cancel();
    }
    if (m_election_timer->getIsCanceled()) {
        m_election_timer->restart();
    }
    co_return co_await m_state->becomeCandidate();

}

m_sylar::Task<bool>  RaftNodeCore::becomeLeader() {
    if (m_state->getState() == NodeState::State::Leader) {
        co_return true;
    }
    // 启动定时器
    if (m_leader_timer->getIsCanceled()) {
        m_leader_timer->restart();
    }
    if (!m_election_timer->getIsCanceled()) {
        m_election_timer->cancel();
    }

    bool rt = co_await m_state->becomeLeader();
    if (!rt) {co_return rt; }

    // TODO 发送no - op日志
    co_return true;
}

}
