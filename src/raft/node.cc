#include "node.hpp"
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




// 节点状态 ----------------------------------------
std::ostream& operator<<(std::ostream& os, const NodeState& p) {
    os << "term: " << p.m_term
        << "\nvote for: " << p.m_voted_for
        << "\nrole: ";
    switch (p.m_node_state) {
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



m_sylar::Task<void> NodeState::init(int id, size_t node_count, const std::string& log_path) {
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

m_sylar::Task<bool> NodeState::becomeFollower(uint64_t term) {
    if (term < m_term) {
        M_SYLAR_LOG_ERROR(g_logger) << "变为follower时term减小";
        co_return false;
    }

    if (term > m_term) {
        // changed: 任期前进 ⇒ 本任期还没投票；先落盘（否则重启后可能重复投票）
        m_term = term;
        m_voted_for = -1;
        m_node_state = State::Follower;
        m_meta.setCurrentTerm(m_term);
        m_meta.setVotedFor(m_voted_for);
        if (co_await m_meta.save() != m_sylar::IOState::SUCCESS) {
            M_SYLAR_LOG_FATAL(g_logger) << "持久化节点状态失败(term=" << m_term << ")";
            exit(1);
        }
    }
    else {
        // changed: 同任期只是降级，投票记录保持不变（本任期确实投过票）
        m_node_state = State::Follower;
    }
    M_SYLAR_LOG_INFO(g_logger) << "节点状态更新:\n" << *this;
    co_return true;
}


m_sylar::Task<bool>  NodeState::becomeCandidate() {
    m_node_state = State::Candidate;
    m_voted_for = m_id;

    m_term++;
    // 重置投票列表
    for (unsigned long & m_vote : m_votes) {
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
    if (m_node_state != State::Candidate) {
        M_SYLAR_LOG_WARN(g_logger) << "无效状态：无法从非candidate状态转换到leader状态，当前状态：" << static_cast<int>(m_node_state);
        co_return false;
    }

    m_node_state = State::Leader;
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
NodeState::VoteState NodeState::gainVote(int id, size_t term) {
    if (term != m_term || m_node_state != State::Candidate) {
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


m_sylar::Task<NodeState::VoteState> NodeState::castVote(int id, size_t term, const NodeLog& log, size_t last_log_index, size_t last_log_term) {
    if (term < m_term) {
        co_return VoteState::FAILED;
    }

    if (term > m_term) {
        m_term = term;
        m_node_state = State::Follower;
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


// 节点总控 ----------------------------------------
RaftNode::RaftNode() {
}


RaftNode::~RaftNode() {

}


// 流程控制
m_sylar::Task<void> RaftNode::init(craft::RPC::RpcDefine& define, int node_id, const std::string& log_path) {
    if (m_rpc_state != 0) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: from unexpected(uninit) to start";
    }

    // 初始化节点状态信息
    m_node_count = define.nodes.size();
    // 必须 co_await（init 是协程）；状态文件与段文件放同一个节点目录 {log_path}{id}/
    co_await m_state.init(node_id, m_node_count, log_path + std::to_string(node_id));
    m_peers_state.resize(m_node_count);

    // 初始化manager
    m_id = node_id;
    m_mgr = craft::RPCManager::GetInstanceWithOutInit();
    m_mgr->create();

    // 节点数据初始化
    co_await m_log.init(m_id, log_path + std::to_string(m_id));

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
                    std::bind(&RaftNode::startElection, node)));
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
            M_SYLAR_LOG_DEBUG(g_logger) << "leader 调度了心跳函数";
            m_sylar::IOManager::getInstance()->schedule(
                m_sylar::TaskCoro20::create_coro(
                    std::bind(&RaftNode::heartBeat, node)));
            co_return;
        }
    );


    // leader 定时器必须注册到 TimeManager，否则 restart()/创建后永远不会触发（心跳发不出去）
    m_sylar::TimeManager::getInstance()->addTimer(m_leader_timer);

    // 路由注册
    // 投票请求
    RPCManager::GetInstanceWithOutInit()->getServer()->
        registeRoute("craft", "requestVote",std::bind(
            &RaftNode::handleRequestVote,
            this,
            std::placeholders::_1,
            std::placeholders::_2
    ));

    // appendEntries
    RPCManager::GetInstanceWithOutInit()->getServer()->
        registeRoute("craft", "appendEntries",std::bind(
            &RaftNode::handleAppendEntries,
            this,
            std::placeholders::_1,
            std::placeholders::_2
    ));

    // 其他变量设置
    m_rpc_state = 1;
    co_return;
}


void RaftNode::start() {
    if (m_rpc_state != 1) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: from unexpected(unstart) to start";
    }
    m_rpc_state = 2;
}


m_sylar::Task<void> RaftNode::stop() {
    m_rpc_state = 3;
    co_return;
}


// 使用函数
m_sylar::Task<RaftNode::RespCode> RaftNode::push(const std::string& cmd) {
    if (m_state.getState() != NodeState::State::Leader) {co_return RespCode::InvalidState; }
    // 日志和任期匹配,进行日志复制
    // 日志追加
    LogEntry entry;

    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();
    entry.set_term(m_state.getTerm());
    entry.set_command(cmd);
    m_log.appendLog(entry);
    uint64_t idx = m_log.getLastLogIdx();
    if (m_sylar::IOState::SUCCESS != m_log.persistLog(idx)) {
        m_log.truncateFrom(idx);
        co_return RespCode::PersistError;
    }

    w_lock.unlock();
    RespCode st = co_await appendEntries(m_log.getLastLogIdx());
    co_return st;
}


// 监控快照：持锁读取，供 src/web/monitor 轮询（GET /status）
m_sylar::Task<craft::web::NodeView> RaftNode::statusView() {
    craft::web::NodeView v;
    // changed: 初始化未完成时不要去读 NodeLog/NodeState（它们可能正在被 m_log.init/m_state.init 改写）
    if (m_rpc_state.load() != 2) {
        v.id = m_id;
        v.role = (m_rpc_state.load() == -1) ? "Error" : "Starting";
        co_return v;
    }
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();

        v.id = m_id;
        switch (m_state.getState()) {
            case NodeState::State::Leader:    v.role = "Leader";    break;
            case NodeState::State::Candidate: v.role = "Candidate"; break;
            case NodeState::State::Follower:  v.role = "Follower";  break;
            default:                          v.role = "InValid";   break;
        }
        v.term          = m_state.getTerm();
        v.voted_for     = m_state.getVotedFor();
        v.commit_idx    = m_log.getCommitIndex();
        v.applied_idx   = 0;                    // 状态机还没接，先固定 0
        v.last_log_idx  = m_log.getLastLogIdx();
        v.last_log_term = m_log.getLastLogTerm();
        v.persist_idx   = m_log.getPersistIndex();
        v.first_idx     = m_log.getFirstIdx();
        v.seg_count     = m_log.getSegCount();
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


// 选举函数,选举超时后使用
m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNode::startElection() {
    if (m_rpc_state == 0) {
        M_SYLAR_LOG_ERROR(g_logger) << "bad raft node state: not started";
        co_return;
    }


    // 加锁
    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();
    // 成为candidatte
    co_await becomeCandidate();
    // 装配请求
    auto req_bytes = std::make_shared<std::string>();
    craft::RequestVoteArgs req_vote;
    req_vote.set_term(m_state.getTerm());                      // 任期
    req_vote.set_candidate_id(m_state.getId());                 // 节点id
    req_vote.set_last_log_index(m_log.getLastLogIdx());
    req_vote.set_last_log_term(m_log.getLastLogTerm());
    *req_bytes = req_vote.SerializeAsString();



    w_lock.unlock();

    // 轮训所有节点, 发送成为leader的请求.
    auto resp_bytes = std::make_shared<std::string>();
    // TODO 改为并行发送请求
    for (int i = 0; i < m_node_count; i++) {
        if (i == m_id) {continue; }

        RPC::CallState st = co_await m_mgr->getClient()->call(i, "craft", "requestVote", req_bytes, resp_bytes);
        if (st != RPC::CallState::SUCCESS) {
            M_SYLAR_LOG_DEBUG(g_logger) << "failed to request vote to node {" << i << "}";
            continue;
        }

        // resp 解析
        co_await w_lock.lock();
        RequestVoteReply reply;
        reply.ParseFromString(*resp_bytes);
        if (reply.vote_granted() == true) {
            if (m_state.gainVote(i, reply.term()) == NodeState::VoteState::SUCCESS) {
                // 从i中获得了一个投票
                M_SYLAR_LOG_DEBUG(g_logger) << "从节点 " << i << " 中获得一个投票，当前状态：term "
                    << m_state.getTerm() << " votes: " << m_state.getVoteCount() << "/" << m_node_count;
            }
            else {
                M_SYLAR_LOG_INFO(g_logger) << "未能从节点 " << i << " 中获得投票";
                if (m_state.getTerm() < reply.term()) {
                    M_SYLAR_LOG_DEBUG(g_logger) << "对方此时term较大，终止选举，回退为follower";
                    co_await becomeFollower(reply.term());
                    co_return;
                }
            }
        }

        // 停止检查
        if (m_state.getVoteCount() * 2 > m_state.getNodeCount()) {
            co_await becomeLeader();
            break;
        }
        w_lock.unlock();
    }
    w_lock.unlock();
    // 同步状态信息
    co_return;
}


m_sylar::Task<void> RaftNode::handleRequestVote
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
            vote_granted = co_await m_state.castVote(req_vote.candidate_id(), req_vote.term(),
                                                    m_log,
                                                    req_vote.last_log_index(), req_vote.last_log_term());
        }
        reply.set_vote_granted(vote_granted == NodeState::VoteState::SUCCESS);
        reply.set_term(req_vote.term());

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


m_sylar::Task<RaftNode::RespCode> RaftNode::appendEntries(uint64_t idx) {
    // 状态:
    // TODO 改为并行发送请求
    size_t successed_number = 1;
    for (int i = 0; i < m_node_count; i++) {
        if (i == m_id) {continue; }
        // 日志同步
        RespCode rt = co_await appendEntriesTo(idx, i);


        if (rt == RespCode::InvalidState && m_state.getState() != NodeState::State::Leader) {
            co_return RespCode::InvalidState;
        }

        if (rt != RespCode::SUCCESS) {
            M_SYLAR_LOG_INFO(g_logger) << "未能向节点 {" << i << "} 复制日志: ";
            continue;
        }
        ++successed_number;
    }

    m_sylar::CoUniqueLock w_lock(m_mutex);
    co_await w_lock.lock();
    if (successed_number * 2 > m_node_count && m_state.getTerm() == m_log.getTermAt(idx)) {
        // 日志可提交

        if (!m_log.commitLog(idx)) {
            w_lock.unlock();
            M_SYLAR_LOG_ERROR(g_logger) << "日志提交失败";
            co_return RespCode::CommitError;
        }
    }
    co_return RespCode::SUCCESS;
}


m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNode::appendDetectEntries() {
    // 状态:
    // TODO 改为并行发送请求
    for (int i = 0; i < m_node_count; i++) {
        if (i == m_id) {continue; }
        // 日志同步
        RespCode rt = co_await appendEntriesTo(m_log.getLastLogIdx(), i, /*detection=*/true);
        if (rt == RespCode::InvalidState && m_state.getState() != NodeState::State::Leader) {
            co_return;
        }

        if (rt != RespCode::SUCCESS) {
            M_SYLAR_LOG_INFO(g_logger) << "未能向节点 {" << i << "} 发送心跳日志: ";
            continue;
        }
    }
    co_return;
}


m_sylar::Task<RaftNode::RespCode> RaftNode::appendEntriesTo(uint64_t idx, size_t node_id, bool detection) {
    std::shared_ptr<AppendEntriesArgs> entries = std::make_shared<AppendEntriesArgs>();
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();

        if (node_id == m_id) {co_return RespCode::SUCCESS; }
        if (idx > m_log.getLastLogIdx()) {
            w_lock.unlock();
            M_SYLAR_LOG_ERROR(g_logger) << "尝试复制不存在的日志，索引为: " << idx << "  当前最新索引: " << m_log.getLastLogIdx();
            co_return RespCode::MisMatchLog;
        }
        if (m_state.getState() != NodeState::State::Leader) {co_return RespCode::InvalidState;}



        entries->set_leader_id(m_id);
        entries->set_term(m_state.getTerm());
        entries->set_leader_commit(m_log.getCommitIndex());
        entries->set_prev_log_index(idx - 1);

        const uint64_t prev = (idx == 0) ? 0 : idx - 1;
        entries->set_prev_log_index(prev);
        if (prev == 0) {
            entries->set_prev_log_term(0);              // 索引 0 是哨兵，term 恒为 0
        }
        else {
            auto log_term = m_log.getTermAt(prev);
            if (log_term.has_value()) {
                entries->set_prev_log_term(*log_term);
            }
            else {
                M_SYLAR_LOG_ERROR(g_logger) << "访问不存在的log，索引: " << prev;
            }
        }
    }

    if (idx != 0 && !detection) {
        LogEntry* new_entry = entries->add_entries();
        try {
            new_entry->CopyFrom(m_log.getEntriesFrom(idx, 1).back());
        } catch (const std::exception& e) {
            M_SYLAR_LOG_ERROR(g_logger) << e.what();
        }
    }

    // 组装entries
    auto req_bytes = std::make_shared<std::string>();
    auto resp_bytes = std::make_shared<std::string>();
    *req_bytes = entries->SerializeAsString();


    // 发送同步信息
    RPC::CallState st = co_await m_mgr->getClient()->
                        call(node_id, "craft", "appendEntries", req_bytes, resp_bytes);

    if (st != RPC::CallState::SUCCESS) {
        M_SYLAR_LOG_DEBUG(g_logger) << "和节点 {" << node_id << "} 复制日志失败\n" << *entries;
        co_return RespCode::RPCFailed;
    }

    // resp 解析
    AppendEntriesReply reply;
    reply.ParseFromString(*resp_bytes);     // 响应
    // 响应处理
    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        if (m_state.getState() != NodeState::State::Leader) {
            M_SYLAR_LOG_DEBUG(g_logger) << "日志复制/心跳终止，节点状态变化";
            co_return RespCode::InvalidState;
        }

        if (reply.term() > m_state.getTerm()) {     // 对方term更大
            // 回退至follower
            co_await becomeFollower(reply.term());
            co_return RespCode::InvalidState;
        }
        else if (!reply.success()) {        // 日志回退
            // TODO 逐次回退到最近未同步
            w_lock.unlock();
            if (idx == 0) {                          // 没有更前面的日志可退了
                co_return RespCode::MisMatchLog;
            }
            RespCode rt = co_await appendEntriesTo(idx - 1, node_id);
            if (rt == RespCode::SUCCESS) {
                co_return co_await appendEntriesTo(idx, node_id);
            }
            co_return rt;
        }
        else {      // 同步成功，等待下次同步
            // TODO 继续同步逻辑
            co_return RespCode::SUCCESS;
        }
    }
}



m_sylar::Task<void> RaftNode::handleAppendEntries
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
            if (m_log.getTermAt(entries.prev_log_index() + i + 1).has_value() &&
                entries.entries(i).term() == m_log.getTermAt(entries.prev_log_index() + i + 1)) {
                continue;
            }
            if (m_sylar::IOState::SUCCESS !=  m_log.truncateFrom(entries.prev_log_index() + i + 1)) {
                M_SYLAR_LOG_ERROR(g_logger) << "截断失败，程序停止";
                assert(false);
            }
            m_log.appendLog(entries.entries(i));
        }
        // 日志持久化
        if (m_sylar::IOState::SUCCESS == m_log.persistLog(m_log.getLastLogIdx())) {
            // 节点信息更新
            // 日志提交
            m_log.commitLog(std::min(entries.leader_commit(), m_log.getLastLogIdx()));

            // 日志复制完成, 返回成功报文
            AppendEntriesReply reply;
            reply.set_success(true);
            reply.set_term(m_state.getTerm());
            w_lock.unlock();
            resp.set_data(reply.SerializeAsString());
        }
        else {
            M_SYLAR_LOG_ERROR(g_logger) << "日志复制失败：磁盘写入错误";
            AppendEntriesReply reply;
            reply.set_success(false);
            reply.set_term(m_state.getTerm());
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




m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNode::heartBeat() {
    // 心跳构造
    std::shared_ptr<AppendEntriesArgs> entries = std::make_shared<AppendEntriesArgs>();

    {
        m_sylar::CoUniqueLock w_lock(m_mutex);
        co_await w_lock.lock();
        // 状态检查
        if (m_state.getState() != NodeState::State::Leader) {
            co_return;
        }

        entries->set_term(m_state.getTerm());
        entries->set_leader_commit(m_log.getCommitIndex());
        entries->set_leader_id(m_id);
        entries->set_prev_log_index(m_log.getLastLogIdx());
        entries->set_prev_log_term(m_log.getLastLogTerm());
    }



    m_sylar::IOManager::getInstance()->schedule(
            m_sylar::TaskCoro20::create_coro(std::bind(&RaftNode::appendDetectEntries, this)));
}


m_sylar::Task<AppendEntriesReply> RaftNode::handleHeartBeat(const AppendEntriesArgs& entries) {
    M_SYLAR_LOG_DEBUG(g_logger) << "节点 " << m_id << " 收到主节点 " << entries.leader_id() << " 的心跳， term: " << m_state.getTerm();
    AppendEntriesReply reply;
    reply.set_term(m_state.getTerm());
    // 更新定时器信息
    if (entries.term() < m_state.getTerm()) {
        reply.set_success(false);
        co_return reply;
    }

    // 成为follower并更新定时器信息
    co_await becomeFollower(entries.term());
    m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
    reply.set_term(m_state.getTerm());

    // 检查日志状态
    if (!m_log.matchLog(entries.prev_log_index(), entries.prev_log_term())) {       // 日志匹配
        reply.set_success(false);
        co_return reply;
    }

    reply.set_success(true);
    co_return reply;
}



m_sylar::Task<bool> RaftNode::becomeFollower(uint64_t term) {
    if (m_state.getState() == NodeState::State::Follower && term == m_state.getTerm()) {
        m_recent_leader_heart = m_sylar::GetCurrentTime_ms();
        co_return true;
    }
    if (!m_leader_timer->getIsCanceled()) {
        m_leader_timer->cancel();
    }
    if (m_election_timer->getIsCanceled()) {
        m_election_timer->restart();
    }
    co_return co_await m_state.becomeFollower(term);
}

m_sylar::Task<bool>  RaftNode::becomeCandidate() {
    // if (m_state.getState() == NodeState::State::Candidate) {
    //     co_return true;
    // }

    if (!m_leader_timer->getIsCanceled()) {
        m_leader_timer->cancel();
    }
    if (m_election_timer->getIsCanceled()) {
        m_election_timer->restart();
    }
    co_return co_await m_state.becomeCandidate();

}

m_sylar::Task<bool>  RaftNode::becomeLeader() {
    if (m_state.getState() == NodeState::State::Leader) {
        co_return true;
    }
    // 启动定时器
    if (m_leader_timer->getIsCanceled()) {
        m_leader_timer->restart();
    }
    if (!m_election_timer->getIsCanceled()) {
        m_election_timer->cancel();
    }

    bool rt = co_await m_state.becomeLeader();
    if (!rt) {co_return rt; }

    // TODO 发送no - op日志
    co_return true;
}

}
