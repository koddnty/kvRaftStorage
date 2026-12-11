#pragma once
#include <vector>
#include <coroutine/coro20/task.hpp>
#include <sylar/basic/sync/lock.hpp>

#include "controller.hpp"
#include "rpc/rpcManager.hpp"
#include "log.hpp"
#include "types.pb.h"
#include "monitor/status_types.hpp"
#include "state.hpp"

namespace craft {
class AppendEntriesTask;
// 节点总控 ----------------------------------------
class RaftNodeCore : public std::enable_shared_from_this<RaftNodeCore> {
public:
    using ptr = std::shared_ptr<RaftNodeCore>;
    RaftNodeCore() = default;
    ~RaftNodeCore() = default;

    enum class RespCode {
        SUCCESS,            // 成功
        InvalidState,       // 状态错误：如非leader节点为发送了复制日志请求
        MisMatchLog,        // 日志不匹配
        TimedOut,           // 回复超时
        RPCFailed,          // 通信错误
        PersistError,       // 持久化错误
        CommitError,        // 提交错误
        Continue,           // 需要进一步操作，已经移交
        Other               // 其他
    };

    friend AppendEntriesTask;

    // 流程控制，函数没有经过锁保护，请调用时保证
    /**
     * @brief 初始化节点数据,初始化节点选举定时器和leader定时器,初始化rpc方法
     */
    m_sylar::Task<void> init(craft::RPC::RpcDefine& define, int node_id, const std::string& log_path);
    void start();               // 启动rpc(若未启动则无法完成其他通信依赖操作)
    m_sylar::Task<void> stop();

    // 失败0， 成功返回持久化的日志索引
    // require_leader：锁内再确认一次身份，避免"锁外检查通过→拿到锁时已降级"的 TOCTOU
    m_sylar::Task<uint64_t> appendLog(const std::string& cmd, bool require_leader = false);

    // 选举请求处理
    m_sylar::Task<void> handleRequestVote(std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session);            // 投票给其他人，未在term内投票且对方符合资质
    // log处理
    m_sylar::Task<void> handleAppendEntries(std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session);            // 投票给其他人，未在term内投票且对方符合资质
    // 日志状态请求处理
    m_sylar::Task<void> handleLogState(std::shared_ptr<RPC::Request> req, RPC::RPCSession::ptr session);

    // 状态函数
    [[nodiscard]] NodeState::State getState() const {return m_state->getState();}
    [[nodiscard]] NodeState::ptr getNodeState() const {return m_state;}
    [[nodiscard]] RPC::RPCClient::ptr getClient() const {return m_mgr->getClient();}
    [[nodiscard]] RPC::RPCServer::ptr getServer() const {return m_mgr->getServer();}
    // 当前 leader（-1 = 未知），供 put/get 转发使用
    [[nodiscard]] int getLeaderId() const {return m_leader_id.load(std::memory_order_acquire);}
    [[nodiscard]] m_sylar::Task<uint64_t> getLastLogIdx();        // 取最后一条日志索引
    [[nodiscard]] Controller::ptr getController() const {return m_controller;}

    m_sylar::Task<void> setPeerLogState(int id, uint64_t last_index, uint64_t last_term);

    [[nodiscard]] size_t getNodeCount() const {return m_node_count;}
    [[nodiscard]] NodeLog::ptr getNodeLog() const {return m_log;}
    [[nodiscard]] int getId() const {return m_id; }

    // 节点数据获取
    m_sylar::Task<craft::web::NodeView> statusView();

    // 选举时间状态统一放 core，外壳只读取/刷新
    [[nodiscard]] bool electionTimeout(uint64_t now) const {
        return now - m_recent_leader_heart.load(std::memory_order_relaxed) > m_election_interval_time;
    }
    void renewElectionDeadline(uint64_t now, uint64_t interval_ms) {
        m_recent_leader_heart.store(now, std::memory_order_relaxed);
        m_election_interval_time = interval_ms;
    }

protected:
    // 心跳处理，由appendEntries路由到此
    m_sylar::Task<AppendEntriesReply> handleHeartBeat(const AppendEntriesArgs& entry);
    // 更新某个 peer 的复制进度（调用方持有 Controller 锁）。
    // state=Ready 表示已追平 leader，Init 表示还需要补日志。
    void setPeerProgress(int id, uint64_t last_index, uint64_t last_term,
                         uint64_t next_index, uint64_t match_index, PeerState::State state);

    // 数据获取, 需要持锁
    [[nodiscard]] uint64_t getPeerNextIndex(int id) const;
    [[nodiscard]] uint64_t getPeerMatchIndex(int id) const;
    [[nodiscard]] uint64_t getPeerLastLogIndex(int id) const;
    [[nodiscard]] uint64_t getPeerLastLogTerm(int id) const;

public:
    m_sylar::Task<bool>  becomeFollower(uint64_t term);
    m_sylar::Task<bool>  becomeCandidate();
    m_sylar::Task<bool>  becomeLeader();


private:
    m_sylar::CoMutex m_mutex;       // 资源锁


    int m_id {-1};                                                              // 节点id
    NodeState::ptr m_state;
    NodeLog::ptr m_log;      // 日志记录
    size_t m_node_count {0};                                                    // 总节点数目
    std::atomic<int> m_rpc_state {0};           // -1 错误, 0 未初始化， 1 未开始， 2 已启动， 3 stop
    craft::RPCManager* m_mgr {nullptr};
    std::vector<PeerState> m_peers_state;      // 对端节点状态


    // 控制器
    Controller::ptr m_controller = std::make_shared<Controller>(m_mutex);

    // 选举时间状态（外壳通过 electionTimeout / renewElectionDeadline 访问）
    uint64_t m_election_interval_time {0};
    std::atomic<uint64_t> m_recent_leader_heart {0};
    std::atomic<int> m_leader_id {-1};                  // 当前 leader 的 id



};



}
