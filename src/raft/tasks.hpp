#pragma once
#include <coroutine/coro20/task.hpp>
#include "controller.hpp"
#include "node_core.hpp"
#include "state.hpp"        // NodeState

namespace craft { class RaftNodeCore; }   // 前向声明：node_core.hpp 也包含本文件


namespace craft {
template<class FormateData>
std::shared_ptr<std::string> FormateToRaw(const FormateData& origin) {
    std::shared_ptr<std::string> value = std::make_shared<std::string>();
    *value = origin.SerializeAsString();
    return value;
}
template<class FormateData>
FormateData RawToFormate(const std::shared_ptr<std::string>& raw) {
    if (!raw) {return {}; }
    FormateData value;
    value.ParseFromString(*raw);
    return value;
}


// 操作集合
class CraftTask {
public:
    friend Controller;
    using ptr = std::shared_ptr<CraftTask>;
    enum class TaskState{       // 操作状态（不是操作结果）
        SUCCESS,
        TIMEOUT,
        CHANGED,
        UNKNOWN         // 其他错误
    };
    explicit CraftTask(const std::shared_ptr<RaftNodeCore>& node) : m_node(node) {};
    CraftTask(const CraftTask& other) = default;

    virtual bool storeState(std::shared_ptr<RaftNodeCore> node) = 0;            // 状态数据自组装函数
    virtual TaskState checkState(std::shared_ptr<RaftNodeCore> node) = 0;           // 状态数据检查函数
    virtual m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) = 0;          // 用户操作
    virtual m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state);          // 任务异常处理，出现异常后任务强制取消


    /**
     * 解锁任务队列-执行网络IO-检查状态-继续任务/返回状态
     * @param req 请求数据
     * @param resp 响应队列,索引为节点id
     * @return 成功响应节点id
     */
    m_sylar::Task<void> run(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp);          // 执行
    m_sylar::Task<std::vector<uint64_t>> call( std::string service,  std::string method,
                            std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp);          // 发送rpc请求，接收后检查状态并继续task
    m_sylar::Task<std::vector<uint64_t>> call( std::string service,  std::string method,
                            std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp, const std::vector<uint64_t>& peers);          // 发送rpc请求，接收后检查状态并继续task


    // 返回上次call操作后到重新执行时，当前操作是否合法
    [[nodiscard]] bool getValid() const {return m_valid; }
protected:
    std::shared_ptr<RaftNodeCore> getNode() const {return m_node; }
private:
    bool m_valid = true;
    std::shared_ptr<RaftNodeCore> m_node;
};




// 具体操作
// 选举任务 ========================================
class ElectionTask : public CraftTask {
public:
    explicit ElectionTask(std::shared_ptr<RaftNodeCore> node) : CraftTask(std::move(node)) {} ;
    bool storeState(std::shared_ptr<RaftNodeCore> node) override;                 // 状态数据自组装函数
    TaskState checkState(std::shared_ptr<RaftNodeCore> node) override;           // 状态数据检查函数

    m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) override;
    m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) override;          // 任务完成处理

private:
    NodeState::State m_state {NodeState::State::InValid};
    uint64_t m_term {0};
    int m_candidate {-1};
    uint64_t m_last_log_idx {0};
    uint64_t m_last_log_term {0};
};


// 日志复制任务 ========================================
class AppendEntriesTask : public CraftTask {
public:
    enum class State{           // 操作结果
        Success,
        NoLog,
        Failed,
        BadState,
        Continue,
        CommitFailed,           // 提交但失败了
        Invalid             //  不合法的状态
    };

    enum class PeerState {      // 单个节点的执行状态（索引 = 节点 id）
        Pending,                // 还没处理
        Success,                // 已追平
        Behind,                 // 日志落后（可回退重试）
        RpcFailed,              // 没拿到回包
        HigherTerm              // 对方 term 更高
    };

    explicit AppendEntriesTask(const std::shared_ptr<RaftNodeCore>& node, uint64_t begin, uint64_t count);
    bool storeState(std::shared_ptr<RaftNodeCore> node) override;                 // 状态数据自组装函数
    CraftTask::TaskState checkState(std::shared_ptr<RaftNodeCore> node) override;           // 状态数据检查函数

    m_sylar::Task<void> task(std::shared_ptr<RaftNodeCore> node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) override;
    m_sylar::Task<void> complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) override;          // 任务完成处理

    void setTarget(const std::vector<uint64_t>& peers);

    // 任务结论（这次调用整体成不成）
    [[nodiscard]] State getResult() const { return m_code; }
    // 某个节点这次的状态（越界返回 Pending，不抛也不 UB）
    [[nodiscard]] const std::vector<PeerState>& getPeerStates() const {
        return m_peer_state;
    }

private:
    void markPeer(uint64_t id, PeerState st);
    // 把 [from, last] 这一批发给 m_batch 里的节点；返回 false 表示本轮应终止（状态坏了）
    m_sylar::Task<bool> sendBatch(std::shared_ptr<RaftNodeCore> node, uint64_t from,
                                  uint64_t last, bool withEntries);

    // 复制失败时直接查对端日志状态，返回 last_log_index（失败返回 0）。
    // 只在 AppendEntriesTask 内部用，调用时持有 Controller 锁。
    m_sylar::Task<uint64_t> refreshPeer(std::shared_ptr<RaftNodeCore> node, int id);

private:
    uint64_t m_term {0};
    NodeState::State m_state {NodeState::State::InValid};
    std::vector<uint64_t> m_targets{};
    std::vector<PeerState> m_peer_state;   // 每节点状态
    std::vector<uint64_t> m_next;          // 每个节点的 nextIndex（0 = 放弃）
    std::vector<uint64_t> m_match;         // 每个节点已确认的 matchIndex
    std::vector<uint8_t>  m_retry;         // 每个节点刷新状态的次数
    std::vector<uint64_t> m_batch;         // 本轮实际发送的节点

    uint64_t m_begin {0};
    uint64_t m_count {0};
    State m_code {State::Invalid};          // 任务结论
};



;}
