#pragma once
#include "node.hpp"
#include "controller.hpp"


namespace craft {
template<class FormateData>
std::shared_ptr<std::string> FormateToRaw(const FormateData& origin) {
    std::shared_ptr<std::string> value = std::make_shared<std::string>();
    *value = origin.SerializeAsString();
    return value;
}
template<class FormateData>
const FormateData RawToFormate(std::shared_ptr<std::string> raw) {
    if (!raw) {return {}; }
    FormateData value;
    value.ParseFromString(*raw);
    return value;
}


// 操作集合
class TaskContext {
public:
    friend Controller;
    using ptr = std::shared_ptr<TaskContext>;
    enum class State{       // 操作执行结果（不是操作结果）
        SUCCESS,
        TIMEOUT,
        CHANGED,
        UNKNOWN         // 其他错误
    };
    TaskContext(const std::shared_ptr<RaftNode>& node) : m_node(node) {};
    TaskContext(const TaskContext& other) = default;

    virtual bool storeState(std::shared_ptr<RaftNode> node) = 0;            // 状态数据自组装函数
    virtual State checkState(std::shared_ptr<RaftNode> node) = 0;           // 状态数据检查函数
    virtual m_sylar::Task<void> task(std::shared_ptr<RaftNode> node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) = 0;          // 用户操作
    virtual m_sylar::Task<void> complete(std::shared_ptr<RaftNode> node, State state, NodeState::ptr curr_state);          // 任务异常处理，出现异常后任务强制取消


    /**
     * 解锁任务队列-执行网络IO-检查状态-继续任务/返回状态
     * @param req 请求数据
     * @param resp 响应队列,索引为节点id
     * @return 成功响应节点id
     */
    m_sylar::Task<void> run(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp);          // 执行
    m_sylar::Task<std::vector<uint64_t>> call(const std::string service, const std::string method,
                            std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp);          // 发送rpc请求，接收后检查状态并继续task
    m_sylar::Task<std::vector<uint64_t>> call(const std::string service, const std::string method,
                            std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp, const std::vector<uint64_t>& peers);          // 发送rpc请求，接收后检查状态并继续task


    [[nodiscard]] bool getValid() {return m_valid; }


private:
    bool m_valid = true;
    std::shared_ptr<RaftNode> m_node;
};




// 具体操作
class ElectionContext : public TaskContext {
public:
    ElectionContext(const std::shared_ptr<RaftNode>& node) : TaskContext(node) {} ;
    bool storeState(std::shared_ptr<RaftNode> node) override;                 // 状态数据自组装函数
    State checkState(std::shared_ptr<RaftNode> node) override;           // 状态数据检查函数

    m_sylar::Task<void> task(RaftNode::ptr node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) override;
    m_sylar::Task<void> complete(std::shared_ptr<RaftNode> node, State state, NodeState::ptr curr_state) override;          // 任务完成处理

private:
    NodeState::State m_state;
    uint64_t m_term;
    int m_candidate;
    uint64_t m_last_log_idx;
    uint64_t m_last_log_term;
};
}
