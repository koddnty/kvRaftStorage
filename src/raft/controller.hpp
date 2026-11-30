//
// Created by koddnty on 2026/11/30.
//
#pragma once
#include "node.hpp"

namespace craft {


template<class FormateData>
void FormateToRaw(const FormateData& origin, std::shared_ptr<std::string> raw) {
    if (!raw) {return; }
    *raw = origin.SerializeAsString();
}
template<class FormateData>
void RawToFormate(std::shared_ptr<std::string> raw, const FormateData& origin) {
    if (!raw) {return; }
    origin.ParseFromString(*raw);
}


class Controller;
// 操作集合
class TaskContext {
public:
    using ptr = std::shared_ptr<TaskContext>;
    enum class State{       // 操作执行结果（不是操作结果）
        SUCCESS,
        TIMEOUT,
        CHANGED,
        UNKNOWN
    };

    TaskContext(NodeState::ptr state);

    virtual bool init() = 0;            // 状态数据自组装函数
    virtual bool valid() = 0;           // 状态数据检查函数

    m_sylar::Task<uint> call(std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp);          // 发送rpc请求，接收后检查状态并继续task
    m_sylar::Task<uint> call(std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp, const std::vector<uint64_t>& peers);          // 发送rpc请求，接收后检查状态并继续task
    NodeState::ptr getState() {return m_curr_state; }


    virtual m_sylar::Task<void> execute(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) = 0;          // 用户操作
private:
    std::shared_ptr<Controller> m_controller;
    std::string m_service;
    std::string m_method;
};



class Controller {
public:
    using ptr = std::shared_ptr<Controller>;
    Controller() = default;
    ~Controller() = default;


private:
    m_sylar::CoMutex m_mutex;
    std::vector<TaskContext::ptr> m_tasks;
    RaftNode m_node;
};




class ElectionContext : public TaskContext {
public:
    bool init() override;
    bool valid() override;

    m_sylar::Task<void> execute(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) override;

private:
    uint64_t term;
    //...
};
}