//
// Created by koddnty on 2026/12/6.
//
#include "node.hpp"

namespace craft {

m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::put(const std::string& cmd) {
    // 使用函数
    if (m_node->getState() != NodeState::State::Leader) {co_return AppendEntriesTask::State::BadState; }
    // 日志和任期匹配,进行日志复制
    // 日志追加
    uint64_t rt = co_await m_node->appendLog(cmd);
    if (rt == 0) {
        co_return AppendEntriesTask::State::Failed;
    }
    AppendEntriesTask::State st = co_await appendEntries(rt, 1);
    co_return st; 
}



// 选举函数,选举超时后使用
m_sylar::Task<void, m_sylar::TaskBeginExecuter> RaftNodeClient::startElection() {
    ElectionTask::ptr election = std::make_shared<ElectionTask>(m_node);
    std::shared_ptr<std::string> m_req = std::make_shared<std::string>();
    std::shared_ptr<std::string> m_resp = std::make_shared<std::string>();
    co_await election->run(m_req, m_resp);
    co_return;
}


m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntries(uint64_t begin, uint64_t count) {
    std::vector<uint64_t> targets;
    for (uint64_t i = 0; i < m_node->getNodeCount(); ++i) { targets.push_back(i); }
    co_return co_await appendEntriesTo(targets, begin, count);
}


m_sylar::Task<AppendEntriesTask::State> RaftNodeClient::appendEntriesTo
                (const std::vector<uint64_t>& target, uint64_t begin, uint64_t count) {
    auto task = std::make_shared<AppendEntriesTask>(m_node, begin, count);
    task->setTarget(target);
    co_await task->run(nullptr, nullptr);
    co_return task->getResult();
}

}