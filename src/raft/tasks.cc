//
// Created by koddnty on 2026/12/4.
//
#include "tasks.hpp"

namespace craft {
static auto g_logger = M_SYLAR_LOG_NAME("craft");


m_sylar::Task<void> TaskContext::complete(std::shared_ptr<RaftNode> node, State state, NodeState::ptr curr_state) {
    M_SYLAR_LOG_INFO(g_logger) << "未处理的状态不匹配问题，任务取消";
    co_return ;
}


m_sylar::Task<void> TaskContext::run(std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) {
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
m_sylar::Task<std::vector<uint64_t>> TaskContext::call(const std::string service, const std::string method,
                        std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp) {
    auto peers = std::vector<size_t>(m_node->getNodeCount());
    for (int i = 0; i < peers.size(); i++) {
        peers[i] = i;
    }
    co_return co_await call(service, method, req, resp, peers);
}


m_sylar::Task<std::vector<uint64_t>> TaskContext::call(const std::string service, const std::string method,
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
    if (State::SUCCESS != st) {
        // 失败进入completeion(reason), 取消任务
        co_await complete(m_node, st, m_node->getNodeState());
        m_valid = false;
    }
    // 成功继续
    co_return result;
}




// 操作：
bool ElectionContext::storeState(std::shared_ptr<RaftNode> node) {
    m_term = node->getNodeState()->getTerm();
    m_candidate = node->getNodeState()->getId();
    m_state = node->getNodeState()->getState();
    m_last_log_idx = node->getNodeLog()->getLastLogIdx();
    m_last_log_term = node->getNodeLog()->getLastLogTerm();
    return true;
}

ElectionContext::State ElectionContext::checkState(std::shared_ptr<RaftNode> node) {
    if (m_term == node->getNodeState()->getTerm() &&
        m_state == node->getNodeState()->getState() &&
        m_candidate == node->getNodeState()->getId() &&
        m_last_log_idx == node->getNodeLog()->getLastLogIdx() &&
        m_last_log_term == node->getNodeLog()->getLastLogTerm()) {
        return State::SUCCESS;
    }
    return State::CHANGED;
}

m_sylar::Task<void> ElectionContext::task(RaftNode::ptr node, std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) {
    // 成为candidatte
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

m_sylar::Task<void> ElectionContext::complete(RaftNode::ptr node, State state, NodeState::ptr curr_state) {
    if (state != State::SUCCESS) {
        M_SYLAR_LOG_INFO(g_logger) << "选举失败";
    }
    co_return;
}


}