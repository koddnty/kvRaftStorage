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
m_sylar::Task<std::vector<uint64_t>> CraftTask::call(const std::string service, const std::string method,
                        std::shared_ptr<std::string> req, std::vector<std::shared_ptr<std::string>>& resp) {
    auto peers = std::vector<size_t>(m_node->getNodeCount());
    for (int i = 0; i < peers.size(); i++) {
        peers[i] = i;
    }
    co_return co_await call(service, method, req, resp, peers);
}

m_sylar::Task<std::vector<uint64_t>> CraftTask::call(const std::string service, const std::string method,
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

m_sylar::Task<void> ElectionTask::complete(RaftNodeCore::ptr node, TaskState state, NodeState::ptr curr_state) {
    if (state != TaskState::SUCCESS) {
        M_SYLAR_LOG_INFO(g_logger) << "选举失败";
    }
    co_return;
}



// ========================================
AppendEntriesTask::AppendEntriesTask(const std::shared_ptr<RaftNodeCore>& node, uint64_t begin, uint64_t count) :
    CraftTask(node), m_begin(begin), m_count(count) {
    m_targets.resize(node->getNodeCount());
    for (int i = 0; i < m_targets.size(); i++) {
        m_targets[i] = i;
    }
    m_result.resize(node->getNodeCount(), State::Invalid);
}

bool AppendEntriesTask::storeState(std::shared_ptr<RaftNodeCore> node) {
    m_term = node->getNodeState()->getTerm();
    m_state = node->getNodeState()->getState();
    return true;
}

CraftTask::TaskState AppendEntriesTask::checkState(std::shared_ptr<RaftNodeCore> node) {
    if (m_term == node->getNodeState()->getTerm() &&
        m_state == node->getNodeState()->getState()) {
        return TaskState::SUCCESS;
    }
    return TaskState::CHANGED;
}

m_sylar::Task<void> AppendEntriesTask::task(RaftNodeCore::ptr node,
                                            std::shared_ptr<std::string> req, std::shared_ptr<std::string> resp) {
    std::shared_ptr<AppendEntriesArgs> entries = std::make_shared<AppendEntriesArgs>();
    // if (node_id == m_id) {
    //     m_code = RaftNode::RespCode::SUCCESS;
    //     co_return;
    // }
    if (m_begin > node->getNodeLog()->getLastLogIdx()) {
        M_SYLAR_LOG_ERROR(g_logger) << "尝试复制不存在的日志，索引为: " << m_begin << "  当前最新索引: " << node->getNodeLog()->getLastLogIdx();
        setResult(State::NoLog);
        co_return;
    }
    if (node->getState() != NodeState::State::Leader) {
        setResult(State::BadState);
        co_return;
    }



    entries->set_leader_id(node->getId());
    entries->set_term(node->getNodeState()->getTerm());
    entries->set_leader_commit(node->getNodeLog()->getCommitIndex());
    entries->set_prev_log_index(m_begin - 1);

    const uint64_t prev = (m_begin == 0) ? 0 : m_begin - 1;
    entries->set_prev_log_index(prev);
    if (prev == 0) {
        entries->set_prev_log_term(0);              // 索引 0 是哨兵，term 恒为 0
    }
    else {
        auto log_term = node->getNodeLog()->getTermAt(prev);
        if (log_term.has_value()) {
            entries->set_prev_log_term(*log_term);
        }
        else {
            M_SYLAR_LOG_ERROR(g_logger) << "访问不存在的log，索引: " << prev;
        }
    }

    // 添加日志到请求
    for (uint64_t i = 0; i < m_count; i++) {
        if (m_begin + i != 0) {
            LogEntry* new_entry = entries->add_entries();
            try {
                new_entry->CopyFrom(node->getNodeLog()->getEntriesFrom(m_begin, m_count).back());
            } catch (const std::exception& e) {
                M_SYLAR_LOG_ERROR(g_logger) << e.what();
            }
        }
    }


    // 组装entries
    auto req_bytes = std::make_shared<std::string>();
    std::vector<std::shared_ptr<std::string>> resp_bytes;
    *req_bytes = entries->SerializeAsString();


    // 发送同步信息
    // 轮训所有节点, 发送成为leader的请求.
    // TODO 改为并行发送请求
    auto successed = co_await call("craft", "appendEntries",
                                    req_bytes, resp_bytes, m_targets);
    if (!getValid()) {co_return; }


    // resp 解析
    // 响应处理
    int append_count = 1;
    for(auto id : successed) {
        auto reply = RawToFormate<AppendEntriesReply>(resp_bytes[id]);

        if (reply.term() > node->getNodeState()->getTerm()) {     // 对方term更大
            // 回退至follower
            co_await node->becomeFollower(reply.term());
            setResult(id, State::BadState);
            break;
        }
        else if (!reply.success()) {        // 日志回退
            // TODO 逐次回退到最近未同步
            if (m_begin == 0) {                          // 没有更前面的日志可退了
                setResult(id, State::NoLog);
            }
            else {
                // TODO 需要前向复制更多日志
                setResult(id, State::Continue);
            }
        }
        else {      // 当前节点同步成功
            append_count++;
            setResult(id, State::Success);
        }
    }


    // 后续提交只有失败会改变result状态为CommitFailed
    if (append_count * 2 > node->getNodeCount()) {
        // commit日志
        if (m_count > 0) {
            const uint64_t last = m_begin + m_count - 1;      // 本批最后一条
            const uint64_t term = node->getNodeState()->getTerm();

            if (node->getState() == NodeState::State::Leader
                && node->getNodeLog()->getTermAt(last).value_or(0) == term
                && last > node->getNodeLog()->getCommitIndex()) {
                if (!node->getNodeLog()->commitLog(last)) {
                    M_SYLAR_LOG_ERROR(g_logger) << "日志提交失败 idx=" << last;
                    setResult(State::CommitFailed);
                    co_return;
                }
                    M_SYLAR_LOG_DEBUG(g_logger) << "leader " << node->getId()
                                                << " 日志提交至 " << last;
                }
        }
        setResult(State::Success);
    }
    co_return;
}

m_sylar::Task<void> AppendEntriesTask::complete(std::shared_ptr<RaftNodeCore> node, TaskState state, NodeState::ptr curr_state) {
}

void AppendEntriesTask::setTarget(const std::vector<uint64_t>& peers) {
    m_targets = peers;
}

void AppendEntriesTask::setResult(int i, State st) {
    if (i < m_result.size() && i != getNode()->getId())
        m_result[i] = st;
}

void AppendEntriesTask::setResult(State st) {
    m_result[getNode()->getId()] = st;
}

}