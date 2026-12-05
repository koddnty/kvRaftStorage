//
// Created by koddnty on 2026/11/30.
//
#pragma once
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include <coroutine/coro20/task.hpp>
#include <sylar/basic/noncopyable.h>
#include <sylar/basic/sync/signal.hpp>
#include <sylar/basic/sync/lock.hpp>
#include "state.hpp"       // NodeState 定义

namespace craft {
    // 任务执行Controller， 一个raft节点的任务依赖此controller顺序状态转换
class Controller {
public:
    using ptr = std::shared_ptr<Controller>;
    explicit Controller(m_sylar::CoMutex& mutex) : m_mutex(mutex) {};
    ~Controller() = default;

    m_sylar::Task<void> acquire() {co_await m_mutex.lock(); co_return;}
    m_sylar::Task<void> release() {m_mutex.unlock(); co_return;}

private:
    m_sylar::CoMutex& m_mutex;
    m_sylar::coro::Semaphore m_sem_t {1};
};



}