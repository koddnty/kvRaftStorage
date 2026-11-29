#pragma once
// ============================================================================
//  Raft 集群状态监控模块 —— 只提供数据接口（header-only，不需要改 CMake）
//
//  对外只有一个入口：
//      craft::web::start(server, provider);
//
//  注册的接口（纯 JSON，不提供任何静态文件）：
//      GET /status          → 本节点完整状态
//      GET /status/health   → {"ok":true,...} 轻量探活
//      GET /status/peers    → 只看 peers 数组
//
//  前端页面（monitor/web/）由 nginx 托管，nginx 再把 /status 反代到各节点；
//  也可以让页面直接按端口访问（响应带 Access-Control-Allow-Origin: *）。
//
//  provider 是一个协程，由调用方在锁内读取 RaftNode 状态后返回 NodeView：
//      craft::web::start(server, [node]() -> m_sylar::Task<craft::web::NodeView> {
//          co_return co_await node->statusView();
//      });
// ============================================================================

#include "status_types.hpp"

#include <coroutine/coro20/task.hpp>
#include <server/http/httpServer.hpp>

#include <chrono>
#include <cstdio>
#include <functional>
#include <sstream>
#include <string>
#include <vector>

namespace craft::web {

using Provider = std::function<m_sylar::Task<NodeView>()>;

namespace detail {

// HandlerFunc 是函数指针、不能捕获，所以 provider 放在这里
inline Provider& provider() { static Provider p; return p; }

// ---- JSON ----
inline std::string jsonEscape(const std::string& s) {
    std::string out;
    out.reserve(s.size() + 8);
    for (char c : s) {
        switch (c) {
            case '"':  out += "\\\""; break;
            case '\\': out += "\\\\"; break;
            case '\n': out += "\\n";  break;
            case '\r': out += "\\r";  break;
            case '\t': out += "\\t";  break;
            default:
                if (static_cast<unsigned char>(c) < 0x20) {
                    char buf[8];
                    std::snprintf(buf, sizeof(buf), "\\u%04x", c);
                    out += buf;
                } else {
                    out += c;
                }
        }
    }
    return out;
}

inline uint64_t nowMs() {
    using namespace std::chrono;
    return static_cast<uint64_t>(
        duration_cast<milliseconds>(system_clock::now().time_since_epoch()).count());
}

inline std::string toJson(const NodeView& v) {
    std::ostringstream os;
    os << "{\"ok\":true,\"ts\":" << nowMs() << ",\"node\":{"
       << "\"id\":" << v.id
       << ",\"role\":\"" << jsonEscape(v.role) << "\""
       << ",\"term\":" << v.term
       << ",\"voted_for\":" << v.voted_for
       << ",\"commit_idx\":" << v.commit_idx
       << ",\"applied_idx\":" << v.applied_idx
       << ",\"last_log_idx\":" << v.last_log_idx
       << ",\"last_log_term\":" << v.last_log_term
       << ",\"persist_idx\":" << v.persist_idx
       << ",\"first_idx\":" << v.first_idx
       << ",\"seg_count\":" << v.seg_count
       << ",\"seg_bytes\":" << v.seg_bytes
       << ",\"election_interval_ms\":" << v.election_interval_ms
       << ",\"since_heartbeat_ms\":" << v.since_heartbeat_ms
       << "},\"peers\":[";
    for (size_t i = 0; i < v.peers.size(); ++i) {
        const auto& p = v.peers[i];
        if (i) { os << ','; }
        os << "{\"id\":" << p.id
           << ",\"match_index\":" << p.match_index
           << ",\"last_log_index\":" << p.last_log_index
           << ",\"state\":\"" << jsonEscape(p.state) << "\"}";
    }
    os << "]}";
    return os.str();
}

// ---- 回包：一个请求一次发送，不保持长连接（监控接口不需要） ----
inline m_sylar::Task<void> send(m_sylar::http::HttpSession::ptr session,
                                int code, std::string body) {
    session->setKeepAlive(false);

    auto resp = session->getResponse();
    resp->setStatus(static_cast<m_sylar::http::StatusCode>(code));
    resp->setBody(body);
    resp->replaceHeader("Content-Type", "application/json; charset=utf-8");
    resp->replaceHeader("Access-Control-Allow-Origin", "*");
    resp->replaceHeader("Cache-Control", "no-store");

    co_await session->co_sendResp();
    co_return;
}

// ---- 接口实现 ----
inline m_sylar::Task<void> handleStatus(m_sylar::http::HttpSession::ptr session) {
    if (!provider()) {
        co_await send(session, 503, "{\"ok\":false,\"err\":\"provider not set\"}");
        co_return;
    }
    NodeView v = co_await provider()();
    co_await send(session, 200, toJson(v));
}

inline m_sylar::Task<void> handleHealth(m_sylar::http::HttpSession::ptr session) {
    std::string body = "{\"ok\":true,\"ts\":" + std::to_string(nowMs());
    if (provider()) {
        NodeView v = co_await provider()();
        body += ",\"id\":" + std::to_string(v.id) +
                ",\"role\":\"" + jsonEscape(v.role) + "\"" +
                ",\"term\":" + std::to_string(v.term);
    }
    body += "}";
    co_await send(session, 200, body);
}

inline m_sylar::Task<void> handlePeers(m_sylar::http::HttpSession::ptr session) {
    if (!provider()) {
        co_await send(session, 503, "{\"ok\":false,\"err\":\"provider not set\"}");
        co_return;
    }
    NodeView v = co_await provider()();
    std::ostringstream os;
    os << "{\"ok\":true,\"id\":" << v.id << ",\"peers\":[";
    for (size_t i = 0; i < v.peers.size(); ++i) {
        const auto& p = v.peers[i];
        if (i) { os << ','; }
        os << "{\"id\":" << p.id << ",\"match_index\":" << p.match_index
           << ",\"last_log_index\":" << p.last_log_index
           << ",\"state\":\"" << jsonEscape(p.state) << "\"}";
    }
    os << "]}";
    co_await send(session, 200, os.str());
}

}   // namespace detail

// ============================================================================
//  启动：只把 /status* 注册到调用方传入的 httpServer 上（静态资源交给 nginx）
// ============================================================================
inline void start(m_sylar::http::HttpServer::ptr server, Provider provider) {
    detail::provider() = std::move(provider);

    server->GET("/status",        &detail::handleStatus);
    server->GET("/status/health", &detail::handleHealth);
    server->GET("/status/peers",  &detail::handlePeers);
}

}   // namespace craft::web
