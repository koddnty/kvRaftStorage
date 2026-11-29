# 监控模块（src/monitor）

Raft 集群状态监控。**后端只提供数据接口**（header-only，不改 CMake），
静态页面由 nginx 托管。

```
src/monitor/
├── status_types.hpp     # 与 Raft 的数据契约（纯 POD）
├── monitor.hpp          # 只注册 /status* 接口（header-only）
├── README.md
├── tools/sighandler.cc  # 可选：崩溃时打印调用栈（LD_PRELOAD）
└── web/                 # 前端，交给 nginx
    ├── index.html
    ├── app.js
    └── style.css
```

## 一、HTTP 接口

| 方法 | 路径 | 说明 |
|---|---|---|
| GET | `/status` | 本节点完整状态（JSON） |
| GET | `/status/health` | 轻量探活：`{"ok":true,"id":0,"role":"Leader","term":3}` |
| GET | `/status/peers` | 只看对端进度 |

`/status` 返回示例：

```json
{
  "ok": true,
  "ts": 1795943282684,
  "node": {
    "id": 0, "role": "Leader", "term": 5, "voted_for": 0,
    "commit_idx": 3, "applied_idx": 0,
    "last_log_idx": 3, "last_log_term": 5, "persist_idx": 3, "first_idx": 0,
    "seg_count": 1, "seg_bytes": 0,
    "election_interval_ms": 3200, "since_heartbeat_ms": 12
  },
  "peers": [
    {"id": 1, "match_index": 3, "last_log_index": 3, "state": "Ready"}
  ]
}
```

响应头带 `Access-Control-Allow-Origin: *`，页面可以跨端口直接轮询各节点。
每个请求发完即关连接（`setKeepAlive(false)`），监控场景不需要长连接。

## 二、接入步骤

### 1. `NodeState` 加 getter（node.hpp）
```cpp
[[nodiscard]] int64_t getVotedFor() const { return m_voted_for; }
```

### 2. `NodeLog` 加段数量 getter（log.hpp，可选）
```cpp
[[nodiscard]] std::size_t getSegCount() const { return m_segs.size(); }
```

### 3. `RaftNode::statusView()`（node.hpp 声明 + node.cc 实现）
已在仓库里实现：持 `m_mutex` 取快照，未初始化时返回 `role="Starting"`。

### 4. main.cc 注册（`server->start()` 之前）
```cpp
#include "monitor/monitor.hpp"

craft::web::start(server, [node]() -> m_sylar::Task<craft::web::NodeView> {
    co_return co_await node->statusView();
});
```

## 三、nginx 托管前端

```nginx
server {
    listen 8080;
    root /home/koddnty/user/projects/KVraft/KVRaftStorage/src/monitor/web;

    location / {
        index index.html;
        try_files $uri $uri/ /index.html;
    }

    # 可选：把每个节点反代成 /nodeN/status，页面就不用跨端口
    location /node0/status { proxy_pass http://127.0.0.1:8666/status; }
    location /node1/status { proxy_pass http://127.0.0.1:8667/status; }
    location /node2/status { proxy_pass http://127.0.0.1:8668/status; }
    location /node3/status { proxy_pass http://127.0.0.1:8669/status; }
}
```

页面默认直接轮询 `8666~8669`（顶部输入框可改），也可以改成走上面的反代路径。

## 四、注意事项

1. 后端**不再提供任何静态文件**；`/monitor/*` 在节点上会返回"无 handler"（nginx 负责）。
2. `statusView()` 必须持 `m_mutex`，否则与 handler 并发读日志/状态是数据竞争。
3. 未初始化完成（`m_rpc_state != 2`）时返回 `role="Starting"`，不读 NodeLog。
4. `applied_idx` 目前恒为 0（状态机未接入）；`peers[].match_index` 暂时镜像 `last_log_index`。
