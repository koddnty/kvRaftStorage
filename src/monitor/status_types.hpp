#pragma once
// 监控模块与 Raft 之间的数据契约（纯 POD，不依赖任何 Raft 类型）
// RaftNode 只需要在 statusView() 里填这个结构体，web 模块不反向依赖 raft。
#include <cstdint>
#include <string>
#include <vector>

namespace craft::web {

// 对端节点（leader 视角的复制进度；follower 一般填 0/空）
struct PeerView {
    int         id {0};
    uint64_t    match_index {0};        // 已确认复制到的索引（没有就填 0）
    uint64_t    last_log_index {0};     // 对端已知的最后一条（没有就填 0）
    std::string state {"unknown"};      // Ready / Init / unknown
};

// 单个节点的快照
struct NodeView {
    int         id {-1};
    std::string role {"unknown"};       // Follower / Candidate / Leader / InValid
    uint64_t    term {0};               // 当前任期
    int64_t     voted_for {-1};         // 本任期投给谁，-1 = 未投票

    uint64_t    commit_idx {0};         // 已提交
    uint64_t    applied_idx {0};        // 已应用（没有状态机时保持 0）
    uint64_t    last_log_idx {0};       // 内存中的最后一条
    uint64_t    last_log_term {0};
    uint64_t    persist_idx {0};        // 已落盘水位
    uint64_t    first_idx {0};          // 内存窗口起点（0 = 哨兵）

    uint64_t    seg_count {0};          // 段文件数量
    uint64_t    seg_bytes {0};          // 段文件总字节数（可选，填 0 也行）

    uint64_t    election_interval_ms {0};   // 当前选举超时
    uint64_t    since_heartbeat_ms {0};     // 距上次 leader 心跳的毫秒数

    std::vector<PeerView> peers;
};

}   // namespace craft::web
