#pragma once

#include <cstddef>
#include <cstdint>

namespace craft {

// Raft 领域类型。底层类型保持与协议和持久化格式一致，只提升字段语义。
using NodeId = int32_t;
using NodeCount = std::size_t;
using Term = uint64_t;
using LogIndex = uint64_t;
using LogCount = uint64_t;
using LeaderEpoch = uint64_t;
using ReplicationSeq = uint64_t;
using TimestampMs = uint64_t;
using ClientId = uint64_t;
using ClientRequestSeq = uint64_t;

}  // namespace craft
