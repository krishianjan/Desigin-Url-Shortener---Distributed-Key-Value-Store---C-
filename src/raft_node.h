cat > src/raft_node.h << 'EOF'
#pragma once
#include <grpcpp/grpcpp.h>
#include "proto/raft.grpc.pb.h"
#include <unordered_map>
#include <mutex>
#include <thread>
#include <atomic>
#include <vector>
#include <string>

using grpc::Server;
using grpc::ServerContext;
using grpc::Status;
using raftkv::Raft;

class RaftNode final : public Raft::Service {
public:
    RaftNode(const std::string& node_id, const std::string& address,
             const std::vector<std::string>& peer_addresses);
    ~RaftNode();

    Status RequestVote(ServerContext* ctx, const raftkv::RequestVoteReq* req,
                       raftkv::RequestVoteResp* resp) override;
    Status AppendEntries(ServerContext* ctx, const raftkv::AppendEntriesReq* req,
                         raftkv::AppendEntriesResp* resp) override;
    Status InstallSnapshot(ServerContext* ctx, const raftkv::InstallSnapshotReq* req,
                           raftkv::InstallSnapshotResp* resp) override;
    Status Put(ServerContext* ctx, const raftkv::PutRequest* req,
               raftkv::PutResponse* resp) override;
    Status Get(ServerContext* ctx, const raftkv::GetRequest* req,
               raftkv::GetResponse* resp) override;

    void Start();
    void Stop();

private:
    struct PersistentState {
        uint64_t current_term = 0;
        std::string voted_for;
        std::vector<raftkv::LogEntry> log;
    };
    struct VolatileState {
        uint64_t commit_index = 0;
        uint64_t last_applied = 0;
        std::vector<uint64_t> next_index;
        std::vector<uint64_t> match_index;
    };

    std::string id_;
    std::string address_;
    std::vector<std::string> peer_addrs_;
    std::atomic<bool> running_{true};
    std::atomic<bool> is_leader_{false};
    std::unique_ptr<std::thread> election_timer_;
    std::unique_ptr<std::thread> heartbeat_timer_;

    std::unordered_map<std::string, std::string> kv_store_;
    mutable std::shared_mutex kv_mutex_;

    PersistentState persistent_;
    VolatileState volatile_;
    mutable std::shared_mutex raft_mutex_;

    void SavePersistentState();
    void LoadPersistentState();
    void SaveSnapshot(uint64_t last_included_index, uint64_t last_included_term);
    bool LoadSnapshot();

    void BecomeFollower(uint64_t term, const std::string& leader_id);
    void BecomeCandidate();
    void BecomeLeader();
    void SendHeartbeats();
    void RunElectionTimer();
    void RunHeartbeatTimer();
    void ApplyCommittedEntries();
    void ReplicateLogEntries();
    void SendAppendEntries(const std::string& peer, uint64_t next_idx);
    bool CheckLogMatch(uint64_t prev_index, uint64_t prev_term);

    std::unordered_map<std::string, std::unique_ptr<raftkv::Raft::Stub>> stubs_;
    void CreateStubs();
};
EOF