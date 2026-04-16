cat > src/raft_node.cpp << 'EOF'
#include "raft_node.h"
#include <grpcpp/create_channel.h>
#include <grpcpp/security/server_credentials.h>
#include <grpcpp/server_builder.h>
#include <fstream>
#include <random>
#include <chrono>
#include <iostream>
#include <algorithm>

using namespace std::chrono_literals;

RaftNode::RaftNode(const std::string& node_id, const std::string& address,
                   const std::vector<std::string>& peer_addresses)
    : id_(node_id), address_(address), peer_addrs_(peer_addresses) {
    LoadPersistentState();
    LoadSnapshot();
    CreateStubs();
    // Initialize volatile leader state later
}

RaftNode::~RaftNode() { Stop(); }

void RaftNode::CreateStubs() {
    for (const auto& peer : peer_addrs_) {
        auto channel = grpc::CreateChannel(peer, grpc::InsecureChannelCredentials());
        stubs_[peer] = raftkv::Raft::NewStub(channel);
    }
}

void RaftNode::Start() {
    // Start gRPC server
    grpc::ServerBuilder builder;
    builder.AddListeningPort(address_, grpc::InsecureServerCredentials());
    builder.RegisterService(this);
    auto server = builder.BuildAndStart();
    std::cout << "Node " << id_ << " running at " << address_ << std::endl;

    // Start background timers
    election_timer_ = std::make_unique<std::thread>(&RaftNode::RunElectionTimer, this);
    server->Wait();
}

void RaftNode::Stop() {
    running_ = false;
    if (election_timer_ && election_timer_->joinable()) election_timer_->join();
    if (heartbeat_timer_ && heartbeat_timer_->joinable()) heartbeat_timer_->join();
}

// Leader election
void RaftNode::RunElectionTimer() {
    std::random_device rd;
    std::mt19937 gen(rd());
    std::uniform_int_distribution<> dist(150, 300);
    while (running_) {
        std::this_thread::sleep_for(std::chrono::milliseconds(dist(gen)));
        if (!running_) break;
        {
            std::shared_lock lock(raft_mutex_);
            if (is_leader_) continue;
        }
        BecomeCandidate();
    }
}

void RaftNode::BecomeCandidate() {
    std::unique_lock lock(raft_mutex_);
    persistent_.current_term++;
    persistent_.voted_for = id_;
    SavePersistentState();
    is_leader_ = false;
    uint64_t last_log_term = persistent_.log.empty() ? 0 : persistent_.log.back().term();
    uint64_t last_log_index = persistent_.log.size();
    lock.unlock();

    int votes = 1;
    for (const auto& peer : peer_addrs_) {
        raftkv::RequestVoteReq req;
        req.set_term(persistent_.current_term);
        req.set_candidate_id(id_);
        req.set_last_log_index(last_log_index);
        req.set_last_log_term(last_log_term);
        raftkv::RequestVoteResp resp;
        grpc::ClientContext ctx;
        auto status = stubs_[peer]->RequestVote(&ctx, req, &resp);
        if (status.ok() && resp.vote_granted()) votes++;
        if (votes > (int)(peer_addrs_.size() + 1) / 2) {
            BecomeLeader();
            return;
        }
    }
}

void RaftNode::BecomeLeader() {
    std::unique_lock lock(raft_mutex_);
    if (!running_) return;
    is_leader_ = true;
    std::cout << "[INFO] Node " << id_ << " elected leader for term " << persistent_.current_term << std::endl;
    // Initialize leader volatile state
    volatile_.next_index.assign(peer_addrs_.size(), persistent_.log.size() + 1);
    volatile_.match_index.assign(peer_addrs_.size(), 0);
    lock.unlock();
    heartbeat_timer_ = std::make_unique<std::thread>(&RaftNode::RunHeartbeatTimer, this);
}

void RaftNode::RunHeartbeatTimer() {
    while (running_) {
        std::this_thread::sleep_for(50ms);
        if (!is_leader_) break;
        SendHeartbeats();
    }
}

void RaftNode::SendHeartbeats() {
    std::shared_lock lock(raft_mutex_);
    if (!is_leader_) return;
    for (size_t i = 0; i < peer_addrs_.size(); ++i) {
        SendAppendEntries(peer_addrs_[i], volatile_.next_index[i]);
    }
}

void RaftNode::SendAppendEntries(const std::string& peer, uint64_t next_idx) {
    std::shared_lock lock(raft_mutex_);
    uint64_t prev_log_index = next_idx - 1;
    uint64_t prev_log_term = (prev_log_index == 0) ? 0 : persistent_.log[prev_log_index-1].term();
    raftkv::AppendEntriesReq req;
    req.set_term(persistent_.current_term);
    req.set_leader_id(id_);
    req.set_prev_log_index(prev_log_index);
    req.set_prev_log_term(prev_log_term);
    for (uint64_t i = next_idx-1; i < persistent_.log.size(); ++i) {
        *req.add_entries() = persistent_.log[i];
    }
    req.set_leader_commit(volatile_.commit_index);
    lock.unlock();

    raftkv::AppendEntriesResp resp;
    grpc::ClientContext ctx;
    auto status = stubs_[peer]->AppendEntries(&ctx, req, &resp);
    if (!status.ok()) return;

    std::unique_lock lock2(raft_mutex_);
    if (!is_leader_) return;
    if (resp.success()) {
        int idx = std::find(peer_addrs_.begin(), peer_addrs_.end(), peer) - peer_addrs_.begin();
        volatile_.match_index[idx] = req.entries_size() + prev_log_index;
        volatile_.next_index[idx] = volatile_.match_index[idx] + 1;
        // Update commit index
        for (uint64_t N = volatile_.commit_index+1; N <= persistent_.log.size(); ++N) {
            int count = 1;
            for (size_t i = 0; i < peer_addrs_.size(); ++i)
                if (volatile_.match_index[i] >= N) count++;
            if (count > (int)(peer_addrs_.size()+1)/2 && persistent_.log[N-1].term() == persistent_.current_term)
                volatile_.commit_index = N;
        }
        ApplyCommittedEntries();
    } else {
        int idx = std::find(peer_addrs_.begin(), peer_addrs_.end(), peer) - peer_addrs_.begin();
        if (volatile_.next_index[idx] > 1) volatile_.next_index[idx]--;
    }
}

void RaftNode::ApplyCommittedEntries() {
    while (volatile_.last_applied < volatile_.commit_index) {
        volatile_.last_applied++;
        const auto& entry = persistent_.log[volatile_.last_applied-1];
        std::string cmd = entry.command();
        // Parse command: "PUT:key:value" or "DELETE:key"
        std::unique_lock kv_lock(kv_mutex_);
        if (cmd.rfind("PUT:", 0) == 0) {
            std::string key = cmd.substr(4, cmd.find(':',4)-4);
            std::string value = cmd.substr(cmd.find(':',4)+1);
            kv_store_[key] = value;
        } else if (cmd.rfind("DELETE:", 0) == 0) {
            std::string key = cmd.substr(7);
            kv_store_.erase(key);
        }
    }
}

Status RaftNode::RequestVote(ServerContext*, const raftkv::RequestVoteReq* req,
                             raftkv::RequestVoteResp* resp) {
    std::unique_lock lock(raft_mutex_);
    if (req->term() < persistent_.current_term) {
        resp->set_vote_granted(false);
        resp->set_term(persistent_.current_term);
        return Status::OK;
    }
    if (req->term() > persistent_.current_term) {
        BecomeFollower(req->term(), "");
    }
    uint64_t last_log_term = persistent_.log.empty() ? 0 : persistent_.log.back().term();
    uint64_t last_log_index = persistent_.log.size();
    bool log_ok = (req->last_log_term() > last_log_term) ||
                  (req->last_log_term() == last_log_term && req->last_log_index() >= last_log_index);
    bool granted = (persistent_.voted_for.empty() || persistent_.voted_for == req->candidate_id()) && log_ok;
    if (granted) {
        persistent_.voted_for = req->candidate_id();
        SavePersistentState();
        resp->set_vote_granted(true);
    } else {
        resp->set_vote_granted(false);
    }
    resp->set_term(persistent_.current_term);
    return Status::OK;
}

Status RaftNode::AppendEntries(ServerContext*, const raftkv::AppendEntriesReq* req,
                               raftkv::AppendEntriesResp* resp) {
    std::unique_lock lock(raft_mutex_);
    if (req->term() < persistent_.current_term) {
        resp->set_success(false);
        resp->set_term(persistent_.current_term);
        return Status::OK;
    }
    BecomeFollower(req->term(), req->leader_id());
    // Check log match
    if (req->prev_log_index() > persistent_.log.size() ||
        (req->prev_log_index() > 0 && persistent_.log[req->prev_log_index()-1].term() != req->prev_log_term())) {
        resp->set_success(false);
        resp->set_term(persistent_.current_term);
        return Status::OK;
    }
    // Append entries
    for (int i = 0; i < req->entries_size(); ++i) {
        const auto& entry = req->entries(i);
        if (persistent_.log.size() > req->prev_log_index() + i) {
            if (persistent_.log[req->prev_log_index()+i].term() != entry.term()) {
                persistent_.log.resize(req->prev_log_index()+i);
                persistent_.log.push_back(entry);
            }
        } else {
            persistent_.log.push_back(entry);
        }
    }
    SavePersistentState();
    if (req->leader_commit() > volatile_.commit_index) {
        volatile_.commit_index = std::min(req->leader_commit(), (uint64_t)persistent_.log.size());
        ApplyCommittedEntries();
    }
    resp->set_success(true);
    resp->set_term(persistent_.current_term);
    return Status::OK;
}

Status RaftNode::Put(ServerContext*, const raftkv::PutRequest* req,
                     raftkv::PutResponse* resp) {
    std::shared_lock lock(raft_mutex_);
    if (!is_leader_) {
        // Forward to leader? For simplicity, return leader hint.
        resp->set_success(false);
        resp->set_leader_hint(""); // In real impl, we'd know leader addr
        return Status(grpc::StatusCode::UNAVAILABLE, "not leader");
    }
    // Append to log
    std::string cmd = "PUT:" + req->key() + ":" + req->value();
    raftkv::LogEntry entry;
    entry.set_term(persistent_.current_term);
    entry.set_command(cmd);
    persistent_.log.push_back(entry);
    SavePersistentState();
    lock.unlock();
    // Replicate (will be done by heartbeat, but we can force)
    SendHeartbeats();
    // Wait for commit (simplified: spin for 100ms)
    std::this_thread::sleep_for(100ms);
    resp->set_success(true);
    return Status::OK;
}

Status RaftNode::Get(ServerContext*, const raftkv::GetRequest* req,
                     raftkv::GetResponse* resp) {
    std::shared_lock lock(kv_mutex_);
    auto it = kv_store_.find(req->key());
    if (it != kv_store_.end()) {
        resp->set_value(it->second);
        resp->set_found(true);
    } else {
        resp->set_found(false);
    }
    return Status::OK;
}

// Stubs for persistence and snapshot (minimal)
void RaftNode::SavePersistentState() {
    std::ofstream file("raft_state_" + id_ + ".bin", std::ios::binary);
    file.write((char*)&persistent_.current_term, sizeof(persistent_.current_term));
    size_t len = persistent_.voted_for.size();
    file.write((char*)&len, sizeof(len));
    file.write(persistent_.voted_for.data(), len);
    uint64_t log_size = persistent_.log.size();
    file.write((char*)&log_size, sizeof(log_size));
    for (auto& e : persistent_.log) {
        uint64_t term = e.term();
        file.write((char*)&term, sizeof(term));
        len = e.command().size();
        file.write((char*)&len, sizeof(len));
        file.write(e.command().data(), len);
    }
}

void RaftNode::LoadPersistentState() {
    std::ifstream file("raft_state_" + id_ + ".bin", std::ios::binary);
    if (!file) return;
    file.read((char*)&persistent_.current_term, sizeof(persistent_.current_term));
    size_t len;
    file.read((char*)&len, sizeof(len));
    persistent_.voted_for.resize(len);
    file.read(&persistent_.voted_for[0], len);
    uint64_t log_size;
    file.read((char*)&log_size, sizeof(log_size));
    persistent_.log.resize(log_size);
    for (auto& e : persistent_.log) {
        uint64_t term;
        file.read((char*)&term, sizeof(term));
        e.set_term(term);
        file.read((char*)&len, sizeof(len));
        std::string cmd(len, '\0');
        file.read(&cmd[0], len);
        e.set_command(cmd);
    }
}

void RaftNode::SaveSnapshot(uint64_t, uint64_t) { /* minimal */ }
bool RaftNode::LoadSnapshot() { return false; }
void RaftNode::BecomeFollower(uint64_t term, const std::string& leader_id) {
    if (term > persistent_.current_term) {
        persistent_.current_term = term;
        persistent_.voted_for = "";
        is_leader_ = false;
        SavePersistentState();
    }
    // ignore leader_id for simplicity
}
Status RaftNode::InstallSnapshot(ServerContext*, const raftkv::InstallSnapshotReq*, raftkv::InstallSnapshotResp*) {
    return Status::OK;
}
void RaftNode::ReplicateLogEntries() {}
bool RaftNode::CheckLogMatch(uint64_t, uint64_t) { return true; }
EOF