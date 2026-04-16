#!/bin/bash
./raft_node node1 0.0.0.0:50051 node2:50052,node3:50053 &
./raft_node node2 0.0.0.0:50052 node1:50051,node3:50053 &
./raft_node node3 0.0.0.0:50053 node1:50051,node2:50052 &
wait