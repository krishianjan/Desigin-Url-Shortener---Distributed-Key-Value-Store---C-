cmake_minimum_required(VERSION 3.14)
project(raftkv)

set(CMAKE_CXX_STANDARD 17)
set(CMAKE_CXX_STANDARD_REQUIRED ON)

# Force Homebrew paths (adjust if needed)
set(CMAKE_PREFIX_PATH "/opt/homebrew" ${CMAKE_PREFIX_PATH})

# Only find gRPC – it brings protobuf as a dependency
find_package(gRPC CONFIG REQUIRED)
find_package(Threads REQUIRED)

# Use pre-generated proto files (already in generated/)
add_executable(raft_node
    src/raft_node.cpp
    src/main.cpp
    src/persistence.cpp
    generated/raft.pb.cc
    generated/raft.grpc.pb.cc
    add_executable(raft_node src/persistence.cpp src/raft_node.cpp src/main.cpp)   
)

# Link: gRPC++ includes protobuf, gpr, etc.
target_link_libraries(raft_node
    gRPC::grpc++
    Threads::Threads
)

# Include generated headers
target_include_directories(raft_node PRIVATE generated)