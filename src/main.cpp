cat > src/main.cpp << 'EOF'
#include "raft_node.h"
#include <iostream>
#include <vector>
#include <sstream>

int main(int argc, char** argv) {
    if (argc != 4) {
        std::cerr << "Usage: ./raft_node <node_id> <bind_address> <peer1,peer2,...>\n";
        return 1;
    }
    std::string id = argv[1];
    std::string addr = argv[2];
    std::vector<std::string> peers;
    std::stringstream ss(argv[3]);
    std::string peer;
    while (std::getline(ss, peer, ',')) peers.push_back(peer);

    RaftNode node(id, addr, peers);
    node.Start();
    std::cin.get();
    node.Stop();
    return 0;
}
EOF



