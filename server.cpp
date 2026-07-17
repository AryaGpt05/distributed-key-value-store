#include <iostream>
#include <string>
#include <unordered_map>
#include <sstream>
#include <vector>
#include <cstring>
#include <winsock2.h>
#include <ws2tcpip.h>
#include <thread>
#include <mutex>

using namespace std;

unordered_map<string, string> database;
mutex db_mutex;

vector<SOCKET> replicas;
mutex replicas_mutex;

bool is_master = true;

vector<string> parse_command(const string& cmd) {
    vector<string> tokens;
    stringstream ss(cmd);
    string token;
    while (ss >> token) {
        tokens.push_back(token);
    }
    return tokens;
}

void replicate_to_all(const string& command) {
    lock_guard<mutex> lock(replicas_mutex);
    string payload = command + "\n";
    for (auto it = replicas.begin(); it != replicas.end();) {
        int bytes_sent = send(*it, payload.c_str(), payload.length(), 0);
        if (bytes_sent == SOCKET_ERROR) {
            closesocket(*it);
            it = replicas.erase(it);
        } else {
            ++it;
        }
    }
}

void handle_client(SOCKET client_socket) {
    char buffer[1024] = {0};
    
    while (true) {
        memset(buffer, 0, sizeof(buffer)); 
        int bytes_received = recv(client_socket, buffer, 1024, 0);
        
        if (bytes_received <= 0) {
            break; 
        }

        string client_msg(buffer);
        while (!client_msg.empty() && (client_msg.back() == '\n' || client_msg.back() == '\r')) {
            client_msg.pop_back();
        }

        if (client_msg.empty()) continue;

        vector<string> tokens = parse_command(client_msg);
        string response = "";

        if (tokens.empty()) {
            response = "ERR: Empty command\n";
        } 
        else if (tokens[0] == "REPLICA_REGISTER") {
            {
                lock_guard<mutex> lock(replicas_mutex);
                replicas.push_back(client_socket);
            }
            return; 
        }
        else if (tokens[0] == "SET") {
            if (!is_master) {
                response = "ERR: Read-only replica\n";
            } else if (tokens.size() < 3) {
                response = "ERR: Usage: SET <key> <value>\n";
            } else {
                string key = tokens[1];
                string val = tokens[2];
                for (size_t i = 3; i < tokens.size(); ++i) {
                    val += " " + tokens[i];
                }
                
                {
                    lock_guard<mutex> lock(db_mutex);
                    database[key] = val;
                }
                replicate_to_all(client_msg);
                response = "OK\n";
            }
        } 
        else if (tokens[0] == "GET") {
            if (tokens.size() != 2) {
                response = "ERR: Usage: GET <key>\n";
            } else {
                string key = tokens[1];
                lock_guard<mutex> lock(db_mutex);
                if (database.count(key)) {
                    response = database[key] + "\n";
                } else {
                    response = "ERR: Key not found\n";
                }
            }
        } 
        else if (tokens[0] == "EXIT") {
            response = "Goodbye!\n";
            send(client_socket, response.c_str(), response.length(), 0);
            break;
        } 
        else {
            response = "ERR: Unknown command\n";
        }

        send(client_socket, response.c_str(), response.length(), 0);
    }

    closesocket(client_socket);
}

void connect_to_master(const string& master_ip, int master_port) {
    SOCKET master_socket = socket(AF_INET, SOCK_STREAM, 0);
    if (master_socket == INVALID_SOCKET) {
        cerr << "Replica failed to create replication socket!\n";
        return;
    }

    sockaddr_in master_addr;
    master_addr.sin_family = AF_INET;
    master_addr.sin_port = htons(master_port);
    inet_pton(AF_INET, master_ip.c_str(), &master_addr.sin_addr);

    if (connect(master_socket, (struct sockaddr*)&master_addr, sizeof(master_addr)) == SOCKET_ERROR) {
        cerr << "Replica failed to connect to Master!\n";
        closesocket(master_socket);
        return;
    }

    string reg = "REPLICA_REGISTER\n";
    send(master_socket, reg.c_str(), reg.length(), 0);

    char buffer[1024] = {0};
    while (true) {
        memset(buffer, 0, sizeof(buffer));
        int bytes = recv(master_socket, buffer, 1024, 0);
        if (bytes <= 0) {
            cerr << "Lost connection to Master!\n";
            break;
        }

        string cmd(buffer);
        while (!cmd.empty() && (cmd.back() == '\n' || cmd.back() == '\r')) {
            cmd.pop_back();
        }

        vector<string> tokens = parse_command(cmd);
        if (!tokens.empty() && tokens[0] == "SET" && tokens.size() >= 3) {
            string key = tokens[1];
            string val = tokens[2];
            for (size_t i = 3; i < tokens.size(); ++i) {
                val += " " + tokens[i];
            }
            lock_guard<mutex> lock(db_mutex);
            database[key] = val;
        }
    }

    closesocket(master_socket);
}

int main(int argc, char* argv[]) {
    int port = 8080;
    string master_ip = "";
    int master_port = 0;

    if (argc >= 2) {
        string mode = argv[1];
        if (mode == "--replica") {
            is_master = false;
            port = 8081; 
            if (argc >= 4) {
                master_ip = argv[2];
                master_port = stoi(argv[3]);
            } else {
                cerr << "Usage: " << argv[0] << " --replica <master_ip> <master_port>\n";
                return 1;
            }
        }
    }

    WSADATA wsaData;
    if (WSAStartup(MAKEWORD(2, 2), &wsaData) != 0) {
        cerr << "WSAStartup failed!\n";
        return 1;
    }

    if (!is_master) {
        thread sync_thread(connect_to_master, master_ip, master_port);
        sync_thread.detach();
    }

    SOCKET server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd == INVALID_SOCKET) {
        cerr << "Failed to create socket!\n";
        WSACleanup();
        return 1;
    }

    char opt = 1;
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    sockaddr_in address;
    address.sin_family = AF_INET;
    address.sin_addr.s_addr = INADDR_ANY; 
    address.sin_port = htons(port);       

    if (bind(server_fd, (struct sockaddr*)&address, sizeof(address)) == SOCKET_ERROR) {
        cerr << "Bind failed!\n";
        closesocket(server_fd);
        WSACleanup();
        return 1;
    }

    if (listen(server_fd, 10) == SOCKET_ERROR) {
        cerr << "Listen failed!\n";
        closesocket(server_fd);
        WSACleanup();
        return 1;
    }

    if (is_master) {
        cout << "Master server listening on port " << port << "...\n";
    } else {
        cout << "Replica server listening on port " << port << "...\n";
    }

    while (true) {
        int addrlen = sizeof(address);
        SOCKET client_socket = accept(server_fd, (struct sockaddr*)&address, &addrlen);
        if (client_socket == INVALID_SOCKET) {
            cerr << "Failed to accept connection!\n";
            continue;
        }

        thread t(handle_client, client_socket);
        t.detach();
    }

    closesocket(server_fd);
    WSACleanup();
    return 0;
}