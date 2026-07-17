# Distributed Key-Value Store with Master-Replica Replication

A high-performance, multi-threaded, in-memory key-value database built from scratch in C++17 using native Windows Socket API (Winsock2). This project implements a Primary-Replica (Master-Slave) replication architecture, allowing seamless data synchronization across a local cluster while maintaining strict concurrency guarantees.

---

## 🚀 Key Features

*   **Low-Level Socket Programming:** Implements custom TCP communication from scratch utilizing native WinSock2 library bindings.
*   **Thread-per-Connection Concurrency:** Dynamically handles multiple incoming client connections using isolated `std::thread` workers.
*   **Thread-Safe Memory Engine:** Mitigates race conditions and ensures memory safety for the underlying `std::unordered_map` through fine-grained mutual exclusion utilizing `std::mutex` and `std::lock_guard` (RAII).
*   **Active Master-Replica Replication:** Features a replication engine where the Master node propagates state changes (`SET` commands) to connected replicas in real-time over persistent TCP streams.
*   **Read-Only Replica Enforcement:** Replicas process read-only queries (`GET`) and strictly reject direct client modification requests with specialized error handlers.

---

## 🛠️ System Architecture

```text
                  +-------------------+
                  |   Client Writes   |
                  +---------+---------+
                            | (SET)
                            v
                  +-------------------+
                  |   Master Node     | (Port: 8080)
                  |  [Write & Read]   |
                  +----+----------+---+
                       |          |
      (Replication Stream)        | (Local DB Update)
                       |          v
                       |   +--------------+
                       |   | database map |
                       |   +--------------+
                       v
            +--------------------+
            |    Replica Node    | (Port: 8081)
            |    [Read Only]     |
            +----------+---------+
                       |
                       v
               +---------------+
               | database map  |
               +---------------+
