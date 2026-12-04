# P2P Chat Application using Distributed Systems

## Overview

This project implements a Peer-to-Peer (P2P) Chat Application in C using TCP socket programming and distributed systems concepts.

The application allows multiple peers to communicate with each other, exchange messages, maintain Lamport Logical Clocks, and coordinate access to a shared resource using the Ricart–Agrawala distributed mutual exclusion algorithm.

Each peer operates as an independent process and communicates with other peers over TCP connections.

## Features

- **Peer-to-Peer Communication:** Enables direct communication between peers using TCP sockets.
- **Automatic Peer Initialization:** Initializes a predefined list of four peers and automatically adds newly discovered peers.
- **Messaging System:** Allows users to send messages to selected peers.
- **Lamport Logical Clock:** Maintains logical timestamps to establish event ordering in the distributed system.
- **Distributed Mutual Exclusion:** Implements the Ricart–Agrawala algorithm to coordinate access to a shared resource.
- **Deferred Replies:** Delays permission replies when a peer has higher priority for accessing the critical section.
- **Shared Resource Access:** Allows peers to append data to a common resource file while coordinating access.
- **Multithreading:** Uses POSIX threads to handle incoming connections concurrently.

## Technologies Used

- Programming Language: C
- TCP Socket Programming
- POSIX Threads (Pthreads)
- Lamport Logical Clocks
- Ricart–Agrawala Algorithm
- Linux / Ubuntu

## Project Structure

```text
P2P-Chat-Distributed-System/
│
├── p2p.c
├── shared_resource.txt
└── README.md
```

## Compilation

Compile the program using GCC:

```bash
gcc p2p.c -o p2p -pthread
```

## Execution

Run the program in separate terminal windows for different peers:

```bash
./p2p
```

Each peer should enter a unique username and port number.

### Example Configuration

| Peer | Username | Port |
|---|---|---|
| Peer 1 | user1 | 9001 |
| Peer 2 | user2 | 9002 |
| Peer 3 | user3 | 9003 |
| Peer 4 | user4 | 9004 |

For the predefined localhost configuration, run all four peers on the same machine using different terminal windows.

For communication across different machines, configure the peer IP addresses and ports appropriately in the source code.

## Application Menu

The application provides the following options:

1. Add Peer
2. Show Peers
3. Send Message
4. Access Shared Resource (Ricart–Agrawala)
5. Show Lamport Clock
6. Exit

## Distributed Systems Concepts

### 1. Lamport Logical Clock

Lamport Logical Clocks are used to maintain the logical ordering of events in a distributed system.

The clock is incremented for local events and updated when messages are received from other peers.

### 2. Ricart–Agrawala Algorithm

The Ricart–Agrawala algorithm is implemented to achieve distributed mutual exclusion.

When a peer wants to access the critical section:

1. It broadcasts a REQUEST message to all configured peers.
2. Other peers process the request based on their current state and request priority.
3. Peers send REPLY messages immediately or defer them.
4. The requesting peer enters the critical section after receiving all expected replies.
5. After completing its operation, it releases the critical section and sends deferred replies.

### 3. TCP Communication

TCP sockets are used for reliable communication between peers. Each peer runs a receiver thread to handle incoming connections and messages.

## Learning Outcomes

- Understanding peer-to-peer communication.
- Implementing TCP client-server communication in C.
- Understanding logical clocks in distributed systems.
- Implementing distributed mutual exclusion.
- Working with multithreading and synchronization.
- Understanding coordination between distributed processes.

## Author

Developed as a Distributed Systems project using C programming and networking concepts.
