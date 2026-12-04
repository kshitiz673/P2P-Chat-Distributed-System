#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <pthread.h>
#include <arpa/inet.h>
#include <sys/socket.h>
#include <netinet/in.h>

#define MAX_PEERS 20
#define NAME_SIZE 50
#define IP_SIZE 50
#define MESSAGE_SIZE 500
#define BUFFER_SIZE 700
#define RESOURCE_FILE "shared_resource.txt"
#define TOTAL_PEERS 4

typedef struct {
    char username[NAME_SIZE];
    char ip[IP_SIZE];
    int port;
} Peer;

typedef enum { RELEASED, WANTED, HELD } RAState;



Peer all_peers[TOTAL_PEERS] = {
    {"user1","127.0.0.1", 9001},
    {"user2","127.0.0.1", 9002},
    {"user3","127.0.0.1", 9003},
    {"user4","127.0.0.1", 9004}
};

char my_username[NAME_SIZE];
int my_port;
Peer peers[MAX_PEERS];
int peer_count = 0;

int lamport_clock = 0;
pthread_mutex_t clock_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_mutex_t peers_mutex = PTHREAD_MUTEX_INITIALIZER;

pthread_mutex_t ra_mutex = PTHREAD_MUTEX_INITIALIZER;
pthread_cond_t ra_cond = PTHREAD_COND_INITIALIZER;
RAState ra_state = RELEASED;
int request_timestamp = 0;
int expected_replies = 0;
int received_replies = 0;

Peer deferred[MAX_PEERS];
int deferred_request_ts[MAX_PEERS];
int deferred_count = 0;

int next_lamport_timestamp(void) {
    int t;
    pthread_mutex_lock(&clock_mutex);
    t = ++lamport_clock;
    pthread_mutex_unlock(&clock_mutex);
    return t;
}

void update_lamport_clock(int received) {
    pthread_mutex_lock(&clock_mutex);
    if (lamport_clock < received) lamport_clock = received;
    ++lamport_clock;
    printf("Lamport Timestamp: %d\n",lamport_clock);
    pthread_mutex_unlock(&clock_mutex);
}

int find_peer_locked(const char *username, int port) {
    int i;
    for (i = 0; i < peer_count; i++)
        if (!strcmp(peers[i].username, username) && peers[i].port == port)
            return i;
    return -1;
}

void add_peer_automatically(const char *username, const char *ip, int port) {
    int i;
    pthread_mutex_lock(&peers_mutex);
    for (i = 0; i < peer_count; i++) {
        if (!strcmp(peers[i].username, username) && peers[i].port == port) {
            snprintf(peers[i].ip, IP_SIZE, "%s", ip);
            pthread_mutex_unlock(&peers_mutex);
            return;
        }
    }
    if (peer_count < MAX_PEERS) {
        snprintf(peers[peer_count].username, NAME_SIZE, "%s", username);
        snprintf(peers[peer_count].ip, IP_SIZE, "%s", ip);
        peers[peer_count].port = port;
        peer_count++;
        printf("\n*** New peer automatically added: %s (%s:%d) ***\n", username, ip, port);
        printf("> ");
        fflush(stdout);
    }
    pthread_mutex_unlock(&peers_mutex);
}

/* Packet format: TYPE|username|port|LamportTimestamp|payload\n */
int send_packet(const char *ip, int port, const char *type, int timestamp, const char *payload) {
    int sock;
    struct sockaddr_in addr;
    char packet[BUFFER_SIZE];
    int len, sent = 0;

    sock = socket(AF_INET, SOCK_STREAM, 0);
    if (sock < 0) return -1;

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_port = htons(port);
    if (inet_pton(AF_INET, ip, &addr.sin_addr) <= 0 || connect(sock, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        close(sock);
        return -1;
    }

    len = snprintf(packet, sizeof(packet), "%s|%s|%d|%d|%s\n", type, my_username, my_port, timestamp, payload ? payload : "");
    if (len < 0 || len >= (int)sizeof(packet)) {
        close(sock);
        return -1;
    }

    while (sent < len) {
        int n = (int)send(sock, packet + sent, (size_t)(len - sent), 0);
        if (n <= 0) {
            close(sock);
            return -1;
        }
        sent += n;
    }
    shutdown(sock, SHUT_RDWR);
    close(sock);
    return 0;
}

int send_to_peer(const Peer *p, const char *type, int timestamp, const char *payload) {
    return send_packet(p->ip, p->port, type, timestamp, payload);
}

int receive_line(int sock, char *buffer, int size) {
    int i = 0, n;
    char ch;
    while (i < size - 1) {
        n = (int)recv(sock, &ch, 1, 0);
        if (n <= 0) {
            if (i == 0) return n;
            break;
        }
        if (ch == '\n') break;
        if (ch != '\r') buffer[i++] = ch;
    }
    buffer[i] = '\0';
    return i;
}

int priority_before(int t1, const char *name1, int port1, int t2, const char *name2, int port2) {
    if (t1 != t2) return t1 < t2;
    if (strcmp(name1, name2) != 0) return strcmp(name1, name2) < 0;
    return port1 < port2;
}

void reply_to_request(const char *ip, int port, int req_timestamp) {
    char payload[32];
    int t = next_lamport_timestamp();
    snprintf(payload, sizeof(payload), "%d", req_timestamp);
    if (send_packet(ip, port, "REPLY", t, payload) < 0)
        fprintf(stderr, "\nCould not send RA reply to %s:%d\n", ip, port);
}

void handle_packet(char *buffer, const char *client_ip) {
    char *type, *username, *port_s, *timestamp_s, *payload;
    int ts, port;
    Peer sender;

    type = strtok(buffer, "|");
    username = strtok(NULL, "|");
    port_s = strtok(NULL, "|");
    timestamp_s = strtok(NULL, "|");
    payload = strtok(NULL, "");
    if (!type || !username || !port_s || !timestamp_s) return;

    port = atoi(port_s);
    ts = atoi(timestamp_s);
    if (payload == NULL) payload = "";
    update_lamport_clock(ts);

    add_peer_automatically(username, client_ip, port);
    snprintf(sender.username, sizeof(sender.username), "%s", username);
    snprintf(sender.ip, sizeof(sender.ip), "%s", client_ip);
    sender.port = port;

    if (!strcmp(type, "CHAT")) {
        printf("\n[%s] %s\n> ", username, payload);
        fflush(stdout);
    } else if (!strcmp(type, "REQUEST")) {
        int defer = 0;
        pthread_mutex_lock(&ra_mutex);
        if (ra_state == HELD || (ra_state == WANTED && priority_before(request_timestamp, my_username, my_port, ts, username, port))) {
            int i, exists = 0;
            for (i = 0; i < deferred_count; i++)
                if (deferred[i].port == port && !strcmp(deferred[i].username, username)) exists = 1;
            if (!exists && deferred_count < MAX_PEERS) {
                deferred[deferred_count] = sender;
                deferred_request_ts[deferred_count] = ts;
                deferred_count++;
            }
            defer = 1;
        }
        pthread_mutex_unlock(&ra_mutex);

        if (!defer) reply_to_request(client_ip, port, ts);
    } else if (!strcmp(type, "REPLY")) {
        int replied_to = atoi(payload);
        pthread_mutex_lock(&ra_mutex);
        if (ra_state == WANTED && replied_to == request_timestamp) {
            received_replies++;
            if (received_replies >= expected_replies)
                pthread_cond_signal(&ra_cond);
        }
        pthread_mutex_unlock(&ra_mutex);
    }
}

void *client_handler(void *arg) {
    int sock = *(int *)arg, n;
    char buffer[BUFFER_SIZE];
    struct sockaddr_in addr;
    socklen_t len = sizeof(addr);
    char ip[IP_SIZE] = "unknown";

    free(arg);
    if (getpeername(sock, (struct sockaddr *)&addr, &len) == 0)
        inet_ntop(AF_INET, &addr.sin_addr, ip, sizeof(ip));

    while ((n = receive_line(sock, buffer, sizeof(buffer))) > 0)
        handle_packet(buffer, ip);

    close(sock);
    return NULL;
}

void *receive_messages(void *arg) {
    int server_fd, opt = 1;
    struct sockaddr_in addr, client;
    socklen_t client_len;
    (void)arg;

    server_fd = socket(AF_INET, SOCK_STREAM, 0);
    if (server_fd < 0) { perror("socket"); return NULL; }
    setsockopt(server_fd, SOL_SOCKET, SO_REUSEADDR, &opt, sizeof(opt));

    memset(&addr, 0, sizeof(addr));
    addr.sin_family = AF_INET;
    addr.sin_addr.s_addr = INADDR_ANY;
    addr.sin_port = htons(my_port);

    if (bind(server_fd, (struct sockaddr *)&addr, sizeof(addr)) < 0) {
        perror("bind");
        close(server_fd);
        return NULL;
    }
    if (listen(server_fd, 20) < 0) {
        perror("listen");
        close(server_fd);
        return NULL;
    }

    printf("\nReceiver started on port %d\n", my_port);
    while (1) {
        int *sock;
        pthread_t thread;
        client_len = sizeof(client);
        int new_socket = accept(server_fd, (struct sockaddr *)&client, &client_len);
        if (new_socket < 0) continue;
        sock = malloc(sizeof(int));
        if (!sock) { close(new_socket); continue; }
        *sock = new_socket;
        if (pthread_create(&thread, NULL, client_handler, sock) == 0)
            pthread_detach(thread);
        else { free(sock); close(new_socket); }
    }
    return NULL;
}

void add_peer(void) {
    Peer p;
    int t = next_lamport_timestamp();

    printf("\nEnter peer username: ");
    scanf("%49s", p.username);
    printf("Enter peer IP address: ");
    scanf("%49s", p.ip);
    printf("Enter peer port: ");
    scanf("%d", &p.port);

    if (p.port < 1 || p.port > 65535) {
        printf("Invalid port.\n");
        return;
    }

    pthread_mutex_lock(&peers_mutex);
    if (find_peer_locked(p.username, p.port) >= 0) {
        pthread_mutex_unlock(&peers_mutex);
        printf("Peer already exists.\n");
        return;
    }
    if (peer_count >= MAX_PEERS) {
        pthread_mutex_unlock(&peers_mutex);
        printf("Peer list is full.\n");
        return;
    }
    peers[peer_count++] = p;
    pthread_mutex_unlock(&peers_mutex);
    printf("Peer added. Lamport timestamp: %d\n", t);
}

void show_peers(void) {
    int i, t = next_lamport_timestamp();
    pthread_mutex_lock(&peers_mutex);
    printf("\n--- Saved peers ---\n");
    if (peer_count == 0) printf("No peers added.\n");
    for (i = 0; i < peer_count; i++)
        printf("%d. %s  %s:%d\n", i + 1, peers[i].username, peers[i].ip, peers[i].port);
    pthread_mutex_unlock(&peers_mutex);
    printf("Show peers | Lamport timestamp: %d\n", t);
}

void send_chat(void) {
    int choice, t;
    char message[MESSAGE_SIZE];
    Peer target;

    show_peers();
    pthread_mutex_lock(&peers_mutex);
    if (peer_count == 0) {
        pthread_mutex_unlock(&peers_mutex);
        return;
    }
    printf("Select peer: ");
    if (scanf("%d", &choice) != 1) {
        while (getchar() != '\n');
        pthread_mutex_unlock(&peers_mutex);
        return;
    }
    getchar();
    if (choice < 1 || choice > peer_count) {
        pthread_mutex_unlock(&peers_mutex);
        printf("Invalid choice.\n");
        return;
    }
    target = peers[choice - 1];
    pthread_mutex_unlock(&peers_mutex);
    printf("\nChat started with %s.\n", target.username);
    printf("Type /exit to stop sending messages.\n");

    while(1){
    printf("Enter message: ");
    if (!fgets(message, sizeof(message), stdin)) break;
    message[strcspn(message, "\n")] = '\0';
    if (strcmp(message, "/exit") == 0) {
            printf("Chat ended.\n");
            break;
        }

       
    if (strlen(message) == 0)
        continue;

    t = next_lamport_timestamp();
    if (send_to_peer(&target, "CHAT", t, message) < 0)
        perror("Message send failed");
    else
        printf("Message sent (Lamport timestamp %d).\n", t);
    }
}

/* Ricart-Agrawala: request permission from every configured peer. */
int request_critical_section(void) {
    Peer snapshot[MAX_PEERS];
    int count, i, t;
    char payload[32];

    pthread_mutex_lock(&peers_mutex);
    count = peer_count;
    for (i = 0; i < count; i++) snapshot[i] = peers[i];
    pthread_mutex_unlock(&peers_mutex);

    pthread_mutex_lock(&ra_mutex);
    ra_state = WANTED;
    request_timestamp = next_lamport_timestamp();
    t = request_timestamp;
    expected_replies = count;
    received_replies = 0;
    pthread_mutex_unlock(&ra_mutex);

    snprintf(payload, sizeof(payload), "%d", t);
    for (i = 0; i < count; i++) {
        if (send_to_peer(&snapshot[i], "REQUEST", t, payload) < 0)
            fprintf(stderr, "Warning: REQUEST to %s (%s:%d) failed.\n", snapshot[i].username, snapshot[i].ip, snapshot[i].port);
    }

    pthread_mutex_lock(&ra_mutex);
    while (received_replies < expected_replies)
        pthread_cond_wait(&ra_cond, &ra_mutex);
    ra_state = HELD;
    pthread_mutex_unlock(&ra_mutex);

    printf("\nAll %d REPLY messages received. Entering critical section.\n", count);
    return 0;
}

void release_critical_section(void) {
    Peer pending[MAX_PEERS];
    int pending_ts[MAX_PEERS];
    int count, i;

    pthread_mutex_lock(&ra_mutex);
    ra_state = RELEASED;
    count = deferred_count;
    for (i = 0; i < count; i++) {
        pending[i] = deferred[i];
        pending_ts[i] = deferred_request_ts[i];
    }
    deferred_count = 0;
    pthread_mutex_unlock(&ra_mutex);

    for (i = 0; i < count; i++)
        reply_to_request(pending[i].ip, pending[i].port, pending_ts[i]);

    printf("Critical section released. Deferred replies sent: %d\n", count);
}

void access_shared_resource(void) {
    char text[MESSAGE_SIZE];
    FILE *file;

    request_critical_section();
    printf("Enter text to append to %s: ", RESOURCE_FILE);
    if (!fgets(text, sizeof(text), stdin)) {
        release_critical_section();
        return;
    }
    text[strcspn(text, "\n")] = '\0';

    file = fopen(RESOURCE_FILE, "a");
    if (!file) {
        perror("Cannot open shared resource");
        release_critical_section();
        return;
    }
    fprintf(file, "%s (port %d): %s\n", my_username, my_port, text);
    fclose(file);
    printf("Written to %s.\n", RESOURCE_FILE);

    release_critical_section();
}

void show_lamport_clock(void)
{
    pthread_mutex_lock(&clock_mutex);

    printf("\nCurrent Lamport Clock: %d\n", lamport_clock);

    pthread_mutex_unlock(&clock_mutex);
}

void initialize_peers(void)
{
    int i;

    peer_count = 0;

    pthread_mutex_lock(&peers_mutex);

    for (i = 0; i < TOTAL_PEERS; i++)
    {
        /* Skip the current user */
        if (strcmp(all_peers[i].username, my_username) == 0 &&
            all_peers[i].port == my_port)
        {
            continue;
        }

        /* Add all other peers */
        peers[peer_count] = all_peers[i];
        peer_count++;
    }

    pthread_mutex_unlock(&peers_mutex);

    printf("\nPeer list initialized successfully!\n");
    printf("Total peers added: %d\n", peer_count);
}

int main(void) {
    pthread_t receiver_thread;
    int choice;

    printf("====================================\n");
    printf("     P2P CHAT + LAMPORT + RA\n");
    printf("====================================\n");
    printf("Enter your username: ");
    if (scanf("%49s", my_username) != 1) return 1;
    printf("Enter your port: ");
    if (scanf("%d", &my_port) != 1 || my_port < 1 || my_port > 65535) {
        printf("Invalid port.\n");
        return 1;
    }

    if (pthread_create(&receiver_thread, NULL, receive_messages, NULL) != 0) {
        perror("pthread_create");
        return 1;
    }
    pthread_detach(receiver_thread);

    sleep(1);
    
     
    initialize_peers();
    
    sleep(1);

    while (1) {
        printf("\n\n========== MENU ==========\n");
        printf("1. Add peer\n");
        printf("2. Show peers\n");
        printf("3. Send message\n");
        printf("4. Access shared resource (Ricart-Agrawala)\n");
        printf("5. Show Lamport Clock\n");
        printf("6. Exit\n");
        printf("Enter choice: ");

        if (scanf("%d", &choice) != 1) {
            while (getchar() != '\n');
            printf("Invalid choice.\n");
            continue;
        }
        getchar();
       
        switch (choice) {
            case 1: add_peer(); break;
            case 2: show_peers(); break;
            case 3: send_chat(); break;
            case 4: access_shared_resource(); break;
            case 5: show_lamport_clock(); break;
            case 6: printf("Exiting...\n"); exit(0);
            default: printf("Invalid choice.\n");
        }
    }
    return 0;
}
