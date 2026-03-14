#include <stdio.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <stdint.h>
#include <time.h>
#include <inttypes.h>
#include <sys/stat.h>
#include "../include/logger.h"

static uint64_t get_file_size_bytes(const char *path) {
    struct stat st;
    if (stat(path, &st) == 0) return (uint64_t)st.st_size;
    return 0;
}

void append_message_to_log(Partition* p, char* message){
    if (p == NULL || message == NULL) return;

    mkdir("temp", 0755);
    mkdir("temp/order1", 0755);

    size_t len = strlen(message);
    uint64_t bytes_to_write = (uint64_t)len + 1;

    if (!p->active_initialized) {
        p->active_base_offset = p->log_offset;  
        p->active_size_bytes = 0;                
        p->active_initialized = 1;
    }

    char active_log_path[300];
    snprintf(active_log_path, sizeof(active_log_path),
             "%s/%020" PRIu64 ".log", "temp/order1", (uint64_t)p->active_base_offset);

    uint64_t current_size = get_file_size_bytes(active_log_path);

    // Roll if adding this message would exceed limit (Kafka-like)
    if (current_size + bytes_to_write > (uint64_t)MAX_SEGMENT_BYTES) {
        // Avoid infinite rolling for a single huge message
        if (!(current_size == 0 && bytes_to_write > (uint64_t)MAX_SEGMENT_BYTES)) {
            // New segment must start at the NEXT message offset (i.e., this message's offset)
            p->active_base_offset = (uint64_t)p->log_offset;
            current_size = 0;
        }
    }

    uint64_t base_offset = (uint64_t)p->active_base_offset;

    char log_file[300], index_file[300], timeindex_file[300];
    snprintf(log_file, sizeof(log_file), "%s/%020" PRIu64 ".log", "temp/order1", (uint64_t)base_offset);
    snprintf(index_file, sizeof(index_file), "%s/%020" PRIu64 ".index", "temp/order1", (uint64_t)base_offset);
    snprintf(timeindex_file, sizeof(timeindex_file), "%s/%020" PRIu64 ".timeindex", "temp/order1", (uint64_t)base_offset);

    int log_fd = open(log_file, O_WRONLY | O_APPEND | O_CREAT, 0644);
    int idx_fd = open(index_file, O_WRONLY | O_APPEND | O_CREAT, 0644);
    int time_fd = open(timeindex_file, O_WRONLY | O_APPEND | O_CREAT, 0644);

    if(log_fd < 0 || idx_fd < 0 || time_fd < 0){
        perror("open error");
        if (log_fd >= 0) close(log_fd);
        if (idx_fd >= 0) close(idx_fd);
        if (time_fd >= 0) close(time_fd);
        return;
    }

    off_t file_pos = lseek(log_fd, 0 , SEEK_END);
    if (file_pos < 0) {
        perror("lseek error");
        close(log_fd);
        close(idx_fd);
        close(time_fd);
        return;
    }

    ssize_t w1 = write(log_fd, message, len);
    ssize_t w2 = write(log_fd, "\n", 1);
    if (w1 < 0 || w2 < 0) {
        perror("write error");
        close(log_fd);
        close(idx_fd);
        close(time_fd);
        return;
    }

    dprintf(idx_fd, "%llu,%lld\n", p->log_offset, (long long)file_pos);

    time_t now = time(NULL);
    dprintf(time_fd, "%ld,%lld\n", now, (long long)file_pos);

    fsync(log_fd);
    fsync(idx_fd);
    fsync(time_fd);

    close(log_fd);
    close(idx_fd);
    close(time_fd);

    p->active_size_bytes = current_size + bytes_to_write;
    p->log_offset++;

}