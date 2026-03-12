#pragma once
#define MAX_PARTITIONS 8
#define MAX_MESSAGES 100   

typedef struct{
    char* messages[MAX_MESSAGES];
    int count;
    unsigned long long log_offset;

    // active segment tracking for disk log
    unsigned long long active_base_offset;
    unsigned long long active_size_bytes;
    int active_initialized;  
} Partition;

typedef struct{
    char name[64];
    Partition partitions[MAX_PARTITIONS];
    int partition_count;
    int rr_index;
} Topic;