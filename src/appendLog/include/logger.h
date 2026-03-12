#pragma once
#include "../../partitioning/include/topic.h"

#define MAX_SEGMENT_BYTES (1024 * 1024) 

void append_message_to_log(Partition* p, char* message);