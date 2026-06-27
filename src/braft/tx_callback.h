#pragma once
#include <string>
namespace braft {
    extern void (*global_tx_commit_cb)(const std::string& tx_id);
}
