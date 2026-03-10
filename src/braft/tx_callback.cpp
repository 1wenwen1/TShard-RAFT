#include "braft/tx_callback.h"
namespace braft {
    void (*global_tx_commit_cb)(const std::string& tx_id) = nullptr;
}
