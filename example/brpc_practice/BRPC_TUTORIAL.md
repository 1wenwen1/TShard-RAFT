# bRPC Tutorial

This tutorial will guide you through the basics of using [bRPC](https://brpc.apache.org/), an industrial-grade RPC framework used in high-performance systems. We will cover installation, basic concepts, and a step-by-step guide to building a simple Echo service.

## 1. Introduction

bRPC (Better RPC) is a C++ RPC framework that supports multiple protocols (baidu_std, h2, gRPC, thrift, etc.) on the same port. It is designed for high performance, low latency, and high availability.

## 2. Prerequisites

Before you begin, ensure you have the following installed:

- C++ compiler (GCC or Clang)
- CMake (2.8.10+)
- Protobuf (Google Protocol Buffers)
- gflags
- leveldb (optional, for rpcz)
- openssl (optional, for https)

## 3. Installation

You can build bRPC from source.

```bash
# Clone the repository
git clone https://github.com/apache/brpc.git
cd brpc

# Install dependencies (Ubuntu example)
sudo apt-get install -y git g++ make libssl-dev libgflags-dev libprotobuf-dev libprotoc-dev protobuf-compiler libleveldb-dev

# Build with config_brpc.sh
sh config_brpc.sh --headers=/usr/include --libs=/usr/lib
make -j4
```

Alternatively, you can use CMake:

```bash
mkdir build && cd build
cmake ..
make -j4
```

## 4. Quick Start: Echo Service

We will create a simple "Echo" service where the client sends a message and the server replies with the same message.

### Step 4.1: Define the Protocol (`echo.proto`)

First, define the request and response messages and the service interface using Protocol Buffers.

```protobuf
syntax="proto2";
package example;

option cc_generic_services = true;

message EchoRequest {
      required string message = 1;
};

message EchoResponse {
      required string message = 1;
};

service EchoService {
      rpc Echo(EchoRequest) returns (EchoResponse);
};
```

### Step 4.2: Implement the Server (`server.cpp`)

Create `server.cpp` to implement the service and start the server.

```cpp
#include <gflags/gflags.h>
#include <butil/logging.h>
#include <brpc/server.h>
#include "echo.pb.h"

DEFINE_int32(port, 8000, "TCP Port of this server");

// Implement the EchoService
namespace example {
class EchoServiceImpl : public EchoService {
public:
    EchoServiceImpl() {}
    virtual ~EchoServiceImpl() {}
    virtual void Echo(google::protobuf::RpcController* cntl_base,
                      const EchoRequest* request,
                      EchoResponse* response,
                      google::protobuf::Closure* done) {
        // This object helps you to call done->Run() in RAII style.
        brpc::ClosureGuard done_guard(done);

        brpc::Controller* cntl = static_cast<brpc::Controller*>(cntl_base);

        LOG(INFO) << "Received request[log_id=" << cntl->log_id()
                  << "] from " << cntl->remote_side()
                  << ": " << request->message();

        // Fill response.
        response->set_message(request->message());
    }
};
}  // namespace example

int main(int argc, char* argv[]) {
    // Parse gflags
    GFLAGS_NAMESPACE::ParseCommandLineFlags(&argc, &argv, true);

    // Generally you only need one Server.
    brpc::Server server;

    // Instance of your service.
    example::EchoServiceImpl echo_service_impl;

    // Add the service into server.
    if (server.AddService(&echo_service_impl,
                          brpc::SERVER_DOESNT_OWN_SERVICE) != 0) {
        LOG(ERROR) << "Fail to add service";
        return -1;
    }

    // Start the server.
    brpc::ServerOptions options;
    if (server.Start(FLAGS_port, &options) != 0) {
        LOG(ERROR) << "Fail to start EchoServer";
        return -1;
    }

    // Wait until Ctrl-C is pressed, then Stop() and Join() the server.
    server.RunUntilAskedToQuit();
    return 0;
}
```

### Step 4.3: Implement the Client (`client.cpp`)

Create `client.cpp` to send requests to the server.

```cpp
#include <gflags/gflags.h>
#include <butil/logging.h>
#include <brpc/channel.h>
#include "echo.pb.h"

DEFINE_string(server, "0.0.0.0:8000", "IP Address of server");
DEFINE_string(protocol, "baidu_std", "Protocol type");

int main(int argc, char* argv[]) {
    GFLAGS_NAMESPACE::ParseCommandLineFlags(&argc, &argv, true);

    // A Channel represents a communication line to a Server.
    brpc::Channel channel;

    // Initialize the channel
    brpc::ChannelOptions options;
    options.protocol = FLAGS_protocol;
    options.timeout_ms = 100;
    options.max_retry = 3;
    if (channel.Init(FLAGS_server.c_str(), NULL, &options) != 0) {
        LOG(ERROR) << "Fail to initialize channel";
        return -1;
    }

    // Construct a stub Service wrapping the channel
    example::EchoService_Stub stub(&channel);

    // Send a request
    example::EchoRequest request;
    example::EchoResponse response;
    brpc::Controller cntl;

    request.set_message("hello world");
    cntl.set_log_id(1);

    // Call the method
    stub.Echo(&cntl, &request, &response, NULL);

    if (!cntl.Failed()) {
        LOG(INFO) << "Received response from " << cntl.remote_side()
            << ": " << response.message()
            << " latency=" << cntl.latency_us() << "us";
    } else {
        LOG(WARNING) << cntl.ErrorText();
    }

    return 0;
}
```

### Step 4.4: Build and Run

You can use a `CMakeLists.txt` to build the project.

```cmake
cmake_minimum_required(VERSION 2.8.10)
project(echo_c++ C CXX)

find_package(Protobuf REQUIRED)
find_library(BRPC_LIB NAMES brpc REQUIRED)
find_path(BRPC_INCLUDE_PATH NAMES brpc/server.h REQUIRED)

include_directories(${BRPC_INCLUDE_PATH} ${PROTOBUF_INCLUDE_DIRS})

protobuf_generate_cpp(PROTO_SRC PROTO_HEADER echo.proto)

add_executable(echo_server server.cpp ${PROTO_SRC} ${PROTO_HEADER})
target_link_libraries(echo_server ${BRPC_LIB} ${PROTOBUF_LIBRARIES} gflags)

add_executable(echo_client client.cpp ${PROTO_SRC} ${PROTO_HEADER})
target_link_libraries(echo_client ${BRPC_LIB} ${PROTOBUF_LIBRARIES} gflags)
```

Run the server:

```bash
./echo_server
```

Run the client in another terminal:

```bash
./echo_client
```

## 5. Key Concepts

### brpc::Server

The `brpc::Server` manages resources and dispatches requests to services. You typically have one server instance per process. You can add multiple services to a single server.

### brpc::Channel

A `brpc::Channel` represents a connection (or a set of connections) to a server or a cluster. It is thread-safe and should be shared across threads.

### brpc::Controller

The `brpc::Controller` contains parameters and results for a single RPC call, such as:

- Request/Response attachments
- Timeout settings
- Error codes and text
- Latency metrics
- Connection information

### brpc::ClosureGuard

`brpc::ClosureGuard` is a RAII utility to ensure that `done->Run()` is called when the guard goes out of scope. This is crucial for sending the response back to the client.

## 6. Advanced Features

- **Built-in Services**: bRPC provides internal services for debugging. Access `http://localhost:8000/status` to see server status, or `http://localhost:8000/vars` for exposed variables (bvar).
- **Asynchronous Calls**: You can pass a callback to the stub method instead of `NULL` to handle the response asynchronously.
- **Load Balancing**: bRPC supports various load balancing algorithms (Round Robin, Random, Consistent Hashing, etc.) which can be configured in `ChannelOptions`.

For more detailed information, refer to the [official documentation](https://brpc.apache.org/docs/).
