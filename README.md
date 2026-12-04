# mini_rpc

```txt
基于 mini_muduo 实现的第一版 C++ RPC。
构建前，请将 mini_rpc 和 mini_muduo 克隆到同一父目录下，并确保 mini_muduo 的本地目录名为 mini_muduo。
```

## Scope

- 服务端注册 service 和 method。
- 客户端通过 service、method 和字符串 payload 发起异步调用。
- 服务端返回成功 payload 或失败 errorMessage。
- 支持客户端轮询和本地文件手动重载

本版本不包含：

- 复杂参数与复杂序列化；
- 服务发现、、注册中心；

## Build and run

```bash
cmake -S . -B build
cmake --build build

./build/rpc_echo_example
```

rpc_echo_example 会在同一进程中启动 Echo 服务端和客户端，输出响应 payload 后优雅退出。

***

rpc_echo_server_example 会启动Echo服务端，其可以通过后接端口来指定端口号或不输入等待系统自动分配。server中包含三个方法，分别为echo、async_echo 和 async_echo_2。在server启动后会打印ip和端口。在调用rpc_echo_client_example时需在后面指定server的ip和端口。client在执行完后自动退出，但server会常驻。

```bash
./build/rpc_echo_server_example 
server: 127.0.0.1:41545            
pid: 308728
```

```txt
第一个终端
实际运行时会显示当前状态下的ip和端口 
```

<br>

```bash
./build/rpc_echo_client_example 127.0.0.1 41545
```

```txt
第二个终端
实际运行时要用服务端打印的端口
```

<br>

`指定端口`

```bash
./build/rpc_echo_server_example 1122
server: 127.0.0.1:1122
pid: 311062
```

```txt
第一个终端 
```

<br>

```bash
./build/rpc_echo_client_example 127.0.0.1 1122
```

```txt
第二个终端
```


***

### 集群测试

#### 集群客户端测试

```txt
目前 `cluster`采用轮询为 `request` 分配对应的 `server` 去调用
```

```bash
# 分别在两个终端启动server
# 终端 1
./build/rpc_echo_server_example 9001 --log-requests

#终端 2
./build/rpc_echo_server_example 9002 --log-requests
```

```bash
#终端 3：运行集群客户端
./build/rpc_cluster_client_example 127.0.0.1 9001 127.0.0.1 9002
```

```bash
# 终端 1
port=9001 received=1
port=9001 received=3

# 终端 2
port=9002 received=2
port=9002 received=4
```

#### 集群文件重加载节点测试
```txt
目前 cluster 采用轮询为 request 分配对应的 server 去调用。从仓库根目录运行以下命令。客户端初始只连接 A（127.0.0.1:9001）。收到 R1 的回复后，它重载 examples/endpoints.txt，其中只列出 B（127.0.0.1:9002）。B 上线后，同一个客户端向 B 发送 R2
```

```bash
# 分别在两个终端启动server
# 终端 1
./build/rpc_echo_server_example 9001 --log-requests

#终端 2
./build/rpc_echo_server_example 9002 --log-requests
```
```bash
#终端 3：运行集群客户端
./build/rpc_cluster_file_reload_example 127.0.0.1 9001 ./examples/endpoints.txt
```
```bash
# 终端 1
port=9001 received=1

# 终端 2
port=9002 received=2
```
## 基本用法

### 服务端

``` C++
// 为server设置工作线程数
// setWorkerThreadNum只能在首次 start() 前、base loop 中设置一次，数量必须大于零。stop() 不在 base loop 等待业务任务
// 停止完成回调会等 TCP 停止、线程池已接收的任务执行完并退出后触发。这里等待的是 handler 任务返回，不包含 handler 自行安排的外部异步工作
// 当注册了异步方法且设置了工作线程后，服务端的异步处理模块都会将其交给工作线程池处理。未配置业务线程池时，异步 handler 在连接所属的 IO loop 执行
// 已经完成的请求不会再收到失败回调，允许重发的请求还会按重发配置处理断线
RpcServer server(&loop, serverFd);
server.setWorkerThreadNum(4);

```

<br>

``` C++
// 设置业务线程池的最大排队任务数，必须大于零
// 默认不限制，只统计排队任务；在 setWorkerThreadNum() 之后、首次 start() 前由 base loop 设置；
// 队列满返回 RESOURCE_EXHAUSTED 和 "task queue full";
RpcServer server(&loop, serverFd);
server.setWorkerThreadNum(1);
server.setMaxWorkerQueue(1);

```

<br>

``` C++
// 设置消息收发的最大字节数(整个rpc消息的所有字节数,不包括LengthHeaderCodec 附加的 4 字节长度头),可配置长度[1, 64MiB]
// 如果配置得小到连这个失败响应也放不下，服务端会关闭连接。
// 未调用 setMaxMessageSize() 时，生效上限为 LengthHeaderCodec::kMaxMessageSize，即 64 MiB。
// 当收到大于指定长度的消息时断开连接
// 当发送大于指定长度的消息时返回"rpc message too large"
// start() 前、base EventLoop 线程调用
setMaxMessageSize(size_t);
```

<br>

``` C++
// 两者默认不限制，只能在 server.start() 前、RpcServer base EventLoop 线程调用；
// 达到任一上限时，服务端返回失败响应："server request limit reached"
// 只统计已登记 cancellation token 的异步请求；正常 reply、收到 RpcCancel、连接关闭都会释放名额。

// 全局活动异步请求上限；
setMaxActiveRequests(size_t)： 
// 单条 TCP 连接的活动异步请求上限；
setMaxActiveRequestsPerConnection(size_t)：
```

<br>

``` C++
// 注册异步回调函数
// 异步回调函数签名 void(const std::string &, RpcCancellationToken, RpcReply) 
// RpcReply = std::function<void(RpcResult)>;
// 异步 handler 可以稍后调用 reply；若一直不调用，客户端请求将继续等待，直到超时或连接关闭。客户端超时会通知服务端取消，但 handler 是否提前结束由 handler 自己根据 token.isCanceled() 决定
// 客户端发送取消帧后 server 只取消活动异步请求；handler 可用 token.isCanceled() 查询；服务端将异步请求标记为已取消后，后续调用 reply 不发送响应。
RpcServer server(&loop, serverFd);

bool registered = server.registerAsyncMethod(
      "service", "method",
      [](const std::string &payload, RpcCancellationToken cancellation, RpcServer::RpcReply reply) {
        ...
      });

server.start();
```

<br>

``` C++
RpcServer server(&loop, serverFd);

bool registered = server.registerMethod(
    "EchoService", "Echo",
    [](const std::string& payload) -> RpcServer::RpcResult {
      return {ResponseResult::kSuccess, payload, ""};
    });

server.start();
```

<br>

``` C++
RpcServer server(&loop, serverFd);
// registerMethod、registerAsyncMethod 和 unregisterMethod
// 只能在 server.start() 前、RpcServer 的 base EventLoop 线程调用。

bool unregistered =
    server.unregisterMethod("EchoService", "Echo");
```

<br>

### 客户端

``` C++
// 设置消息收发的最大字节数(整个rpc消息的所有字节数,不包括LengthHeaderCodec 附加的 4 字节长度头),可配置长度[1, 64MiB]。
// 未调用 setMaxMessageSize() 时，生效上限为 LengthHeaderCodec::kMaxMessageSize，即 64 MiB。
// 当收到大于指定长度的消息时客户端关闭连接，随后按请求的重发配置处理
// 当发送大于指定长度的消息时调用回调函数并附上报错信息："rpc message too large"
// 首次 connect() 前、所属 EventLoop 线程调用
setMaxMessageSize(size_t);
```

<br>

```txt
 重连后自动重发请求
 Tcp的自动重连和RpcClient的重连后自动重发请求是两独立的开关, 默认只有一次重发机会
 响应超时是指一个请求发送至server端后指定时常内没收到响应则超时，等待重连超时是指连接在非客户端主动断开后指定时常内没重新连接则超时。
 意外断线后取消原响应定时器，开始等待重连；重发时重新计算响应超时，同时受最初总截止时间约束，按较早的有效期限结束请求。单次 TCP 重连失败不重置等待期限。
 响应超时："rpc request timeout"。等待重连超时："rpc reconnect timeout"。
 默认是tcp不自动重连且重连后不会重发Rpc请求，默认重连时常为1s。若需开启重连后自动重发要开启Tcp的自动重连，且在call时配置重连后自动重发并配置重连超时时间；
 还可使用全局配置setAllowReconnect和setDefaultReconnectTimeout但必须在首次 connect() 前、client 所属 EventLoop 线程中。
 可以使用call中特别指定当前call是否之开启重连后自动重发和重连超时时常。
 四／五参数 call() 使用默认重发配置, 带 bool 的版本覆盖本次开关。
 reconnectTimeout 省略或传 0 表示使用默认等待时长，不是无限等待。
 setDefaultResendLimit() 只能在首次 connect() 前、客户端所属 EventLoop 线程调用。
 实际重发或一轮等待重连超时，各消耗一次机会；等待超时后仍有机会就继续等待，耗尽才回调 "rpc reconnect timeout"
 提供了重发次数的配置，可以通过setDefaultResendLimit和在call中去指定对应的从发次数，按就近原则去获取重发次数。
 在call中指定resendLimit为0，将关闭重连后重发。
 重发可能会重复执行业务，服务端目前不提供去重保证
```

``` C++
    // 通过call配置自动重发，重连后重发次数为默认的1次，开启重连后重发，重发超时时间为1s
    RpcClient client(&loop, serverAddr);
    client.enableRetry();
    client.call(
        "Service", "Method", "Payload",
        [&](const RpcResponse &response) {
            ...
        },
    std::chrono::milliseconds(1000), true,
    std::chrono::milliseconds(1000));


    // 通过全局配置自动重发，重连后重发次数为默认的1次，开启重连后重发，重发超时时间为1s
    RpcClient client(&loop, serverAddr);
    client.enableRetry();
    client.setAllowReconnect(true);
    client.setDefaultReconnectTimeout(std::chrono::milliseconds(1000));
    client.call(
        "Service", "Method", "Payload",
        [&](const RpcResponse &response) {
            ...
        });

    // 通过call配置自动重发，默认次数为 5，本次指定 2，使用本次配置，开启重连后重发，重发超时时间为500ms
    RpcClient client(&loop, serverAddr);
    client.enableRetry();
    client.setDefaultResendLimit(5);
    client.call(
          "EchoService", "Echo", "hello world",
          [&](const RpcResponse &response) {
                ...
            },
            std::chrono::milliseconds(1000), true, std::chrono::milliseconds(500),
            2);

    // 通过call配置自动重发，默认次数为 5，本次指定 2，使用本次配置，开启重连后重发，重发超时时间沿用客户端默认值,totalTimeout 从调用 call() 开始计时，包含排队、等待重连和重发。到期后请求以超时结束，回调由客户端 EventLoop 执行，loop 阻塞时可能延后
    RpcClient client(&loop, serverAddr);
    client.enableRetry();
    client.setDefaultResendLimit(5);

    RpcCallOptions options;
    options.allowResend = true;
    options.resendLimit = 2;
    options.totalTimeout = std::chrono::milliseconds(1000);
    client.call("EchoService", "Echo", "hello world",
          [&](const RpcResponse &response) {
                ...
            }, options);   



    // 通过call配置自动重发，设置重连后重发次数为0次，即关闭重发，即使全局配置重发次数为3，此次request也不开启重发
    RpcClient client(&loop, serverAddr);
    client.enableRetry();
    client.setDefaultResendLimit(3);
    client.call(
    "EchoService", "Echo", "hello world",
        [&](const RpcResponse &response) {
            ...
        },
        std::chrono::milliseconds(1000), true, std::chrono::milliseconds(500),
        0);
```

<br>

``` C++
RpcClient client(&loop, serverAddr);

client.call(
    "EchoService", "Echo", "hello",
    [](const RpcResponse& response) {
      // 根据 response.getResponseResult()
      // 读取 payload 或 errorMessage
    });
```

<br>

``` C++
// 这里两个call，主要的区别在最后是否带一个过期时间。四参数版本使用默认超时，默认值初始为 0ms，表示永不超时；但使用带过期时间的，则过期时间以调用时的为准，当调用时传递的为0则表示该调用永不过期。
client.call("EchoService", "Echo", "hello world",
    [&](const RpcResponse &response) {
    // 根据 response.getResponseResult()
    // 读取 payload 或 errorMessage
    });

client.call(
    "EchoService", "Echo", "request from thread 2",
    [&](const RpcResponse &response) {
    // 根据 response.getResponseResult()
    // 读取 payload 或 errorMessage
    },
    std::chrono::milliseconds(0));
```

<br>

``` C++
// 该方法用于取消对应请求的调用，若请求仍在等待响应，调用其原 callback 并返回失败响应；找不到 requestId 时静默返回。本地回调 "rpc request canceled"，请求在等待响应或等待重连时都可以取消；只有连接仍可用时才发送 Cancel 帧
uint64_t requestId = client.call("EchoService", "Echo", "hello world",
    [&](const RpcResponse &response) {
    // 根据 response.getResponseResult()
    // 读取 payload 或 errorMessage
    });
client.cancel(requestId);
```

``` C++
// 该方法用于设置默认过期时间,只能在客户端所属 EventLoop 调用,只能在首次 connect() 前调用。
client.setDefaultTimeout(std::chrono::milliseconds(100));
```

<br>

``` C++
// 该方法用于当前RpcClient同时最大的请求承载量，若当前Client的pending 请求数达到上限时直接返回调用错误的回调。默认不限制RpcClient的同时最大请求量。只能在客户端所属 EventLoop 调用,只能在首次 connect() 前调用。
client.setMaxPendingRequests(1);
```

<br>

### 通过 `CalculatorClient::add` 交互

``` C++
// 在连接成功后调用 add()；封装负责参数编码和结果解码，回调通过 status 判断成功或失败，成功读取 value，失败读取 errorMessage。
// CalculatorClient 通过 AddResult.errorCode 暴露错误码
// add() 返回的 requestId 可用于 cancel()。
CalculatorClient client(&loop, serverAddr);
client.add(1, 2, [&](AddResult result) {
    ...
});
```

<br/>

```C++
// 不传指定超时时间则沿用默认值、显式为 0 则不超时
CalculatorClient client(&loop, serverAddr);
client.setDefaultTimeout(std::chrono::milliseconds(500));

client.add(1, 2, [&](AddResult result) {
        ...
      });

client.add(1, 2, [&](AddResult result) {
    ...
    },
    std::chrono::milliseconds(0));
```

### 集群
假设 `A`、`B` 两个实例均已连接。`A` 收到 `R1` 后，如果客户端在等待响应期间观察到 `A` 断线，`R1` 的回调会收到一次失败结果，错误码为 `RpcErrorCode::CONNECTION_CLOSED`。集群不会将 `R1` 重发给 `B`。

在只有 `B` 在线期间，新发起的请求都会交给 `B`。如果已开启自动重连，`A` 重新连接后会再次参与新请求的轮询。

`RpcClusterClient` 的 `call()`、`cancel()` 和 `stop()` 都应在构造时传入的 `EventLoop` 所属线程中调用。对于已经启动的客户端，调用 `stop()` 后应保持对象存活，直到停止完成回调被触发。调用者可以在该回调中安全销毁客户端。

构造 `RpcClusterClient` 时，调用方须提供非空且无重复的初始地址列表。之后可在所属 `EventLoop` 线程调用 `addEndpoint(address)` 追加实例。成功时返回实例编号，表示地址已登记；收到该编号的 `up` 通知时，连接已就绪。若同一地址已有尚未开始移除的实例、端口为 `0`，或集群正在停止或已停止，`addEndpoint()` 返回 std::nullopt。对于通过集群调用的每个 `service/method`，组内所有实例都应支持该方法，并使用一致的请求和响应格式。

`removeEndpoint(index)` 需在所属 EventLoop 线程调用， 根据添加实例时返回的索引号去移除实例。若编号越界，或该编号已被接受移除时返回 false；返回 `true` 表示已接受移除。从此刻起，新请求会跳过 A。若 A 仍有在途请求，集群会在这些请求全部结束后安排断连；若 A 已空闲，则直接安排断连。若当前集群只有一个节点编号为 `0` ， 接着调用 `removeEndpoint` 移除后此时集群没有可用节点，再用 `addEndpoint` 将 `A` 重新加入当前集群还是只有一个节点， 新实例取得编号 `1` 。此后再次调用 `removeEndpoint(0)` 返回 `false`，编号 `1` 的实例仍可正常使用。

`stop()` 会对各实例连接发起 TCP 优雅关闭。集群会等待所有连接断开，并处理完待完成的调用，再触发停止完成回调。如果某个对端收到半关闭通知后一直保持连接，停止完成回调就可能一直等不到。`stop()` 本身没有强制关闭期限。

集群运行期间，如果所有实例都已断线，新调用会先返回 `callId`，随后其完成回调收到 `RpcErrorCode::CONNECTION_UNAVAILABLE`。即使开启了自动重连，这次调用也不会排队等候或在重连后补发。实例恢复后，只有之后发起的新调用才会参与轮询；若只有一个实例恢复，新调用都会发给它。

每次调用 `call()` 获得的非零 `callId` 在当前 `RpcClusterClient` 内唯一。要取消这次调用，请将该 `callId` 传给同一实例的 `cancel()`。调用编号耗尽后，后续 `call()` 均返回 `0`，并在各自的完成回调中报告 `RpcErrorCode::RESOURCE_EXHAUSTED`。

`call()` 的最后一个参数 `responseTimeout` 只对本次调用生效，默认值 `0ms` 表示禁用响应超时。若调用在指定时限到达时仍在等待响应，其完成回调会收到 `RpcErrorCode::REQUEST_TIMEOUT`，其他调用继续按各自的配置执行。

`updateEndpoints(addresses)` 用于提交该服务的完整目标地址列表，应在 `RpcClusterClient` 所属的 `EventLoop` 线程中调用。集群在启动前和运行中都可以接受更新。返回 `true` 表示列表已被接受。启动前登记的新实例会在首次调用 `connect()` 时发起连接；运行中新增的实例会在连接建立后参与轮询。

例如，`A、B` 均已在线时，将列表从 `[A, B]` 更新为 `[B, C]`。更新返回后，新请求会立即跳过 `A`。`A` 上已有的调用可以继续完成；等所有在途调用结束后，集群会安排断开 `A` 的连接。`B` 保留原编号和连接。`C` 获得新编号，收到该编号的 `up` 通知后即可处理新请求。此时即使 `C` 尚在连接，再次提交 `[B, C]` 仍返回 `true`，`C` 会沿用原编号和已有的连接尝试。

列表中含有重复地址或端口为 `0` 的地址时，整次更新返回 `false`，原有登记保持不变。集群正在停止或已经停止时，任何更新都返回 `false`。运行中的集群接受空列表 `[]` 后，`readyCount()` 立即变为 `0`，已有调用按上述移除流程收尾，集群仍可接受后续列表并恢复服务。

`reloadEndpointsFromFile(path)` 从本地文件读取该服务的完整目标地址列表，应在 `RpcClusterClient` 所属的 `EventLoop` 线程中调用。每个非空行填写一个 `IPv4:端口`，例如 `127.0.0.1:9001`。端口必须是 `1` 到 `65535` 的十进制整数。读取时会跳过空行，并保留地址在文件中的顺序。解析后相同的端点视为重复，例如 `127.0.0.1:09001` 和 `127.0.0.1:9001`。

只有整份文件读取成功、所有地址合法且集群接受更新时，函数才返回 `true`。文件打不开、读取出错、任一行格式非法或端点重复时，函数返回 `false`，原有节点保持不变。集群正在停止或已经停止时，即使文件合法，也会返回 `false`。

例如，集群正在运行且只有 `A` 在线时，重载空文件或仅含空行的文件会返回 `true`。`A` 立即退出轮询，`readyCount()` 变为 `0`。若 `A` 仍有在途请求，集群会等这些请求结束后再安排断连。若文件不存在，或只有最后一行的端口非法，整次重载都会返回 `false`，`A` 继续服务。

## 协议

每条 RPC 消息先由 LengthHeaderCodec 分帧；它只处理消息边界，
不理解 RPC 请求或响应的字段含义。

| Message  |                            Fields                            |
| :------: | :----------------------------------------------------------: |
| Request  |  version, messageType, requestId, service, method, payload   |
| Response | version, messageType, requestId, result, errorCode, payload, errorMessage |
|  Cancel  |                version, messageType,requestId                |

- `version` 位于每条消息的开头，类型为 `uint16_t`；当前支持的版本为 `2`,暂不兼容v1报文。
- `requestId` 由客户端生成，服务端原样返回。
- 客户端用 `requestId` 匹配 pending callback。
- `service`、`method`、`payload`、`errorMessage` 都是二进制安全字符串。
- 成功响应的 `errorMessage` 为空；失败响应的 `payload` 为空。
- errorCode 类型为 uint16_t；成功时必须为 NO_ERROR，失败时必须为已定义的非零错误码。
- handler 返回的结果若包含非法错误码或状态与错误码不一致，服务端返回 kUnsuccess + INTERNAL_ERROR，错误文字为 "invalid handler result"。
- `messageType` 位于 version 之后，类型为 `uint8_t`，取值为 `Request`、`Response` 或 `Cancel`。
- 收到不支持的 `version`、非法 `messageType`，或不符合端点方向的消息类型时，连接会被关闭。
- 服务端只接收 `Request` 和 `Cancel`；客户端只接收 `Response`。

## 对象所属关系和线程

- `EventLoop` 由调用方拥有；
- `RpcServer` 拥有 `TcpServer` 和服务端 codec；
- `RpcClient` 拥有 `TcpClient` 和客户端 codec；
- 同步 handler 始终在连接所属 IO loop 执行；异步 handler 根据是否配置业务线程池选择执行线程；
- client 的连接回调和 RPC callback 在 client EventLoop 执行；
- `call`支持跨线程调用，但对应的回调函数仍在 `RpcClient` 所在的 `EventLoop` 中执行。
- `cancel`支持跨线程调用，但对应的回调函数仍在 `RpcClient` 所在的 `EventLoop` 中执行。

## 请求生命周期

- timeout == 0ms 关闭单次响应超时；设置了 totalTimeout 时仍受总时限约束。”
- 超时 callback 收到失败响应；
- 迟到响应会被忽略；
- 真正未知的 response requestId 会关闭连接；
- 意外断线时，允许重发且还有剩余机会的请求保留等待重连，其余请求收到 "connection closed"；主动 disconnect() 不保留请求等待重发。
- 仅调用 enableRetry() 只开启 TCP 自动重连；RPC 重发需要另外配置。
- 默认超时为永不超时
- 当超过pending上限后直接调用回调函数并提示请求失败
- 取消请求后直接调用回调函数并提示请求失败，若请求在取消前已发送给服务端在一定时间内客户端收到响应后直接忽略
- 异步方法的reply可以从任意线程调用，最终发送回连接所属的EventLoop
- 同一个reply只有第一次调用有效
- 异步方法和同步方法不能注册相同的service/method
- 请求超时时，客户端先发送 Cancel 帧；随后 callback 收到 "rpc request timeout" 失败响应。
- 服务端收到 Cancel 帧后，会将对应活动异步请求的 RpcCancellationToken 标记为已取消；之后的 reply 不发送响应。
- 调用 `stop()` 后，服务端拒绝已有连接上的新请求，并给已登记的请求留出回复时间。
- 已登记的请求全部结束后，服务端立即开始优雅关闭连接。宽限期到期时仍有请求未完成，服务端会取消未完成的异步请求，并强制关闭剩余连接。
- TCP 服务停止完成后，若配置了业务线程池，还需等所有 worker 退出。满足这些条件后，`RpcServer` 在 base loop 中调用 `stopCompleteCallback`。
- 注册异步方法时，可以用第四个参数单独指定大于零的超时时长。该值优先于服务端全局配置；省略时沿用全局配置。
- 服务端默认不限制异步请求的处理时间。可以在 start() 前调用 setAsyncHandlerTimeout() 设置大于零的超时时长。从服务端登记请求时开始计时，业务线程池中的排队时间也算在内。
- 异步请求超时时，服务端将 token 标记为已取消，向客户端返回 RpcErrorCode::REQUEST_TIMEOUT，并忽略该请求之后的 reply。如果此时正处于停止宽限期，且这是最后一个已登记请求，服务端会提前开始关闭连接。


## 当前限制

- 复杂序列化
- 服务发现

## 性能测试

测试机信息

```txt
KVM 虚拟机，16 vCPU，内存显示为 15 GiB。
虚拟机报告的 CPU 型号为 Intel Core Processor（Broadwell, IBRS）。
Ubuntu 20.04.4 LTS，GCC 9.4.0。
```

### 测试1

`服务端和客户端运行在同一台 KVM 虚拟机的两个进程中，通过 127.0.0.1 通信。两端均采用 Release 构建，payload 为 64 字节，使用单连接，每次收到响应后再发送下一次请求。每轮测量 5 秒，共三轮。`

```bash
cmake -S . -B build-release -DCMAKE_BUILD_TYPE=Release
cmake --build build-release --target rpc_echo_server_example rpc_echo_benchmark -j2
```

`终端1`

```bash
./build-release/rpc_echo_server_example 12345
```

`终端2`

```bash
for i in 1 2 3; do
  ./build-release/rpc_echo_benchmark 127.0.0.1 12345 service echo 64 5 1
done
```

`测试结果`

| 轮次 | 成功请求数 | 每秒完成数 |
| ---- | ---------: | ---------: |
| 1    |     138076 |    27615.2 |
| 2    |     152939 |    30587.8 |
| 3    |     131323 |    26264.6 |

`中位数为 27615.2 次/秒，三轮范围约为 2.63 万～3.06 万次/秒。这些波动说明后续比较优化效果时，需要保持环境和测量条件一致，并观察多轮结果。`

### 测试2

`服务端和客户端运行在同一台 KVM 虚拟机的两个进程中，通过 127.0.0.1 通信。两端均采用 Release 构建，payload 为 64 字节，使用单连接，采用两组对照测试，第一组每次收到响应后再发送下一次请求，第二组最多可同时等待8个请求响应。每轮测量 5 秒，共两轮。`

`终端1`

```bash
./build-release/rpc_echo_server_example 12345
```

`终端2` 分两次测试

```bash
./build-release/rpc_echo_benchmark 127.0.0.1 12345 service echo 64 5 1
```

```bash
./build-release/rpc_echo_benchmark 127.0.0.1 12345 service echo 64 5 8
```

| 并发数 | 第一轮（次/秒） | 第二轮（次/秒） | 两轮平均 |
| ------ | --------------: | --------------: | -------: |
| 1      |         26607.8 |         28633.4 |  27620.6 |
| 8      |        168320.6 |        161605.8 | 164963.2 |


`每种并发各测一次，吞吐量和单个请求平均耗时沿用上个测试的机器、构建和运行条件。`

| 同时等待响应的请求数 | 完成请求数/秒 |   平均耗时 |
| -------------------- | ------------: | ---------: |
| 1                    |      31,080.8 | 32.0266 μs |
| 8                    |     160,084.2 |  49.904 μs |



`每种并发各测一次，吞吐量和单个请求平均耗时沿用上个测试的机器、构建和运行条件。`

| 并发数 | 完成请求数/秒 |   平均耗时 |  P99 耗时 |
| ------ | ------------: | ---------: | --------: |
| 1      |        25,873 | 38.4304 μs | 70.016 μs |
| 8      |     157,306.4 | 50.7486 μs | 98.054 μs |