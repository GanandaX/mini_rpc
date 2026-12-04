#include "LengthHeaderCodec.h"
#include "RpcClusterClient.h"
#include "RpcServer.h"
#include "TcpServer.h"

#include <array>
#include <fstream>
#include <memory>
#include <stdlib.h>
#include <unistd.h>

int rpc_cluster_client_connects_to_two_endpoints_and_stops_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int client1ConnCnt = 0;
  int client2ConnCnt = 0;
  int client1DisconnCnt = 0;
  int client2DisconnCnt = 0;
  int clusterStopCnt = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  TcpServer server_1(&loop, server1Fd);
  TcpServer server_2(&loop, server2Fd);

  server_1.setPeerHalfCloseCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });

  server_2.setPeerHalfCloseCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});
  clusterClient.setEndpointConnectionCallback(
      [&](size_t index, bool connected) {
        if (index == 0) {
          if (connected) {
            ++client1ConnCnt;
          } else {
            ++client1DisconnCnt;
          }
        } else if (index == 1) {
          if (connected) {
            ++client2ConnCnt;
          } else {
            ++client2DisconnCnt;
          }
        }

        if (clusterClient.readyCount() == 2) {
          clusterClient.stop();
        }
      });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(client1ConnCnt == 1);
  assert(client2ConnCnt == 1);
  assert(client1DisconnCnt == 1);
  assert(client2DisconnCnt == 1);
  assert(clusterStopCnt == 1);

  return 0;
}

void rpc_cluster_client_stops_before_connect_test() {
  EventLoop loop;

  bool stopReturned = false;
  int stopCompleteCount = 0;

  InetAddress server1Address("127.0.0.1", 2);
  InetAddress server2Address("127.0.0.1", 1);

  RpcClusterClient cluster(&loop, {server1Address, server2Address});
  cluster.setStopCompleteCallback([&]() {
    assert(stopReturned);
    ++stopCompleteCount;
    loop.quit();
  });

  cluster.stop();
  stopReturned = true;

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  assert(stopCompleteCount == 0);
  loop.loop();
  assert(stopCompleteCount == 1);
  assert(stopReturned);
}

void rpc_cluster_client_can_be_destroyed_in_stop_complete_callback_test() {
  EventLoop loop;

  int serverStopCnt = 0;
  int clientConnCnt = 0;
  int clientDisconnCnt = 0;
  int clusterStopCnt = 0;

  int serverFd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(serverFd >= 0);

  InetAddress serverAddress("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int serverBindRes = ::bind(
      serverFd, reinterpret_cast<const sockaddr *>(serverAddress.getSockAddr()),
      addressLen);

  assert(!serverBindRes);

  bool serverNameRes = ::getsockname(
      serverFd, reinterpret_cast<sockaddr *>(serverAddress.getSockAddr()),
      &addressLen);

  assert(!serverNameRes);

  TcpServer server(&loop, serverFd);

  server.setConnectionCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });
  server.setPeerHalfCloseCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });

  server.setStopCompleteCallback([&]() {
    ++serverStopCnt;
    loop.quit();
  });
  server.start();

  std::unique_ptr<RpcClusterClient> clusterClient =
      std::make_unique<RpcClusterClient>(
          &loop, std::vector<InetAddress>{serverAddress});

  clusterClient->setEndpointConnectionCallback(
      [&](size_t index, bool connected) {
        if (connected) {
          ++clientConnCnt;
        } else {
          ++clientDisconnCnt;
          clusterClient->stop();
        }
      });
  clusterClient->setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient->setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    clusterClient.reset();
    loop.queueInLoop([&]() {
      assert(clusterClient == nullptr);
      assert(clusterStopCnt == 1);
      server.stop(std::chrono::milliseconds(1000));
    });
  });

  clusterClient->connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(serverStopCnt == 1);
  assert(clientConnCnt == 1);
  assert(clientDisconnCnt == 1);
  assert(clusterStopCnt == 1);
}

void rpc_cluster_client_reports_unavailable_before_connect_test() {
  EventLoop loop;

  uint64_t callId = 0;
  int callCallbackCnt = 0;
  int clusterStopCnt = 0;

  InetAddress serverAddress("127.0.0.1", 2);

  RpcClusterClient clusterClient(&loop,
                                 std::vector<InetAddress>{serverAddress});

  clusterClient.setStopCompleteCallback([&]() {
    assert(callCallbackCnt == 1);
    ++clusterStopCnt;
    loop.quit();
  });

  callId = clusterClient.call(
      "service", "method", "hello", [&](const RpcResponse &response) {
        ++callCallbackCnt;
        assert(response.getRequestId() == callId);
        assert(response.getErrorCode() == RpcErrorCode::CONNECTION_UNAVAILABLE);
        assert(response.getErrorMessage() == "no available rpc endpoint");
      });
  assert(callCallbackCnt == 0);
  clusterClient.stop();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(callCallbackCnt == 1);
  assert(clusterStopCnt == 1);
}

void rpc_cluster_client_round_robins_connected_endpoints_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;
  int fourthRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);

  server_1.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server1|").append(payload), "");
      });

  server_2.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server2|").append(payload), "");
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId;
  uint64_t secondCallId;
  uint64_t thirdCallId;
  uint64_t fourthCallId;

  auto invokeClusterStop = [&]() {
    if (firstRequestCallback == 1 && secondRequestCallback == 1 &&
        thirdRequestCallback == 1 && fourthRequestCallback == 1) {
      clusterClient.stop();
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;

    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;
            invokeClusterStop();
          });
      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(secondCallId == response.getRequestId());
            assert(response.getPayload() == "server2|2");
            ++secondRequestCallback;
            invokeClusterStop();
          });
      thirdCallId = clusterClient.call(
          "EchoService", "Echo", "3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(thirdCallId == response.getRequestId());
            assert(response.getPayload() == "server1|3");
            ++thirdRequestCallback;
            invokeClusterStop();
          });
      fourthCallId = clusterClient.call(
          "EchoService", "Echo", "4", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(fourthCallId == response.getRequestId());
            assert(response.getPayload() == "server2|4");
            ++fourthRequestCallback;
            invokeClusterStop();
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
  assert(fourthRequestCallback == 1);
}

void rpc_cluster_client_completes_synchronous_child_failure_without_leaking_route_test() {
  EventLoop loop;

  int serverStopCnt = 0;
  int clusterStopCnt = 0;
  int callbackCount = 0;

  int serverFd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(serverFd >= 0);

  InetAddress serverAddress("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int serverBindRes = ::bind(
      serverFd, reinterpret_cast<const sockaddr *>(serverAddress.getSockAddr()),
      addressLen);

  assert(!serverBindRes);

  bool serverNameRes = ::getsockname(
      serverFd, reinterpret_cast<sockaddr *>(serverAddress.getSockAddr()),
      &addressLen);

  assert(!serverNameRes);

  RpcServer server(&loop, serverFd);

  server.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(ResponseResult::kSuccess,
                                    RpcErrorCode::NO_ERROR, payload, "");
      });

  auto quitEvenLoop = [&]() {
    if (serverStopCnt) {
      loop.quit();
    }
  };
  server.setStopCompleteCallback([&]() {
    ++serverStopCnt;
    quitEvenLoop();
  });
  server.start();

  RpcClusterClient clusterClient(&loop, {serverAddress});
  uint64_t callId;
  bool testStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (index == 0 && isConnected && !testStarted) {
      testStarted = true;
      std::string payload(LengthHeaderCodec::kMaxMessageSize + 1, 'x');
      callId = clusterClient.call(
          "EchoService", "Echo", payload, [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::MESSAGE_TOO_LARGE);
            assert(response.getRequestId() == callId);
            ++callbackCount;
          });

      assert(callbackCount == 0);

      loop.queueInLoop([&]() { clusterClient.stop(); });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(serverStopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(callbackCount == 1);
}

void rpc_cluster_client_cancels_only_selected_request_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;
  RpcServer::RpcReply firstReply = nullptr;
  RpcServer::RpcReply secondReply = nullptr;

  auto invokeCancel = [&]() {
    if (server1HandlerCnt && server2HandlerCnt && firstReply && secondReply) {
      clusterClient.cancel(secondCallId);
    }
  };

  server_1.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server1HandlerCnt;
                                 firstReply = reply;
                                 invokeCancel();
                               });

  server_2.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server2HandlerCnt;
                                 secondReply = reply;
                                 invokeCancel();
                               });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  auto invokeClusterStop = [&]() {
    if (firstRequestCallback == 1 && secondRequestCallback == 1) {
      clusterClient.stop();
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "reply");
            ++firstRequestCallback;

            invokeClusterStop();
          });
      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::REQUEST_CANCELED);
            assert(response.getErrorMessage() == "rpc request canceled");
            assert(secondCallId == response.getRequestId());
            ++secondRequestCallback;
            invokeClusterStop();

            firstReply(RpcServer::RpcResult(
                ResponseResult::kSuccess, RpcErrorCode::NO_ERROR, "reply", ""));
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
}

void rpc_cluster_client_times_out_a_request_without_affecting_other_endpoints_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;
  RpcServer::RpcReply firstReply = nullptr;
  RpcServer::RpcReply secondReply = nullptr;

  server_1.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server1HandlerCnt;
                                 firstReply = reply;
                               });

  server_2.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server2HandlerCnt;
                                 secondReply = reply;
                               });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  auto invokeClusterStop = [&]() {
    if (firstRequestCallback == 1 && secondRequestCallback == 1) {
      clusterClient.stop();
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1",
          [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::REQUEST_TIMEOUT);
            assert(response.getErrorMessage() == "rpc request timeout");
            assert(response.getRequestId() == firstCallId);
            ++firstRequestCallback;
            assert(secondReply);
            secondReply(RpcServer::RpcResult(
                ResponseResult::kSuccess, RpcErrorCode::NO_ERROR, "reply", ""));

            invokeClusterStop();
          },
          std::chrono::milliseconds(1000));
      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "reply");
            assert(secondCallId == response.getRequestId());
            ++secondRequestCallback;
            invokeClusterStop();
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(2000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
}

void rpc_cluster_client_skips_disconnected_endpoint_on_next_call_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;
  uint64_t thirdCallId = 0;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply(RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string().append(payload).append("|server1"), ""));
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply(RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string().append(payload).append("|server2"), ""));
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  auto invokeConnection1Disconnect = [&]() {
    if (firstRequestCallback == 1 && secondRequestCallback == 1) {
      server_1.stop(std::chrono::milliseconds(0));
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "1|server1");
            assert(response.getRequestId() == firstCallId);
            ++firstRequestCallback;

            invokeConnection1Disconnect();
          });
      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "2|server2");
            assert(response.getRequestId() == secondCallId);
            ++secondRequestCallback;

            invokeConnection1Disconnect();
          });
    }

    if (index == 0 && !isConnected) {
      thirdCallId = clusterClient.call(
          "EchoService", "Echo", "3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "3|server2");
            assert(response.getRequestId() == thirdCallId);
            ++thirdRequestCallback;

            clusterClient.stop();
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(2000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 2);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
}

void rpc_cluster_client_does_not_reroute_in_flight_request_after_disconnect_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;

  server_1.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server1HandlerCnt;
                                 assert(payload == "R1");
                                 loop.queueInLoop([&]() {
                                   server_1.stop(std::chrono::milliseconds(0));
                                 });
                               });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        assert(payload == "R2");
        reply(RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string().append(payload).append("|server2"), ""));
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "R1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::CONNECTION_CLOSED);
            assert(response.getRequestId() == firstCallId);
            assert(server1HandlerCnt == 1);
            assert(server2HandlerCnt == 0);
            ++firstRequestCallback;

            secondCallId = clusterClient.call(
                "EchoService", "Echo", "R2", [&](const RpcResponse &response) {
                  assert(response.getResponseResult() ==
                         ResponseResult::kSuccess);
                  assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
                  assert(response.getPayload() == "R2|server2");
                  assert(response.getRequestId() == secondCallId);
                  assert(server1HandlerCnt == 1);
                  assert(server2HandlerCnt == 1);
                  ++secondRequestCallback;

                  clusterClient.stop();
                });
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(2000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
}

void rpc_cluster_client_round_robins_reconnected_endpoint_again_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;
  int fourthRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  bool connection1Disconnected = false;
  bool connection1Reconnected = false;
  LengthHeaderCodec codec1;
  TcpServer server_1(&loop, server1Fd);
  LengthHeaderCodec codec2;
  TcpServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;
  uint64_t thirdCallId = 0;
  uint64_t fourthCallId = 0;

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };

  codec1.setMessageCallback(
      [&](const TcpConnectionPtr &conn, const std::string &msg) {
        ++server1HandlerCnt;

        RpcRequest request;
        std::string errorMessage;
        bool res = request.decode(msg, errorMessage);
        if (!res || !errorMessage.empty()) {
          std::abort();
          return;
        }

        if (server1HandlerCnt == 1) {
          assert(request.getPayload() == "R1");
          loop.queueInLoop([conn]() { conn->forceClose(); });
          return;
        }

        RpcResponse response(
            request.getRequestId(), ResponseResult::kSuccess,
            std::string().append(request.getPayload()).append("|server1"), "");
        std::string outputMessage;
        errorMessage.clear();
        res = response.encode(outputMessage, errorMessage);
        if (!res || !errorMessage.empty()) {
          std::abort();
          return;
        }

        if (conn->connected()) {
          codec1.send(conn, outputMessage.data(), outputMessage.length());
        }
      });
  server_1.setMessageCallback(std::bind(&LengthHeaderCodec::onMessage, &codec1,
                                        std::placeholders::_1,
                                        std::placeholders::_2));
  server_1.setPeerHalfCloseCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });

  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });

  codec2.setMessageCallback(
      [&](const TcpConnectionPtr &conn, const std::string &msg) {
        ++server2HandlerCnt;

        RpcRequest request;
        std::string errorMessage;
        bool res = request.decode(msg, errorMessage);
        if (!res || !errorMessage.empty()) {
          std::abort();
          return;
        }

        RpcResponse response(
            request.getRequestId(), ResponseResult::kSuccess,
            std::string().append(request.getPayload()).append("|server2"), "");
        std::string outputMessage;
        errorMessage.clear();
        res = response.encode(outputMessage, errorMessage);
        if (!res || !errorMessage.empty()) {
          std::abort();
          return;
        }

        if (conn->connected()) {
          codec2.send(conn, outputMessage.data(), outputMessage.length());
        }
      });
  server_2.setMessageCallback(std::bind(&LengthHeaderCodec::onMessage, &codec2,
                                        std::placeholders::_1,
                                        std::placeholders::_2));
  server_2.setPeerHalfCloseCallback(
      [&](const TcpConnectionPtr &conn) { conn->shutdown(); });

  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });

  server_1.start();
  server_2.start();

  auto invokeClusterStop = [&]() {
    if (firstRequestCallback == 1 && secondRequestCallback == 1 &&
        thirdRequestCallback == 1 && fourthRequestCallback == 1) {
      clusterClient.stop();
    }
  };

  clusterClient.enableRetry();
  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "R1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::CONNECTION_CLOSED);
            assert(response.getRequestId() == firstCallId);
            ++firstRequestCallback;

            invokeClusterStop();
          });

      secondCallId = clusterClient.call(
          "EchoService", "Echo", "R2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "R2|server2");
            assert(response.getRequestId() == secondCallId);
            ++secondRequestCallback;

            invokeClusterStop();
          });
    }

    if (index == 0 && !isConnected && !connection1Disconnected) {
      connection1Disconnected = true;
    }

    if (index == 0 && isConnected && connection1Disconnected &&
        !connection1Reconnected) {
      connection1Reconnected = true;
      thirdCallId = clusterClient.call(
          "EchoService", "Echo", "R3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "R3|server1");
            assert(response.getRequestId() == thirdCallId);
            ++thirdRequestCallback;

            invokeClusterStop();
          });

      fourthCallId = clusterClient.call(
          "EchoService", "Echo", "R4", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getPayload() == "R4|server2");
            assert(response.getRequestId() == fourthCallId);
            ++fourthRequestCallback;

            invokeClusterStop();
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(2000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 2);
  assert(server2HandlerCnt == 2);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
  assert(fourthRequestCallback == 1);
}

void rpc_cluster_client_handles_stop_from_request_callback_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::array<bool, 2> connected{false, false};
  bool callsStarted = false;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  RpcServer::RpcReply firstReply = nullptr;
  RpcServer::RpcReply secondReply = nullptr;

  uint64_t firstCallId = 0;
  uint64_t secondCallId = 0;

  auto replyToR1 = [&]() {
    if (server1HandlerCnt == 1 && server2HandlerCnt == 1) {
      firstReply(RpcServer::RpcResult(ResponseResult::kSuccess,
                                      RpcErrorCode::NO_ERROR, "reply", ""));
    }
  };

  server_1.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 firstReply = reply;
                                 ++server1HandlerCnt;
                                 replyToR1();
                               });

  server_2.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 secondReply = reply;
                                 ++server2HandlerCnt;
                                 replyToR1();
                               });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;
    if (connected[0] && connected[1] && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "R1", [&](const RpcResponse &response) {
            ++firstRequestCallback;
            assert(secondRequestCallback == 0);
            clusterClient.stop();
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(response.getRequestId() == firstCallId);
            secondReply(RpcServer::RpcResult(
                ResponseResult::kSuccess, RpcErrorCode::NO_ERROR, "reply", ""));
          });

      secondCallId = clusterClient.call(
          "EchoService", "Echo", "R2", [&](const RpcResponse &response) {
            assert(secondRequestCallback == 0);
            ++secondRequestCallback;
            assert(response.getRequestId() == secondCallId);

            if (response.getResponseResult() == ResponseResult::kSuccess) {
              assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
              assert(response.getPayload() == "reply");
            } else if (response.getResponseResult() ==
                       ResponseResult::kUnsuccess) {
              assert(response.getErrorCode() ==
                     RpcErrorCode::CONNECTION_CLOSED);
              assert(response.getPayload().empty());
            }
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    assert(firstRequestCallback == 1);
    assert(secondRequestCallback == 1);
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(2000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
}

void rpc_cluster_client_retries_added_endpoint_after_initial_connection_failure_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  std::optional<size_t> server2Index;
  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();

  bool server2FirstConnected = false;
  std::array<bool, 2> connected{false, false};
  RpcClusterClient clusterClient(&loop, {server1Address});

  clusterClient.enableRetry();

  clusterClient.setEndpointConnectionCallback(
      [&](size_t index, bool isConnected) {
        connected[index] = isConnected;

        if (connected[1] && !server2FirstConnected) {
          server2FirstConnected = true;
          assert(index == server2Index.value());
          clusterClient.stop();
        }
      });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    if (server2Index.has_value() && index == server2Index.value()) {
      assert(error == ECONNREFUSED);
      server_2.start();
    }
  });

  clusterClient.connect();
  server2Index = clusterClient.addEndpoint(server2Address);
  assert(server2Index.has_value());

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
}

void rpc_cluster_client_round_robins_requests_after_adding_an_endpoint_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);

  server_1.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server1|").append(payload), "");
      });

  server_2.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server2|").append(payload), "");
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  std::array<bool, 2> connected{false, false};
  bool firstRoundCallsStarted = false;
  bool secondRoundCallsStarted = false;
  RpcClusterClient clusterClient(&loop, {server1Address});

  std::optional<size_t> server2Index;

  uint64_t firstCallId;
  uint64_t secondCallId;
  uint64_t thirdCallId;

  auto invokeClusterStop = [&]() {
    if (secondRequestCallback == 1 && thirdRequestCallback == 1) {
      clusterClient.stop();
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;

    if (connected[0] && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;

            server2Index = clusterClient.addEndpoint(server2Address);
            assert(server2Index.has_value());
          });
    }

    if (connected[0] && connected[1] && !secondRoundCallsStarted) {
      secondRoundCallsStarted = true;
      assert(index == server2Index.value());
      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(secondCallId == response.getRequestId());
            assert(response.getPayload() == "server1|2");
            ++secondRequestCallback;
            invokeClusterStop();
          });
      thirdCallId = clusterClient.call(
          "EchoService", "Echo", "3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(thirdCallId == response.getRequestId());
            assert(response.getPayload() == "server2|3");
            ++thirdRequestCallback;
            invokeClusterStop();
          });
    }
  });
  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
}

void rpc_cluster_client_stops_without_endpoint_notifications_when_stopped_immediately_after_add_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int firstRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);

  server_1.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server1|").append(payload), "");
      });

  server_2.registerMethod(
      "EchoService", "Echo",
      [&](const std::string &payload) -> RpcServer::RpcResult {
        return RpcServer::RpcResult(
            ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
            std::string("server2|").append(payload), "");
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  std::array<bool, 2> connected{false, false};
  bool firstRoundCallsStarted = false;
  size_t server2RequestUpCnt = 0;
  size_t server2RequestDownCnt = 0;
  size_t server2RequestConnectError = 0;
  RpcClusterClient clusterClient(&loop, {server1Address});

  std::optional<size_t> server2Index;

  uint64_t firstCallId;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected[index] = isConnected;

    if (connected[0] && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;

            server2Index = clusterClient.addEndpoint(server2Address);
            assert(server2Index == 1);
            clusterClient.stop();
          });
    }

    if (index == 1) {
      if (connected[1]) {
        ++server2RequestUpCnt;
      } else {
        ++server2RequestDownCnt;
      }
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    if (index == 1) {
      ++server2RequestConnectError;
    }
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(firstRequestCallback == 1);
  assert(server2RequestUpCnt == 0);
  assert(server2RequestDownCnt == 0);
  assert(server2RequestConnectError == 0);
}

void rpc_cluster_client_drains_in_flight_request_when_endpoint_is_removed_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  RpcServer::RpcReply firstReply = nullptr;

  uint64_t firstCallId;
  uint64_t secondCallId;
  uint64_t thirdCallId;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        firstReply = reply;

        bool res = clusterClient.removeEndpoint(0);
        assert(res);
        assert(clusterClient.readyCount() == 1);

        secondCallId = clusterClient.call(
            "EchoService", "Echo", "2", [&](const RpcResponse &response) {
              assert(response.getResponseResult() == ResponseResult::kSuccess);
              assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
              assert(secondCallId == response.getRequestId());
              assert(response.getPayload() == "server2|2");
              ++secondRequestCallback;

              if (thirdRequestCallback == 1) {
                firstReply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
                            "server1|1", ""});
              }
            });

        thirdCallId = clusterClient.call(
            "EchoService", "Echo", "3", [&](const RpcResponse &response) {
              assert(response.getResponseResult() == ResponseResult::kSuccess);
              assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
              assert(thirdCallId == response.getRequestId());
              assert(response.getPayload() == "server2|3");
              ++thirdRequestCallback;

              if (secondRequestCallback == 1) {
                firstReply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
                            "server1|1", ""});
              }
            });
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  bool firstRoundCallsStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (clusterClient.readyCount() == 2 && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;
          });
    }

    if (index == 0 && !isConnected) {
      assert(firstRequestCallback == 1);
      clusterClient.stop();
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 2);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
}

void rpc_cluster_client_fails_pending_call_when_removing_endpoint_disconnects_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId;
  uint64_t secondCallId;

  server_1.registerAsyncMethod("EchoService", "Echo",
                               [&](const std::string &payload,
                                   RpcCancellationToken cancellation,
                                   RpcServer::RpcReply reply) {
                                 ++server1HandlerCnt;

                                 bool res = clusterClient.removeEndpoint(0);
                                 assert(res);
                                 assert(clusterClient.readyCount() == 1);

                                 loop.queueInLoop([&]() {
                                   server_1.stop(std::chrono::milliseconds(0));
                                 });
                               });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  bool firstRoundCallsStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (clusterClient.readyCount() == 2 && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() == RpcErrorCode::CONNECTION_CLOSED);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload().empty());
            ++firstRequestCallback;

            secondCallId = clusterClient.call(
                "EchoService", "Echo", "2", [&](const RpcResponse &response) {
                  assert(response.getResponseResult() ==
                         ResponseResult::kSuccess);
                  assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
                  assert(secondCallId == response.getRequestId());
                  assert(response.getPayload() == "server2|2");
                  ++secondRequestCallback;

                  clusterClient.stop();
                });
          });
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
}

void rpc_cluster_client_disconnects_idle_endpoint_on_removal_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int clusterStopCnt = 0;
  int connectionAUpCnt = 0;
  int connectionADownCnt = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcClusterClient clusterClient(&loop, {server1Address});

  auto quitEvenLoop = [&]() {
    if (server1StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_1.start();

  clusterClient.setEndpointConnectionCallback(
      [&](size_t index, bool isConnected) {
        if (index == 0) {
          if (isConnected) {
            ++connectionAUpCnt;
            assert(clusterClient.readyCount() == 1);

            bool removed = clusterClient.removeEndpoint(0);
            assert(removed);
            assert(clusterClient.readyCount() == 0);
          } else {
            ++connectionADownCnt;
            clusterClient.stop();
          }
        }
      });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(connectionAUpCnt == 1);
  assert(connectionADownCnt == 1);
}

void rpc_cluster_client_skips_endpoint_removed_before_connect_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int aConnectionNotificationCount = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId;

  bool removed = clusterClient.removeEndpoint(0);
  assert(removed);

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server1|").append(payload), ""});
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  bool firstRoundCallsStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (index == 1 && isConnected && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      assert(clusterClient.readyCount() == 1);
      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server2|1");
            ++firstRequestCallback;

            clusterClient.stop();
          });
    }

    if (index == 0) {
      ++aConnectionNotificationCount;
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 0);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(aConnectionNotificationCount == 0);
}

void rpc_cluster_client_skips_connect_when_added_endpoint_is_immediately_removed_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int bConnectionNotificationCount = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address});

  uint64_t firstCallId;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server1|").append(payload), ""});
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  bool firstRoundCallsStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (index == 0 && isConnected && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      assert(clusterClient.readyCount() == 1);

      std::optional<size_t> endpointIndex =
          clusterClient.addEndpoint(server2Address);
      assert(endpointIndex.has_value());
      bool removed = clusterClient.removeEndpoint(endpointIndex.value());
      assert(removed);

      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;

            clusterClient.stop();
          });
    }

    if (index == 1) {
      ++bConnectionNotificationCount;
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(server2HandlerCnt == 0);
  assert(firstRequestCallback == 1);
  assert(bConnectionNotificationCount == 0);
}
void rpc_cluster_client_readds_same_address_with_new_index_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int firstRequestCallback = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcClusterClient clusterClient(&loop, {server1Address});

  uint64_t firstCallId;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server1|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_1.start();

  bool firstRoundCallsStarted = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (index == 0 && isConnected && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      assert(clusterClient.readyCount() == 1);

      bool removed = clusterClient.removeEndpoint(0);
      assert(removed);
      assert(clusterClient.readyCount() == 0);

      std::optional<size_t> endpointIndex =
          clusterClient.addEndpoint(server1Address);
      assert(endpointIndex.has_value() && endpointIndex.value() == 1);
    }

    if (index == 1 && isConnected) {
      bool removed = clusterClient.removeEndpoint(0);
      assert(!removed);
      assert(clusterClient.readyCount() == 1);

      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server1|1");
            ++firstRequestCallback;

            clusterClient.stop();
          });
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 1);
  assert(firstRequestCallback == 1);
}

void rpc_cluster_client_rejects_duplicate_update_without_changing_endpoints_test() {
  EventLoop loop;

  InetAddress server1Address("127.0.0.1", 1);
  InetAddress server2Address("127.0.0.1", 2);
  RpcClusterClient clusterClient(&loop, {server1Address});

  bool updateEndpointsRes =
      clusterClient.updateEndpoints({server2Address, server2Address});
  assert(!updateEndpointsRes);

  bool remove0EndpointRes = clusterClient.removeEndpoint(0);
  assert(remove0EndpointRes);

  std::optional<size_t> server2EndpointIndex =
      clusterClient.addEndpoint(server2Address);
  assert(server2EndpointIndex.has_value() && server2EndpointIndex.value() == 1);
}

void rpc_cluster_client_updates_endpoints_before_connect_test() {
  EventLoop loop;

  InetAddress server1Address("127.0.0.1", 1);
  InetAddress server2Address("127.0.0.1", 2);
  InetAddress server3Address("127.0.0.1", 3);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  bool updateEndpointsRes =
      clusterClient.updateEndpoints({server2Address, server3Address});
  assert(updateEndpointsRes);

  bool remove0EndpointRes = clusterClient.removeEndpoint(0);
  assert(!remove0EndpointRes);

  std::optional<size_t> server2EndpointIndex =
      clusterClient.addEndpoint(server2Address);
  assert(!server2EndpointIndex.has_value());
  std::optional<size_t> server3EndpointIndex =
      clusterClient.addEndpoint(server3Address);
  assert(!server3EndpointIndex.has_value());

  bool remove1EndpointRes = clusterClient.removeEndpoint(1);
  assert(remove1EndpointRes);
  std::optional<size_t> server2SecondTimesEndpointIndex =
      clusterClient.addEndpoint(server2Address);
  assert(server2SecondTimesEndpointIndex.has_value() &&
         server2SecondTimesEndpointIndex.value() == 3);

  bool remove2EndpointRes = clusterClient.removeEndpoint(2);
  assert(remove2EndpointRes);
  std::optional<size_t> server3SecondTimesEndpointIndex =
      clusterClient.addEndpoint(server3Address);
  assert(server3SecondTimesEndpointIndex.has_value() &&
         server3SecondTimesEndpointIndex.value() == 4);
}

void rpc_cluster_client_updates_running_endpoints_without_reconnecting_retained_endpoint_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int server3StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int server3HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;
  int server2DownCnt = 0;
  int server2UpCnt = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server3Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);
  assert(server3Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  InetAddress server3Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);
  int server3BindRes =
      ::bind(server3Fd,
             reinterpret_cast<const sockaddr *>(server3Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);
  assert(!server3BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);
  bool server3NameRes = ::getsockname(
      server3Fd, reinterpret_cast<sockaddr *>(server3Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);
  assert(!server3NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcServer server_3(&loop, server3Fd);
  RpcClusterClient clusterClient(&loop, {server1Address, server2Address});

  uint64_t firstCallId;
  uint64_t secondCallId;
  uint64_t thirdCallId;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server1|").append(payload), ""});
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  server_3.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server3HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server3|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt && server3StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_3.setStopCompleteCallback([&]() {
    ++server3StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();
  server_3.start();

  bool firstRoundCallsStarted = false;
  int server3UpCnt = 0;
  std::array<bool, 3> connected{false, false, false};

  auto maybeStop = [&]() {
    if (firstRequestCallback && secondRequestCallback && thirdRequestCallback) {
      assert(server2UpCnt == 1);
      assert(server2DownCnt == 0);
      clusterClient.stop();
    }
  };

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    connected.at(index) = isConnected;
    if (connected[0] && connected[1] && !firstRoundCallsStarted) {
      firstRoundCallsStarted = true;
      assert(clusterClient.readyCount() == 2);

      bool updateEndpointsRes =
          clusterClient.updateEndpoints({server2Address, server3Address});
      assert(updateEndpointsRes);
      assert(clusterClient.readyCount() == 1);

      updateEndpointsRes =
          clusterClient.updateEndpoints({server2Address, server3Address});
      assert(updateEndpointsRes);
      assert(clusterClient.readyCount() == 1);

      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "server2|1");
            ++firstRequestCallback;

            maybeStop();
          });
    }

    if (index == 1) {
      if (isConnected) {
        ++server2UpCnt;
      } else {
        ++server2DownCnt;
      }
    }

    if (index == 2 && isConnected) {
      ++server3UpCnt;
    }

    if (index == 2 && isConnected && server3UpCnt == 1) {
      assert(clusterClient.readyCount() == 2);

      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(secondCallId == response.getRequestId());
            assert(response.getPayload() == "server3|2");
            ++secondRequestCallback;

            maybeStop();
          });

      thirdCallId = clusterClient.call(
          "EchoService", "Echo", "3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(thirdCallId == response.getRequestId());
            assert(response.getPayload() == "server2|3");
            ++thirdRequestCallback;

            maybeStop();
          });
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
    server_3.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(server3StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 0);
  assert(server2HandlerCnt == 2);
  assert(server3HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(thirdRequestCallback == 1);
  assert(server2UpCnt == 1);
  assert(server2DownCnt == 1);
  assert(server3UpCnt == 1);
}

void rpc_cluster_client_recovers_after_empty_endpoint_update_test() {
  EventLoop loop;

  int server1StopCnt = 0;
  int server2StopCnt = 0;
  int clusterStopCnt = 0;
  int server1HandlerCnt = 0;
  int server2HandlerCnt = 0;
  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int server1UpCnt = 0;
  int server1DownCnt = 0;
  int server2UpCnt = 0;
  int server2DownCnt = 0;

  int server1Fd = ::socket(AF_INET, SOCK_STREAM, 0);
  int server2Fd = ::socket(AF_INET, SOCK_STREAM, 0);

  assert(server1Fd >= 0);
  assert(server2Fd >= 0);

  InetAddress server1Address("127.0.0.1", 0);
  InetAddress server2Address("127.0.0.1", 0);
  socklen_t addressLen = sizeof(sockaddr_in);
  int server1BindRes =
      ::bind(server1Fd,
             reinterpret_cast<const sockaddr *>(server1Address.getSockAddr()),
             addressLen);
  int server2BindRes =
      ::bind(server2Fd,
             reinterpret_cast<const sockaddr *>(server2Address.getSockAddr()),
             addressLen);

  assert(!server1BindRes);
  assert(!server2BindRes);

  bool server1NameRes = ::getsockname(
      server1Fd, reinterpret_cast<sockaddr *>(server1Address.getSockAddr()),
      &addressLen);
  bool server2NameRes = ::getsockname(
      server2Fd, reinterpret_cast<sockaddr *>(server2Address.getSockAddr()),
      &addressLen);

  assert(!server1NameRes);
  assert(!server2NameRes);

  RpcServer server_1(&loop, server1Fd);
  RpcServer server_2(&loop, server2Fd);
  RpcClusterClient clusterClient(&loop, {server1Address});

  uint64_t firstCallId;
  uint64_t secondCallId;

  server_1.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server1HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server1|").append(payload), ""});
      });

  server_2.registerAsyncMethod(
      "EchoService", "Echo",
      [&](const std::string &payload, RpcCancellationToken cancellation,
          RpcServer::RpcReply reply) {
        ++server2HandlerCnt;
        reply({ResponseResult::kSuccess, RpcErrorCode::NO_ERROR,
               std::string().append("server2|").append(payload), ""});
      });

  auto quitEvenLoop = [&]() {
    if (server1StopCnt && server2StopCnt) {
      loop.quit();
    }
  };
  server_1.setStopCompleteCallback([&]() {
    ++server1StopCnt;
    quitEvenLoop();
  });
  server_2.setStopCompleteCallback([&]() {
    ++server2StopCnt;
    quitEvenLoop();
  });
  server_1.start();
  server_2.start();

  bool server1Up = false;
  bool server2Up = false;

  clusterClient.setEndpointConnectionCallback([&](size_t index,
                                                  bool isConnected) {
    if (isConnected) {
      if (index == 0) {
        ++server1UpCnt;
      } else if (index == 1) {
        ++server2UpCnt;
      }
    } else {
      if (index == 0) {
        ++server1DownCnt;
      } else if (index == 1) {
        ++server2DownCnt;
      }
    }

    if (index == 0 && isConnected && !server1Up) {
      server1Up = true;
      assert(clusterClient.readyCount() == 1);

      bool updateEndpointsRes = clusterClient.updateEndpoints({});
      assert(updateEndpointsRes);
      assert(clusterClient.readyCount() == 0);

      firstCallId = clusterClient.call(
          "EchoService", "Echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kUnsuccess);
            assert(response.getErrorCode() ==
                   RpcErrorCode::CONNECTION_UNAVAILABLE);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload().empty());
            ++firstRequestCallback;

            bool updateEndpointsRes =
                clusterClient.updateEndpoints({server2Address});
            assert(updateEndpointsRes);
            assert(clusterClient.readyCount() == 0);
          });
    }

    if (index == 1 && isConnected && !server2Up) {
      server2Up = true;
      assert(clusterClient.readyCount() == 1);

      secondCallId = clusterClient.call(
          "EchoService", "Echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(secondCallId == response.getRequestId());
            assert(response.getPayload() == "server2|2");
            ++secondRequestCallback;

            clusterClient.stop();
          });
    }
  });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index: " << index << " connect error: " << strerror(error)
              << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    server_1.stop(std::chrono::milliseconds(0));
    server_2.stop(std::chrono::milliseconds(0));
  });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(server1StopCnt == 1);
  assert(server2StopCnt == 1);
  assert(clusterStopCnt == 1);
  assert(server1HandlerCnt == 0);
  assert(server2HandlerCnt == 1);
  assert(firstRequestCallback == 1);
  assert(secondRequestCallback == 1);
  assert(server1UpCnt == 1);
  assert(server1DownCnt == 1);
  assert(server2UpCnt == 1);
  assert(server2DownCnt == 1);
}

void rpc_cluster_client_rejects_endpoint_updates_during_and_after_stop_test() {
  EventLoop loop;
  int clusterStopCnt = 0;

  InetAddress server1Address("127.0.0.1", 1);
  RpcClusterClient clusterClient(&loop, {server1Address});

  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    bool updateEndpointsRes = clusterClient.updateEndpoints({server1Address});
    assert(!updateEndpointsRes);
    loop.quit();
  });

  clusterClient.stop();
  bool updateEndpointsRes = clusterClient.updateEndpoints({server1Address});
  assert(!updateEndpointsRes);

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  assert(clusterStopCnt == 1);
}

void rpc_cluster_client_rejects_zero_port_update_without_changing_endpoints_test() {
  EventLoop loop;

  InetAddress server1Address("127.0.0.1", 1);
  InetAddress server2Address("127.0.0.1", 2);
  InetAddress server3Address("127.0.0.1", 0);
  RpcClusterClient clusterClient(&loop, {server1Address});

  bool updateEndpointsRes =
      clusterClient.updateEndpoints({server2Address, server3Address});
  assert(!updateEndpointsRes);

  std::optional<size_t> endpointIndex =
      clusterClient.addEndpoint(server1Address);
  assert(!endpointIndex.has_value());

  updateEndpointsRes = clusterClient.removeEndpoint(0);
  assert(updateEndpointsRes);

  endpointIndex = clusterClient.addEndpoint(server1Address);
  assert(endpointIndex.has_value() && endpointIndex.value() == 1);
}

void rpc_cluster_client_rejects_duplicate_endpoints_after_parsing_test() {
  InetAddress server1Address("127.0.0.1", 1);

  EventLoop loop;
  RpcClusterClient clusterClient(&loop, {server1Address});

  char path[] = "/tmp/mini_rpc_endpoints_XXXXXX";
  int fd = ::mkstemp(path);
  assert(fd >= 0);

  int closeResult = ::close(fd);
  assert(closeResult == 0);

  auto first = clusterClient.reloadEndpointsFromFile(path);
  assert(first);
  auto restoredIndex = clusterClient.addEndpoint(server1Address);
  assert(restoredIndex == 1);

  {
    std::ofstream out(path);
    out << "\n\n";
  }

  auto second = clusterClient.reloadEndpointsFromFile(path);
  assert(second);
  bool stillRegistered = clusterClient.removeEndpoint(*restoredIndex);
  assert(!stillRegistered);

  {
    std::ofstream out(path);
    out << "127.0.0.1:09001\n";
  }

  auto third = clusterClient.reloadEndpointsFromFile(path);
  assert(third);
  const InetAddress expected("127.0.0.1", 9001);
  auto duplicate = clusterClient.addEndpoint(expected);
  assert(!duplicate.has_value());

  {
    std::ofstream output(path, std::ios::app);
    output << "127.0.0.1:9001\n";
  }

  auto fourth = clusterClient.reloadEndpointsFromFile(path);
  assert(!fourth);
  duplicate = clusterClient.addEndpoint(expected);
  assert(!duplicate.has_value());

  int unlinkResult = ::unlink(path);
  assert(unlinkResult == 0);

  auto fifth = clusterClient.reloadEndpointsFromFile(path);
  assert(!fifth);
  duplicate = clusterClient.addEndpoint(expected);
  assert(!duplicate.has_value());
}

void rpc_cluster_client_loads_endpoints_in_file_order_test() {
  InetAddress server1Address("127.0.0.1", 1);

  EventLoop loop;
  RpcClusterClient clusterClient(&loop, {server1Address});

  char path[] = "/tmp/mini_rpc_endpoints_XXXXXX";
  int fd = ::mkstemp(path);
  assert(fd >= 0);

  int closeResult = ::close(fd);
  assert(closeResult == 0);

  {
    std::ofstream out(path);
    out << "127.0.0.1:9002\n\n127.0.0.1:9001";
  }

  bool reloaded = clusterClient.reloadEndpointsFromFile(path);
  assert(reloaded);

  const InetAddress firstInFile("127.0.0.1", 9002);
  const InetAddress secondInFile("127.0.0.1", 9001);
  auto firstDuplicate = clusterClient.addEndpoint(firstInFile);
  auto secondDuplicate = clusterClient.addEndpoint(secondInFile);
  assert(!firstDuplicate.has_value() && !secondDuplicate.has_value());

  bool removedFirst = clusterClient.removeEndpoint(1);
  assert(removedFirst);
  auto firstReadded = clusterClient.addEndpoint(firstInFile);
  assert(firstReadded == 3);

  bool removedSecond = clusterClient.removeEndpoint(2);
  assert(removedSecond);
  auto secondReadded = clusterClient.addEndpoint(secondInFile);
  assert(secondReadded == 4);

  int unlinkResult = ::unlink(path);
  assert(unlinkResult == 0);
}

void rpc_cluster_client_rejects_endpoint_file_with_embedded_nul_test() {
  InetAddress server1Address("127.0.0.1", 1);

  EventLoop loop;
  RpcClusterClient clusterClient(&loop, {server1Address});

  char path[] = "/tmp/mini_rpc_endpoints_XXXXXX";
  int fd = ::mkstemp(path);
  assert(fd >= 0);

  int closeResult = ::close(fd);
  assert(closeResult == 0);

  {
    std::ofstream out(path);
    out << "127.0.0.1:9001\n";
  }

  auto first = clusterClient.reloadEndpointsFromFile(path);
  assert(first);
  const InetAddress expected("127.0.0.1", 9001);
  auto duplicate = clusterClient.addEndpoint(expected);
  assert(!duplicate.has_value());

  {
    std::ofstream out(path, std::ios::app);
    const char invalidLine[] = "127.0.0.1\0abc:9002\n";
    out.write(invalidLine, sizeof(invalidLine) - 1);
  }

  auto second = clusterClient.reloadEndpointsFromFile(path);
  assert(!second);
  duplicate = clusterClient.addEndpoint(expected);
  assert(!duplicate.has_value());
  auto newIndex = clusterClient.addEndpoint(InetAddress("127.0.0.1", 9002));
  assert(newIndex == 2);

  int unlinkResult = ::unlink(path);
  assert(unlinkResult == 0);
}

void rpc_cluster_client_validates_endpoint_file_ports_test() {
  InetAddress server1Address("127.0.0.1", 1);

  EventLoop loop;

  char path[] = "/tmp/mini_rpc_endpoints_XXXXXX";
  int fd = ::mkstemp(path);
  assert(fd >= 0);

  int closeResult = ::close(fd);
  assert(closeResult == 0);

  struct PortCase {
    const char *text;
    std::optional<uint16_t> expectedPort;
  };

  const PortCase cases[] = {
      {"65535", 65535},    {"9001", 9001},          {"-1", std::nullopt},
      {"0", std::nullopt}, {"65536", std::nullopt}, {"9001abc", std::nullopt},
  };

  for (auto &currentCase : cases) {
    {
      std::ofstream out(path);
      out << "127.0.0.1:" << currentCase.text << "\n";
    }

    RpcClusterClient clusterClient(&loop, {server1Address});
    bool reloaded = clusterClient.reloadEndpointsFromFile(path);
    assert(reloaded == currentCase.expectedPort.has_value());
    if (currentCase.expectedPort.has_value()) {
      InetAddress expected("127.0.0.1", *currentCase.expectedPort);
      auto duplicate = clusterClient.addEndpoint(expected);
      assert(!duplicate.has_value());
    }
    bool originalStillRegistered = clusterClient.removeEndpoint(0);
    assert(originalStillRegistered == !reloaded);
  }

  int unlinkResult = ::unlink(path);
  assert(unlinkResult == 0);
}

void rpc_cluster_client_rejects_file_reload_after_stop_test() {
  InetAddress server1Address("127.0.0.1", 1);

  int clusterStopCnt = 0;

  EventLoop loop;

  char path[] = "/tmp/mini_rpc_endpoints_XXXXXX";
  int fd = ::mkstemp(path);
  assert(fd >= 0);

  int closeResult = ::close(fd);
  assert(closeResult == 0);

  {
    std::ofstream out(path);
    out << "127.0.0.1:9002\n\n127.0.0.1:9001";
  }

  RpcClusterClient clusterClient(&loop, {server1Address});

  clusterClient.setStopCompleteCallback([&]() {
    ++clusterStopCnt;
    bool reloaded = clusterClient.reloadEndpointsFromFile(path);
    assert(!reloaded);
    loop.quit();
  });

  bool reloaded = clusterClient.reloadEndpointsFromFile(path);
  assert(reloaded);

  clusterClient.stop();

  loop.loop();
  assert(clusterStopCnt == 1);

  int unlinkResult = ::unlink(path);
  assert(unlinkResult == 0);
}

int main() {
  rpc_cluster_client_connects_to_two_endpoints_and_stops_test();
  rpc_cluster_client_stops_before_connect_test();
  rpc_cluster_client_can_be_destroyed_in_stop_complete_callback_test();
  rpc_cluster_client_reports_unavailable_before_connect_test();
  rpc_cluster_client_round_robins_connected_endpoints_test();
  rpc_cluster_client_completes_synchronous_child_failure_without_leaking_route_test();
  rpc_cluster_client_cancels_only_selected_request_test();
  rpc_cluster_client_times_out_a_request_without_affecting_other_endpoints_test();
  rpc_cluster_client_skips_disconnected_endpoint_on_next_call_test();
  rpc_cluster_client_does_not_reroute_in_flight_request_after_disconnect_test();
  rpc_cluster_client_round_robins_reconnected_endpoint_again_test();
  rpc_cluster_client_handles_stop_from_request_callback_test();
  rpc_cluster_client_retries_added_endpoint_after_initial_connection_failure_test();
  rpc_cluster_client_round_robins_requests_after_adding_an_endpoint_test();
  rpc_cluster_client_stops_without_endpoint_notifications_when_stopped_immediately_after_add_test();
  rpc_cluster_client_drains_in_flight_request_when_endpoint_is_removed_test();
  rpc_cluster_client_fails_pending_call_when_removing_endpoint_disconnects_test();
  rpc_cluster_client_disconnects_idle_endpoint_on_removal_test();
  rpc_cluster_client_skips_endpoint_removed_before_connect_test();
  rpc_cluster_client_skips_connect_when_added_endpoint_is_immediately_removed_test();
  rpc_cluster_client_readds_same_address_with_new_index_test();
  rpc_cluster_client_rejects_duplicate_update_without_changing_endpoints_test();
  rpc_cluster_client_updates_endpoints_before_connect_test();
  rpc_cluster_client_updates_running_endpoints_without_reconnecting_retained_endpoint_test();
  rpc_cluster_client_recovers_after_empty_endpoint_update_test();
  rpc_cluster_client_rejects_endpoint_updates_during_and_after_stop_test();
  rpc_cluster_client_rejects_zero_port_update_without_changing_endpoints_test();
  rpc_cluster_client_rejects_duplicate_endpoints_after_parsing_test();
  rpc_cluster_client_loads_endpoints_in_file_order_test();
  rpc_cluster_client_rejects_endpoint_file_with_embedded_nul_test();
  rpc_cluster_client_validates_endpoint_file_ports_test();
  rpc_cluster_client_rejects_file_reload_after_stop_test();
}