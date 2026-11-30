#include "RpcClusterClient.h"

#include <charconv>
#include <string_view>

int main(int argc, char *argv[]) {
  const char *usage =
      "usage: ./rpc_cluster_client_example ip port [ip port]...\n";

  if (argc < 3 || argc % 2 == 0) {
    std::cerr << usage;
    return 1;
  }

  std::vector<InetAddress> addressVec;
  for (int i = 1; i < argc; i += 2) {
    std::string_view portText(argv[i + 1]);
    const char *end = portText.data() + portText.size();

    int port = 0;
    auto result = std::from_chars(portText.data(), end, port);
    if (result.ec != std::errc{} || result.ptr != end || port < 1 ||
        port > 65535) {
      std::cerr << usage;
      return 1;
    }

    addressVec.emplace_back(argv[i], static_cast<uint16_t>(port));
  }

  EventLoop loop;

  std::vector<bool> connected(addressVec.size(), false);
  bool callsStarted = false;
  RpcClusterClient clusterClient(&loop, addressVec);

  int clusterStopCnt = 0;

  int firstRequestCallback = 0;
  int secondRequestCallback = 0;
  int thirdRequestCallback = 0;
  int fourthRequestCallback = 0;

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

    bool allConnected = true;
    for (auto connState : connected) {
      allConnected = allConnected && connState;
    }

    if (allConnected && !callsStarted) {
      callsStarted = true;
      firstCallId = clusterClient.call(
          "service", "echo", "1", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(firstCallId == response.getRequestId());
            assert(response.getPayload() == "1");
            ++firstRequestCallback;
            invokeClusterStop();
          });
      secondCallId = clusterClient.call(
          "service", "echo", "2", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(secondCallId == response.getRequestId());
            assert(response.getPayload() == "2");
            ++secondRequestCallback;
            invokeClusterStop();
          });
      thirdCallId = clusterClient.call(
          "service", "echo", "3", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(thirdCallId == response.getRequestId());
            assert(response.getPayload() == "3");
            ++thirdRequestCallback;
            invokeClusterStop();
          });
      fourthCallId = clusterClient.call(
          "service", "echo", "4", [&](const RpcResponse &response) {
            assert(response.getResponseResult() == ResponseResult::kSuccess);
            assert(response.getErrorCode() == RpcErrorCode::NO_ERROR);
            assert(fourthCallId == response.getRequestId());
            assert(response.getPayload() == "4");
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
    loop.quit();
  });

  clusterClient.connect();

  loop.loop();
}