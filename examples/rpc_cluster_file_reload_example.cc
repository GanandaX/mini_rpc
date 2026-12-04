#include <arpa/inet.h>
#include <charconv>
#include <iostream>

#include "EventLoop.h"
#include "InetAddress.h"
#include "RpcClusterClient.h"

int main(int argc, char *argv[]) {
  if (argc != 4) {
    std::cerr
        << "usage: ./rpc_cluster_file_reload_example ip port endpointsFile"
        << std::endl;
    std::abort();
  }

  uint16_t port = 0;
  std::string portStr(argv[2]);
  const char *end = portStr.c_str() + portStr.size();
  auto result = std::from_chars(portStr.c_str(), end, port);
  if (result.ec != std::errc{} || result.ptr != end || port == 0) {
    std::cerr << "port(1-65535) [" << portStr << "]" << std::endl;
    std::abort();
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(port);

  if (::inet_pton(AF_INET, argv[1], &addr.sin_addr) != 1) {
    std::cerr << "ip error" << std::endl;
    std::abort();
  }

  InetAddress address(addr);
  std::string endpointsFilePath(argv[3]);

  EventLoop loop;
  RpcClusterClient clusterClient(&loop, {address});

  bool address1Connected = false;
  bool address2Connected = false;
  clusterClient.setEndpointConnectionCallback(
      [&](size_t index, bool isConnected) {
        if (index == 0 && isConnected && !address1Connected) {
          address1Connected = true;
          clusterClient.call(
              "service", "echo", "1", [&](const RpcResponse &response) {
                if (response.getResponseResult() == ResponseResult::kSuccess &&
                    response.getPayload() == "1") {
                  std::cout << "request 1 received: " << response.getPayload()
                            << std::endl;
                } else {
                  std::cerr << "request 1 error: " << response.getErrorMessage()
                            << std::endl;
                  std::abort();
                }

                bool loadFromFileRes =
                    clusterClient.reloadEndpointsFromFile(endpointsFilePath);
                if (!loadFromFileRes) {
                  std::cerr << "load endpoints from file failed" << std::endl;
                  std::abort();
                }
              });
        }

        if (index == 1 && isConnected && !address2Connected) {
          address2Connected = true;
          clusterClient.call(
              "service", "echo", "2", [&](const RpcResponse &response) {
                if (response.getResponseResult() == ResponseResult::kSuccess &&
                    response.getPayload() == "2") {
                  std::cout << "request 2 received: " << response.getPayload()
                            << std::endl;
                } else {
                  std::cerr << "request 2 error: " << response.getErrorMessage()
                            << std::endl;
                  std::abort();
                }

                clusterClient.stop();
              });
        }
      });

  clusterClient.setEndpointErrorCallback([&](size_t index, int error) {
    std::cerr << "index : " << index << " error: " << error << std::endl;
    std::abort();
  });
  clusterClient.setStopCompleteCallback([&]() { loop.quit(); });

  clusterClient.connect();

  loop.runAfter(std::chrono::milliseconds(1000), []() {
    std::cout << __FILE__ << " (" << __LINE__ << ") test timeout" << std::endl;
    std::abort();
  });

  loop.loop();

  return 0;
}