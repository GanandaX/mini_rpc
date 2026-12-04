#include "RpcClusterClient.h"

#include <arpa/inet.h>

#include <charconv>
#include <fstream>
#include <iostream>
#include <set>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

RpcClusterClient::RpcClusterClient(EventLoop *loop,
                                   std::vector<InetAddress> address)
    : baseLoop_(loop) {
  assert(loop);
  assert(loop->isInLoopThread());
  if (address.empty()) {
    throw std::invalid_argument("address list is empty");
  }

  std::unordered_set<std::string> addressSet;
  for (auto &addr : address) {
    assert(addr.port() != 0);
    std::string addrStr = addr.toIpPort();
    if (addressSet.find(addrStr) != addressSet.end()) {
      throw std::invalid_argument("address duplicate");
    }
    addressSet.insert(std::move(addrStr));
  }

  endpoints_.reserve(addressSet.size());

  for (auto &addr : address) {
    appendEndpoint(addr);
  }
}

std::optional<size_t> RpcClusterClient::addEndpoint(InetAddress address) {
  assert(baseLoop_->isInLoopThread());
  if (address.port() == 0 || state_ == State::kStopping ||
      state_ == State::kStopped) {
    return std::nullopt;
  }

  auto addressStr = address.toIpPort();
  for (auto &endpoint : endpoints_) {
    if (endpoint.client && !endpoint.removing &&
        addressStr == endpoint.address.toIpPort()) {
      return std::nullopt;
    }
  }

  auto index = appendEndpoint(address);

  std::weak_ptr<void> weakLifetimeToken = lifetimeToken_;
  if (state_ == State::kRunning) {
    baseLoop_->queueInLoop([&, index, weakLifetimeToken]() {
      if (!weakLifetimeToken.lock() || state_ != State::kRunning) {
        return;
      }

      auto &endpoint = endpoints_[index];
      if (!endpoint.client || endpoint.removing) {
        queueEndpointClientReset(index);
        return;
      }
      endpoint.client->connect();
    });
  }

  return index;
}

bool RpcClusterClient::removeEndpoint(size_t endpointIndex) {
  assert(baseLoop_->isInLoopThread());

  if (endpointIndex >= endpoints_.size()) {
    return false;
  }

  auto &endpoint = endpoints_[endpointIndex];
  if (!endpoint.client || endpoint.removing) {
    return false;
  }

  endpoint.removing = true;
  endpoint.client->disableRetry();
  if (state_ == State::kCreated || state_ == State::kStopped) {
    queueEndpointClientReset(endpointIndex);
    return true;
  }

  queueDisconnectIfIdle(endpointIndex);
  return true;
}

bool RpcClusterClient::updateEndpoints(
    const std::vector<InetAddress> &addresses) {
  assert(baseLoop_->isInLoopThread());

  if (state_ == State::kStopping || state_ == State::kStopped) {
    return false;
  }

  std::unordered_set<std::string> remainingAddresses;
  for (auto &address : addresses) {
    if (address.port() == 0) {
      return false;
    }
    if (!remainingAddresses.insert(address.toIpPort()).second) {
      return false;
    }
  }

  std::vector<size_t> indicesToRemove;
  for (size_t i = 0; i < endpoints_.size(); ++i) {
    auto &endpoint = endpoints_[i];
    if (!endpoint.client || endpoint.removing) {
      continue;
    }

    if (remainingAddresses.erase(endpoint.address.toIpPort()) == 0) {
      indicesToRemove.push_back(i);
    }
  }

  for (size_t i = 0; i < indicesToRemove.size(); ++i) {
    removeEndpoint(indicesToRemove[i]);
  }

  for (auto &address : addresses) {
    if (remainingAddresses.count(address.toIpPort())) {
      addEndpoint(address);
    }
  }

  return true;
}

void RpcClusterClient::connect() {
  assert(baseLoop_->isInLoopThread());
  if (state_ != State::kCreated) {
    return;
  }

  state_ = State::kRunning;
  size_t n = endpoints_.size();
  for (size_t i = 0; i < n; ++i) {
    if (state_ != State::kRunning) {
      return;
    }

    auto &endpoint = endpoints_[i];
    if (!endpoint.client || endpoint.removing) {
      continue;
    }
    endpoint.client->connect();
  }
}

uint64_t RpcClusterClient::call(std::string service, std::string method,
                                std::string payload, RpcCallback callback,
                                std::chrono::milliseconds responseTimeout) {
  assert(baseLoop_->isInLoopThread());
  std::weak_ptr<void> weakLifetimeToken = lifetimeToken_;

  if (nextCallId_ == 0) {
    ++pendingRejectedCallbacks_;

    baseLoop_->queueInLoop(
        [this, weakLifetimeToken, cb = std::move(callback)]() {
          if (weakLifetimeToken.expired()) {
            return;
          }

          --pendingRejectedCallbacks_;
          if (state_ == State::kStopping && pendingRejectedCallbacks_ == 0) {
            queueStopCompleteCheck();
          }

          cb(RpcResponse(0, ResponseResult::kUnsuccess,
                         RpcErrorCode::RESOURCE_EXHAUSTED, "",
                         "client call id exhausted"));
        });

    return 0;
  }

  const uint64_t callId = nextCallId_++;
  requests_.emplace(
      callId, PendingCall{std::nullopt, std::nullopt, std::move(callback)});

  if (state_ != State::kRunning) {
    baseLoop_->queueInLoop([&, state = state_, weakLifetimeToken, callId]() {
      if (!weakLifetimeToken.lock()) {
        return;
      }

      RpcErrorCode errorCode;
      std::string errorMessage;
      if (state == State::kCreated) {
        errorCode = RpcErrorCode::CONNECTION_UNAVAILABLE;
        errorMessage = "no available rpc endpoint";
      } else {
        errorCode = RpcErrorCode::CONNECTION_CLOSED;
        errorMessage = "connection closed";
      }

      callFinished(callId, RpcResponse(0, ResponseResult::kUnsuccess, errorCode,
                                       "", errorMessage));
    });

    return callId;
  }

  auto endpointIndex = selectNextReadyEndpointIndex();
  requests_[callId].endpointIndex = endpointIndex;
  if (endpointIndex.has_value()) {
    uint64_t childRequestId = endpoints_[endpointIndex.value()].client->call(
        std::move(service), std::move(method), std::move(payload),
        [&, callId, weakLifetimeToken](const RpcResponse &resp) {
          if (!weakLifetimeToken.lock()) {
            return;
          }

          baseLoop_->queueInLoop(
              [&, weakLifetimeToken, callId, response = std::move(resp)]() {
                if (!weakLifetimeToken.lock()) {
                  return;
                }

                callFinished(callId, response);
              });
        },
        responseTimeout);
    requests_[callId].childRequestId = childRequestId;
  } else {
    baseLoop_->queueInLoop([&, callId, weakLifetimeToken]() {
      if (!weakLifetimeToken.lock()) {
        return;
      }

      callFinished(callId, RpcResponse(0, ResponseResult::kUnsuccess,
                                       RpcErrorCode::CONNECTION_UNAVAILABLE, "",
                                       "no available rpc endpoint"));
    });
  }
  return callId;
}

void RpcClusterClient::cancel(uint64_t callId) {
  assert(baseLoop_->isInLoopThread());

  auto requestFindRes = requests_.find(callId);
  if (requestFindRes == requests_.end()) {
    return;
  }

  if (!requestFindRes->second.endpointIndex.has_value() ||
      !requestFindRes->second.childRequestId.has_value()) {
    return;
  }

  endpoints_[requestFindRes->second.endpointIndex.value()].client->cancel(
      requestFindRes->second.childRequestId.value());
}

size_t RpcClusterClient::readyCount() const {
  assert(baseLoop_->isInLoopThread());
  if (state_ != State::kRunning) {
    return 0;
  }

  size_t readyCnt = 0;
  for (auto &endpoint : endpoints_) {
    auto conn = endpoint.connection.lock();
    if (!conn) {
      continue;
    }

    if (conn->connected() && !endpoint.removing) {
      ++readyCnt;
    }
  }

  return readyCnt;
}

void RpcClusterClient::enableRetry() {
  assert(baseLoop_->isInLoopThread());
  if (state_ == State::kStopping || state_ == State::kStopped) {
    return;
  }

  retryEnabled_ = true;
  for (auto &endpoint : endpoints_) {
    if (endpoint.client && !endpoint.removing) {
      endpoint.client->enableRetry();
    }
  }
}

void RpcClusterClient::disableRetry() {
  assert(baseLoop_->isInLoopThread());
  retryEnabled_ = false;
  for (auto &endpoint : endpoints_) {
    if (endpoint.client) {
      endpoint.client->disableRetry();
    }
  }
}

void RpcClusterClient::stop() {
  assert(baseLoop_->isInLoopThread());
  if (state_ == State::kStopping || state_ == State::kStopped) {
    return;
  }

  state_ = State::kStopping;
  disableRetry();
  for (auto &endpoint : endpoints_) {
    if (endpoint.client) {
      endpoint.client->disconnect();
    }
  }

  queueStopCompleteCheck();
}

void RpcClusterClient::setEndpointConnectionCallback(
    EndpointConnectionCallback cb) {
  assert(baseLoop_->isInLoopThread());
  assert(state_ == State::kCreated);

  endpointConnectionCallback_ = std::move(cb);
}

void RpcClusterClient::setEndpointErrorCallback(EndpointErrorCallback cb) {
  assert(baseLoop_->isInLoopThread());
  assert(state_ == State::kCreated);

  endpointErrorCallback_ = std::move(cb);
}

void RpcClusterClient::setStopCompleteCallback(StopCompleteCallback cb) {
  assert(baseLoop_->isInLoopThread());
  assert(state_ == State::kCreated);

  stopCompleteCallback_ = std::move(cb);
}

bool RpcClusterClient::reloadEndpointsFromFile(const std::string &path) {
  assert(baseLoop_->isInLoopThread());

  auto addresses = loadEndpoints(path);
  if (!addresses.has_value()) {
    return false;
  }
  return updateEndpoints(*addresses);
}

void RpcClusterClient::onEndpointConnection(size_t index,
                                            const TcpConnectionPtr &conn) {
  assert(baseLoop_->isInLoopThread());
  if (index >= endpoints_.size()) {
    std::cerr << "endpoint index out of bound" << std::endl;
    std::abort();
  }

  auto &endpoint = endpoints_[index];
  if (conn->connected()) {
    endpoint.connection = conn;
  } else {
    if (endpoint.removing) {
      queueEndpointClientReset(index);
    }

    endpoint.connection.reset();
    queueStopCompleteCheck();
  }

  if (endpointConnectionCallback_) {
    endpointConnectionCallback_(index, conn->connected());
  }
}

void RpcClusterClient::onEndpointError(size_t index, int error) {
  assert(baseLoop_->isInLoopThread());
  if (index >= endpoints_.size()) {
    std::cerr << "endpoint index out of bound" << std::endl;
    std::abort();
  }

  endpoints_[index].connection.reset();

  if (endpointErrorCallback_) {
    endpointErrorCallback_(index, error);
  }
}

void RpcClusterClient::checkStopComplete() {
  assert(baseLoop_->isInLoopThread());
  if (state_ != State::kStopping) {
    return;
  }

  size_t unExitCnt = 0;
  for (auto &endpoint : endpoints_) {
    if (endpoint.connection.lock()) {
      ++unExitCnt;
    }
  }

  if (!unExitCnt && requests_.empty() && pendingRejectedCallbacks_ == 0) {
    state_ = State::kStopped;
    auto callback = std::move(stopCompleteCallback_);
    if (callback) {
      callback();
    }
  }
}

void RpcClusterClient::queueStopCompleteCheck() {
  assert(baseLoop_->isInLoopThread());
  std::weak_ptr<void> weakLifetimeToken = lifetimeToken_;
  baseLoop_->queueInLoop([&, weakLifetimeToken]() {
    if (!weakLifetimeToken.lock()) {
      return;
    }
    checkStopComplete();
  });
}

std::optional<size_t> RpcClusterClient::selectNextReadyEndpointIndex() {
  size_t n = endpoints_.size();

  for (size_t i = 0; i < n; ++i) {
    const size_t curIndex = nextEndpointIndex_;
    auto conn = endpoints_[curIndex].connection.lock();
    nextEndpointIndex_ = (curIndex + 1) % n;

    if (conn && conn->connected() && !endpoints_[curIndex].removing) {
      return curIndex;
    }
  }

  return std::nullopt;
}

void RpcClusterClient::callFinished(uint64_t callId, const RpcResponse &resp) {
  auto findRes = requests_.find(callId);
  if (findRes == requests_.end()) {
    return;
  }

  std::optional<size_t> endpointIndex = findRes->second.endpointIndex;
  auto callback = std::move(findRes->second.callback);
  requests_.erase(findRes);

  if (endpointIndex.has_value() && endpoints_[endpointIndex.value()].removing) {
    queueDisconnectIfIdle(endpointIndex.value());
  }

  RpcResponse response(static_cast<uint64_t>(callId), resp.getResponseResult(),
                       resp.getErrorCode(), std::move(resp.getPayload()),
                       std::move(resp.getErrorMessage()));

  if (state_ == State::kStopping) {
    queueStopCompleteCheck();
  }

  callback(response);
}

size_t RpcClusterClient::appendEndpoint(const InetAddress &address) {
  size_t index = endpoints_.size();

  struct Endpoint endpoint{false, address,
                           std::make_unique<RpcClient>(baseLoop_, address),
                           std::weak_ptr<TcpConnection>()};

  if (retryEnabled_) {
    endpoint.client->enableRetry();
  }
  endpoint.client->setConnectionCallback(
      [this, index](const TcpConnectionPtr &conn) {
        onEndpointConnection(index, conn);
      });
  endpoint.client->setConnectionErrorCallback(
      [this, index](int error) { onEndpointError(index, error); });

  endpoints_.emplace_back(std::move(endpoint));

  return index;
}

void RpcClusterClient::queueDisconnectIfIdle(size_t endpointIndex) {

  if (endpointIndex >= endpoints_.size()) {
    return;
  }

  size_t pendingCallCount = 0;
  for (auto &request : requests_) {
    if (request.second.endpointIndex.has_value() &&
        request.second.endpointIndex == endpointIndex) {
      ++pendingCallCount;
    }
  }

  if (!pendingCallCount) {
    std::weak_ptr<void> weakLifetimeToken = lifetimeToken_;
    baseLoop_->queueInLoop([&, weakLifetimeToken, endpointIndex]() {
      if (!weakLifetimeToken.lock()) {
        return;
      }

      if (endpoints_.size() <= endpointIndex) {
        return;
      }

      auto &endpoint = endpoints_[endpointIndex];
      if (!endpoint.client) {
        return;
      }

      endpoint.client->disconnect();
      if (endpoint.connection.expired()) {
        queueEndpointClientReset(endpointIndex);
      }
    });
  }
}

void RpcClusterClient::queueEndpointClientReset(size_t endpointIndex) {
  std::weak_ptr<void> weakLifetimeToken = lifetimeToken_;
  baseLoop_->queueInLoop([&, weakLifetimeToken, endpointIndex]() {
    if (!weakLifetimeToken.lock()) {
      return;
    }

    if (endpoints_.size() <= endpointIndex) {
      return;
    }

    auto &endpoint = endpoints_[endpointIndex];
    if (!endpoint.removing || endpoint.connection.lock()) {
      return;
    }

    endpoint.client.reset();
  });
}

std::optional<std::vector<InetAddress>>
RpcClusterClient::loadEndpoints(const std::string &path) {
  std::ifstream input(path);
  if (!input) {
    return std::nullopt;
  }

  std::set<std::string> addressStrSet;
  std::vector<InetAddress> addresses;
  std::string line;
  while (std::getline(input, line)) {
    if (line.empty()) {
      continue;
    }

    auto address = parseEndpointLine(line);
    if (!address.has_value()) {
      return std::nullopt;
    }

    if (!addressStrSet.insert(address.value().toIpPort()).second) {
      return std::nullopt;
    }

    addresses.push_back(*address);
  }

  if (input.bad() || !input.eof()) {
    return std::nullopt;
  }

  return addresses;
}

std::optional<InetAddress>
RpcClusterClient::parseEndpointLine(const std::string &line) {
  auto colon = line.find(':');

  if (colon == std::string::npos || colon == 0 || colon + 1 == line.size() ||
      line.find(':', colon + 1) != std::string::npos) {
    return std::nullopt;
  }

  std::string ipStr = line.substr(0, colon);
  std::string portStr = line.substr(colon + 1);

  if (ipStr.find('\0') != std::string::npos) {
    return std::nullopt;
  }

  const char *end = portStr.data() + portStr.size();

  unsigned int port = 0;
  auto result = std::from_chars(portStr.data(), end, port);
  if (result.ec != std::errc{} || result.ptr != end || port == 0 ||
      port > 65535) {
    return std::nullopt;
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));

  if (::inet_pton(AF_INET, ipStr.c_str(), &addr.sin_addr) != 1) {
    return std::nullopt;
  }

  return InetAddress(addr);
}