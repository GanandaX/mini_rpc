#include "RpcClusterClient.h"

#include <set>
#include <stdexcept>

RpcClusterClient::RpcClusterClient(EventLoop *loop,
                                   std::vector<InetAddress> address)
    : baseLoop_(loop) {
  assert(loop);
  assert(loop->isInLoopThread());
  if (address.empty()) {
    throw std::invalid_argument("address list is empty");
  }

  std::set<std::string> addressSet;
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
    if (addressStr == endpoint.address.toIpPort()) {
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

      endpoints_[index].client->connect();
    });
  }

  return index;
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
    endpoints_[i].client->connect();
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

    if (conn->connected()) {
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

  connectionRetry = true;
  for (auto &endpoint : endpoints_) {
    endpoint.client->enableRetry();
  }
}

void RpcClusterClient::disableRetry() {
  assert(baseLoop_->isInLoopThread());
  connectionRetry = false;
  for (auto &endpoint : endpoints_) {
    endpoint.client->disableRetry();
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
    endpoint.client->disconnect();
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

void RpcClusterClient::onEndpointConnection(size_t index,
                                            const TcpConnectionPtr &conn) {
  assert(baseLoop_->isInLoopThread());
  if (index >= endpoints_.size()) {
    std::cerr << "endpoint index out of bound" << std::endl;
    std::abort();
  }

  if (conn->connected()) {
    endpoints_[index].connection = conn;
  } else {
    endpoints_[index].connection.reset();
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

    if (conn && conn->connected()) {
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

  auto callback = std::move(findRes->second.callback);
  requests_.erase(findRes);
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

  struct Endpoint endPoint{address,
                           std::make_unique<RpcClient>(baseLoop_, address),
                           std::weak_ptr<TcpConnection>()};

  if (connectionRetry) {
    endPoint.client->enableRetry();
  }
  endPoint.client->setConnectionCallback(
      [this, index](const TcpConnectionPtr &conn) {
        onEndpointConnection(index, conn);
      });
  endPoint.client->setConnectionErrorCallback(
      [this, index](int error) { onEndpointError(index, error); });

  endpoints_.emplace_back(std::move(endPoint));

  return index;
}