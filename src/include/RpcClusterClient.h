#ifndef RPC_CLUSTER_CLIENT
#define RPC_CLUSTER_CLIENT

#include "EventLoop.h"
#include "InetAddress.h"
#include "RpcClient.h"

#include <memory>
#include <vector>

class RpcClusterClient {

private:
  struct PendingCall {
    std::optional<size_t> endpointIndex;
    std::optional<uint64_t> childRequestId;
    RpcCallback callback;
  };

  struct Endpoint {
    bool removing;
    InetAddress address;
    std::unique_ptr<RpcClient> client;
    std::weak_ptr<TcpConnection> connection;
  };

  enum class State { kCreated, kRunning, kStopping, kStopped };

public:
  using EndpointConnectionCallback = std::function<void(size_t, bool)>;
  using EndpointErrorCallback = std::function<void(size_t, int)>;
  using StopCompleteCallback = std::function<void()>;

  explicit RpcClusterClient(EventLoop *loop, std::vector<InetAddress> address);

  std::optional<size_t> addEndpoint(InetAddress address);

  bool removeEndpoint(size_t endpointIndex);

  bool updateEndpoints(const std::vector<InetAddress> &addresses);

  void connect();

  uint64_t call(
      std::string service, std::string method, std::string payload,
      RpcCallback callback,
      std::chrono::milliseconds responseTimeout = std::chrono::milliseconds(0));

  void cancel(uint64_t callId);

  size_t readyCount() const;

  void enableRetry();

  void disableRetry();

  void stop();

  void setEndpointConnectionCallback(EndpointConnectionCallback cb);

  void setEndpointErrorCallback(EndpointErrorCallback cb);

  void setStopCompleteCallback(StopCompleteCallback cb);

  bool reloadEndpointsFromFile(const std::string &path);

private:
  RpcClusterClient(const RpcClusterClient &) = delete;
  RpcClusterClient &operator=(const RpcClusterClient &) = delete;
  RpcClusterClient(RpcClusterClient &&) = delete;
  RpcClusterClient &operator=(RpcClusterClient &&) = delete;

  void onEndpointConnection(size_t index, const TcpConnectionPtr &conn);

  void onEndpointError(size_t index, int error);

  void checkStopComplete();

  void queueStopCompleteCheck();

  std::optional<size_t> selectNextReadyEndpointIndex();

  void callFinished(uint64_t callId, const RpcResponse &response);

  size_t appendEndpoint(const InetAddress &address);

  void queueDisconnectIfIdle(size_t endpointIndex);

  void queueEndpointClientReset(size_t endpointIndex);

  std::optional<std::vector<InetAddress>>
  loadEndpoints(const std::string &path);

  std::optional<InetAddress> parseEndpointLine(const std::string &line);

private:
  std::shared_ptr<void> lifetimeToken_ = std::make_shared<bool>(true);

  State state_ = State::kCreated;
  bool retryEnabled_ = false;
  uint64_t nextCallId_ = 1;
  size_t pendingRejectedCallbacks_ = 0;
  size_t nextEndpointIndex_ = 0;
  EventLoop *baseLoop_;
  std::vector<Endpoint> endpoints_;

  /**
   * callId : pendingCall
   */
  std::unordered_map<uint64_t, PendingCall> requests_;

  EndpointConnectionCallback endpointConnectionCallback_;
  EndpointErrorCallback endpointErrorCallback_;
  StopCompleteCallback stopCompleteCallback_;
};

#endif