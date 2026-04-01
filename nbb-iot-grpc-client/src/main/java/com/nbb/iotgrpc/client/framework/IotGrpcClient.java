package com.nbb.iotgrpc.client.framework;

import cn.hutool.core.thread.ThreadFactoryBuilder;
import com.google.common.util.concurrent.ListenableFuture;
import com.nbb.iotgrpc.api.*;
import com.nbb.iotgrpc.api.BiStreamServiceGrpc.BiStreamServiceStub;
import com.nbb.iotgrpc.api.NormalServiceGrpc.NormalServiceFutureStub;
import io.grpc.CompressorRegistry;
import io.grpc.DecompressorRegistry;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.stereotype.Component;

import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicReference;

import static com.nbb.iotgrpc.api.GrpcApiConstants.*;

/**
 * @author 胡鹏
 */
@Slf4j
@Component
public class IotGrpcClient implements InitializingBean {
    /** 启动项目后，同步连接服务器失败时，重试次数（连续3次失败，则放弃同步连接） */
    private static final int RETRY_TIMES = 3;
    /** 单个消息的最大字节数：4M */
    private static final int DEFAULT_MAX_INBOUND_MESSAGE_SIZE = 10 * 1024 * 1024;
    /** 客户端在连接空闲时，每隔6分钟发一次 PING 心跳包，用来维持长连接不断开 */
    private static final long DEFAULT_KEEP_ALIVE_TIME = 6 * 60 * 1000;
    /** 服务端健康检查的间隔 */
    private long keepAliveTime = 5000L;

    private long lastActiveTimeStamp = System.currentTimeMillis();

    protected volatile IotGrpcConnection currentConnection;

    protected ScheduledExecutorService clientEventExecutor;

    private final BlockingQueue<ReconnectContext> reconnectionSignal = new ArrayBlockingQueue<>(1);

    /** 当前rpc客户端状态 */
    protected volatile AtomicReference<RpcClientStatus> rpcClientStatus = new AtomicReference<>(
            RpcClientStatus.WAIT_INIT);


    private ThreadPoolExecutor grpcExecutor = null;

    private String grpcServerHost = "192.168.171.1";
    private Integer grpcServerPort = 9001;


    public void start() {
        boolean success = rpcClientStatus.compareAndSet(RpcClientStatus.INITIALIZED, RpcClientStatus.STARTING);
        if (!success) {
            return;
        }

        // 每5秒进行一次服务健康检查，
        clientEventExecutor.submit(() -> {
            while (true) {
                try {
                    // 客户端状态为已关闭时，退出循环并终止服务健康检查
                    if (isShutdown()) {
                        break;
                    }

                    // 从队列中获取到重连消息
                    ReconnectContext reconnectContext = reconnectionSignal.poll(keepAliveTime, TimeUnit.MILLISECONDS);

                    // 如果存在重连消息，则直接重连
                    if (reconnectContext != null) {
                        this.reconnect(reconnectContext.onNormalRequestFail);
                    }

                    // 如果没有重连消息，则进行健康检查
                    boolean isHealthy = healthCheck();

                    // 健康检查成功，则继续轮询每5秒进行一次服务健康检查
                    if (isHealthy) {
                        lastActiveTimeStamp = System.currentTimeMillis();
                        continue;
                    }

                    // 如果connection为空，则说明还从未与服务端建立连接，重新轮询等待队列的重连消息（项目启动同步连接失败时会发送重连消息）
                    if (currentConnection == null) {
                        continue;
                    }

                    log.info("服务健康检查失败，当前connectionId为:【{}】", currentConnection.getConnectionId());

                    RpcClientStatus rpcClientStatus = IotGrpcClient.this.rpcClientStatus.get();
                    if (RpcClientStatus.SHUTDOWN.equals(rpcClientStatus)) {
                        break;
                    }
                    boolean statusFLowSuccess = IotGrpcClient.this.rpcClientStatus
                            .compareAndSet(rpcClientStatus, RpcClientStatus.UNHEALTHY);
                    if (!statusFLowSuccess) {
                        continue;
                    }
                    reconnectContext = new ReconnectContext(false);

                    // 健康检查失败，进行重连
                    this.reconnect(reconnectContext.onNormalRequestFail);
                } catch (Throwable throwable) {
                    // 啥也不干
                }
            }
        });

        // 尝试同步连接到服务器，如果 RETRY_TIMES 次连接都失败，就开始异步连接
        IotGrpcConnection connectToServer = null;
        int startUpRetryTimes = RETRY_TIMES;
        while (startUpRetryTimes > 0 && connectToServer == null) {
            try {
                startUpRetryTimes--;

                log.info("项目启动，尝试连接grpc服务器【{}:{}】。。。。。。", grpcServerHost, grpcServerPort);
                connectToServer = connectToServer(grpcServerHost, grpcServerPort);

            } catch (Throwable e) {
                log.warn("项目启动，无法连接grpc服务器，错误信息为：【{}】,剩余【{}】次重连机会", e.getMessage(), startUpRetryTimes);
            }
        }

        // 同步无法连接服务器时，则开启异步连接
        if (connectToServer != null) {
            log.info("项目启动，成功连接grpc服务器【{}:{}】！！！！！！", grpcServerHost, grpcServerPort);
            this.currentConnection = connectToServer;
            rpcClientStatus.set(RpcClientStatus.RUNNING);
        } else {
            switchServerAsync();
        }
    }


    /**
     * 重连服务端 - 方法内部循环重连服务端，直到连接成功，方法才返回
     * @param onNormalRequestFail 是否是普通请求发送失败导致的重连
     */
    protected void reconnect(boolean onNormalRequestFail) {

        try {
            // 如果是普通请求发送失败导致的重连，直接进行健康检查，检查通过，说明重连成功了
            if (onNormalRequestFail && healthCheck()) {
                rpcClientStatus.set(RpcClientStatus.RUNNING);
                return;
            }


            boolean switchSuccess = false;

            // 已重连次数
            int reConnectTimes = 0;
            // 退避指数
            int retryTurns = 0;
            while (!switchSuccess) {
                IotGrpcConnection connectionNew = connectToServer(grpcServerHost, grpcServerPort);
                if (connectionNew != null) {
                    // 重连成功后关闭旧的连接
                    if (currentConnection != null) {
                        currentConnection.setAbandon(true);
                        currentConnection.close();
                    }
                    currentConnection = connectionNew;
                    rpcClientStatus.set(RpcClientStatus.RUNNING);
                    switchSuccess = true;
                    return;
                }

                if (Integer.MAX_VALUE == retryTurns) {
                    retryTurns = 50;
                } else {
                    retryTurns++;
                }

                reConnectTimes++;

                try {
                    // 第一轮100ms后重试，第二轮200ms后重试，第三轮300ms后重试，最多延迟5秒后重试
                    Thread.sleep(Math.min(retryTurns + 1, 50) * 100L);
                } catch (InterruptedException e) {
                    // 不做任何处理
                }
            }


        } catch (Exception e) {
            log.warn("重连服务端失败，错误信息为：{}", e);
        }
    }

    /**
     * 尝试异步重连服务端
     */
    public void switchServerAsync() {
        reconnectionSignal.offer(new ReconnectContext(false));
    }


    public IotGrpcConnection connectToServer(String serverIp, int serverPort) {
        try {
            // 1、创建通道
            ManagedChannel newChannel = this.createNewChannel(serverIp, serverPort);
            // 2、创建服务器检查的简单阻塞stub
            NormalServiceFutureStub serverCheckBlockingStub = NormalServiceGrpc.newFutureStub(newChannel);
            // 3、服务检查，简单rpc调用，如果调用失败，接下来则不会创建双向流rpc连接
            NormalVO response = serverCheck(serverIp, serverPort, serverCheckBlockingStub);
            if (response == null) {
                shuntDownChannel(newChannel);
                return null;
            }

            // 5、封装connection
            String connectId = response.getMessage();
            IotGrpcConnection grpcConn = new IotGrpcConnection(serverIp, serverPort, grpcExecutor);
            grpcConn.setConnectionId(connectId);
            grpcConn.setChannel(newChannel);

            // 4、创建双向流grpc连接
            BiStreamServiceStub biRequestStreamStub = BiStreamServiceGrpc.newStub(newChannel);
            StreamObserver<BiStreamDTO> payloadStreamObserver = bindRequestStream(biRequestStreamStub, grpcConn);

            // 5、封装connection
            grpcConn.setPayloadStreamObserver(payloadStreamObserver);
            grpcConn.setGrpcFutureServiceStub(serverCheckBlockingStub);



            // 6、发送一个流数据
            BiStreamDTO dto = BiStreamDTO.newBuilder().setMessage(CONNECTION_SETUP_REQUEST).build();
            grpcConn.sendRequest(dto);

            Thread.sleep(100L);
            return grpcConn;
        } catch (Exception e) {
            log.error("连接grpc服务失败，错误信息为：【{}】", e);
            return null;
        }
    }


    /**
     * 用于获取服务端返回的connectionId
     */
    private NormalVO serverCheck(String ip, int port, NormalServiceFutureStub requestBlockingStub) {
        try {
            NormalDTO request = NormalDTO.newBuilder().setMessage(SERVER_CHECK).build();
            ListenableFuture<NormalVO> responseFuture = requestBlockingStub.sendMessage(request);
            NormalVO response = responseFuture.get(3000L, TimeUnit.MILLISECONDS);
            log.error("重连服务端，获取connectionId成功，connectionId:【{}】", response.getMessage());
            return response;
        } catch (Exception e) {
            log.error("重连服务端，获取connectionId失败，请校验服务【{}:{}】是否可用", ip, port);
//            log.error(e.getMessage(), e);
            return null;
        }
    }


    /**
     * 创建通道
     */
    private ManagedChannel createNewChannel(String serverIp, int serverPort) {
        return ManagedChannelBuilder.forAddress(serverIp, serverPort).executor(grpcExecutor)
                .compressorRegistry(CompressorRegistry.getDefaultInstance())
                .decompressorRegistry(DecompressorRegistry.getDefaultInstance())
                .maxInboundMessageSize(DEFAULT_MAX_INBOUND_MESSAGE_SIZE)
                .keepAliveTime(DEFAULT_KEEP_ALIVE_TIME, TimeUnit.MILLISECONDS)
//                .intercept(clientIdInterceptor)
                .usePlaintext()
                .build();
    }

    /**
     * 关闭通道
     */
    private void shuntDownChannel(ManagedChannel managedChannel) {
        if (managedChannel != null && !managedChannel.isShutdown()) {
            managedChannel.shutdownNow();
        }
    }

    /**
     * 创建双向流grpc的发送对象
     */
    private StreamObserver<BiStreamDTO> bindRequestStream(final BiStreamServiceStub streamStub, IotGrpcConnection grpcConn) {

        return streamStub.sendMessage(new StreamObserver<BiStreamVO>() {
            @Override
            public void onNext(BiStreamVO vo) {
                log.debug("【{}】接收到服务器流请求，原始信息为：【{}】", vo.getMessage(), grpcConn.getConnectionId());
                try {
                    // TODO 处理服务端请求的数据
                    // TODO 向服务端推送处理结果
                } catch (Exception e) {
                    log.error("【{}】处理服务端推送的数据出错，数据为：【{}】", vo.getMessage());
                }
            }

            @Override
            public void onError(Throwable t) {
                boolean isRunning = isRunning();
                boolean isAbandon = grpcConn.isAbandon();
                if (isRunning && !isAbandon) {
                    log.error("StreamObserver.onError");
                    if (rpcClientStatus.compareAndSet(RpcClientStatus.RUNNING, RpcClientStatus.UNHEALTHY)) {
                        // healthCheck还为发现当前connection出现错误，才会发布一个重连消息
                        switchServerAsync();
                    }
                } else {
                    log.warn("连接【{}】StreamObserver.onError，忽略，isRunning:【{}】，isAbandon：【{}】", grpcConn.getConnectionId(), isRunning, isAbandon);
                }

            }

            @Override
            public void onCompleted() {
                boolean isRunning = isRunning();
                boolean isAbandon = grpcConn.isAbandon();
                if (isRunning && !isAbandon) {
                    log.error("StreamObserver.onCompleted");
                    if (rpcClientStatus.compareAndSet(RpcClientStatus.RUNNING, RpcClientStatus.UNHEALTHY)) {
                        // healthCheck还为发现当前connection出现错误，才会发布一个重连消息
                        switchServerAsync();
                    }
                } else {
                    log.warn("连接【{}】StreamObserver.onCompleted，忽略，isRunning:【{}】，isAbandon：【{}】", grpcConn.getConnectionId(), isRunning, isAbandon);
                }
            }
        });

    }

    private void sendResponse(BiStreamDTO dto) {
        try {
            currentConnection.sendResponse(dto);
        } catch (Exception e) {
            log.error(e.getMessage(), e);
        }
    }


    /**
     * 服务端健康检查，检查是否可以连接到服务端
     * @return
     */
    private boolean healthCheck() {
        if (this.currentConnection == null) {
            return false;
        }

        NormalDTO request = NormalDTO.newBuilder().setMessage(HEALTH_CHECK).build();
        try {
            this.currentConnection.request(request, 3000L);
            log.info("健康检查成功");
            return true;
        } catch (Exception e) {
            // ignore
            return false;
        }

    }

    /**
     * 初始化配置项
     */
    private void initConfig() {
        // 1
        clientEventExecutor = new ScheduledThreadPoolExecutor(1, r -> {
            Thread t = new Thread(r);
            t.setName("com.nbb.iot.client.remote.worker");
            t.setDaemon(true);
            return t;
        });

        // 2
        int threadNumber = Runtime.getRuntime().availableProcessors() * 8;
        grpcExecutor = new ThreadPoolExecutor(threadNumber, threadNumber, 10L, TimeUnit.SECONDS,
                new LinkedBlockingQueue<>(10000),
                new ThreadFactoryBuilder().setDaemon(true).setNamePrefix("nbb-grpc-client-executor-%d")
                        .build());
        grpcExecutor.allowCoreThreadTimeOut(true);


    }




    @Override
    public void afterPropertiesSet() {
        this.initConfig();
        rpcClientStatus.compareAndSet(RpcClientStatus.WAIT_INIT, RpcClientStatus.INITIALIZED);
        this.start();
    }

    /**
     * 检验客户端正常运行中
     */
    public boolean isRunning() {
        return this.rpcClientStatus.get() == RpcClientStatus.RUNNING;
    }

    /**
     * 检验客户端是否关闭
     */
    public boolean isShutdown() {
        return this.rpcClientStatus.get() == RpcClientStatus.SHUTDOWN;
    }

    /**
     * 关闭客户端
     */
    public void shutdown() {
        log.info("关闭grpc客户端");
        rpcClientStatus.set(RpcClientStatus.SHUTDOWN);

        log.info("关闭服务健康检查线程池");
        if (clientEventExecutor != null) {
            clientEventExecutor.shutdown();
        }

        currentConnection.close();
    }

    class ReconnectContext {
        boolean onNormalRequestFail;

        public ReconnectContext(boolean onNormalRequestFail) {
            this.onNormalRequestFail = onNormalRequestFail;
        }
    }
}
