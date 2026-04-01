package com.nbb.iotgrpc.client.framework;

import com.google.common.util.concurrent.ListenableFuture;
import com.nbb.iotgrpc.api.BiStreamDTO;
import com.nbb.iotgrpc.api.NormalDTO;
import com.nbb.iotgrpc.api.NormalServiceGrpc.NormalServiceFutureStub;
import com.nbb.iotgrpc.api.NormalVO;
import io.grpc.ManagedChannel;
import io.grpc.stub.StreamObserver;

import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

/**
 * @author 胡鹏
 */
public class IotGrpcConnection {

    /** 当前connection是否已废弃 */
    private boolean abandon = false;

    private String connectionId;

    private String serverIp;

    private int serverPort;

    private Executor executor;

    /** grpc 通道 */
    protected ManagedChannel channel;
    /** 向服务端发送简单rpc的对象 */
    protected NormalServiceFutureStub grpcFutureServiceStub;
    /** 向服务端发送双向流rpc的对象 */
    protected StreamObserver<BiStreamDTO> payloadStreamObserver;

    public IotGrpcConnection(String serverIp, int serverPort, Executor executor) {
        this.serverIp = serverIp;
        this.serverPort = serverPort;
        this.executor = executor;
    }

    public String getConnectionId() {
        return connectionId;
    }

    public void setConnectionId(String connectionId) {
        this.connectionId = connectionId;
    }

    public void setPayloadStreamObserver(StreamObserver<BiStreamDTO> payloadStreamObserver) {
        this.payloadStreamObserver = payloadStreamObserver;
    }


    public void setChannel(ManagedChannel channel) {
        this.channel = channel;
    }

    public void setGrpcFutureServiceStub(NormalServiceFutureStub grpcFutureServiceStub) {
        this.grpcFutureServiceStub = grpcFutureServiceStub;
    }

    public boolean isAbandon() {
        return abandon;
    }

    public void setAbandon(boolean abandon) {
        this.abandon = abandon;
    }

    public void sendRequest(BiStreamDTO dto) {
        payloadStreamObserver.onNext(dto);
    }

    public void sendResponse(BiStreamDTO dto) {
        payloadStreamObserver.onNext(dto);
    }

    public NormalVO request(NormalDTO request, long timeouts) {
        ListenableFuture<NormalVO> requestFuture = grpcFutureServiceStub.sendMessage(request);
        NormalVO grpcResponse;
        try {
            grpcResponse = requestFuture.get(timeouts, TimeUnit.MILLISECONDS);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }

        return grpcResponse;
    }


    public void close() {
        if (this.payloadStreamObserver != null) {
            try {
                payloadStreamObserver.onCompleted();
            } catch (Throwable throwable) {
                //ignore.
            }
        }

        if (this.channel != null && !channel.isShutdown()) {
            try {
                this.channel.shutdownNow();
            } catch (Throwable throwable) {
                //ignore.
            }
        }
    }
}
