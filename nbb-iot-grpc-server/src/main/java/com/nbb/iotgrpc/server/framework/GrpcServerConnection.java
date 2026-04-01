package com.nbb.iotgrpc.server.framework;

import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import lombok.extern.slf4j.Slf4j;

/**
 * @author 胡鹏
 */
@Slf4j
public class GrpcServerConnection {

    private ConnectionMeta metaInfo;

    private StreamObserver streamObserver;

    private Channel channel;

    public GrpcServerConnection(ConnectionMeta metaInfo, StreamObserver streamObserver, Channel channel) {
        this.metaInfo = metaInfo;
        this.streamObserver = streamObserver;
        this.channel = channel;
    }

    public boolean isConnected() {
        return channel != null && channel.isOpen() && channel.isActive();
    }

    public ConnectionMeta getMetaInfo() {
        return metaInfo;
    }

    public void close() {
        String connectionId = null;

        try {
            connectionId = getMetaInfo().getConnectionId();

            try {
                closeBiStream();
            } catch (Throwable e) {
                log.warn("【{}】连接关闭 双向流出现异常: {}", connectionId, e);
            }
            channel.close();

        } catch (Exception e) {
            log.warn("【{}】连接关闭出现异常: 【{}】", connectionId, e);
        }
    }

    private void closeBiStream() {
        if (streamObserver instanceof ServerCallStreamObserver) {
            ServerCallStreamObserver serverCallStreamObserver = ((ServerCallStreamObserver) streamObserver);
            if (!serverCallStreamObserver.isCancelled()) {
                serverCallStreamObserver.onCompleted();
            }
        }
    }
}
