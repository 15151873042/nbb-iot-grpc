package com.nbb.iotgrpc.server.service;

import com.google.errorprone.annotations.Var;
import com.nbb.iotgrpc.api.*;
import com.nbb.iotgrpc.server.framework.ConnectionManager;
import com.nbb.iotgrpc.server.framework.ConnectionMeta;
import com.nbb.iotgrpc.server.framework.GrpcServerConnection;
import com.nbb.iotgrpc.server.framework.GrpcServerConstants;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import io.grpc.stub.ServerCallStreamObserver;
import io.grpc.stub.StreamObserver;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import static com.nbb.iotgrpc.api.GrpcApiConstants.*;
import static com.nbb.iotgrpc.server.framework.GrpcServerConstants.*;

/**
 * 双向流grpc
 * @author 胡鹏
 */
@Service
public class BiStreamServiceImpl extends BiStreamServiceGrpc.BiStreamServiceImplBase{

    @Autowired
    ConnectionManager connectionManager;

    @Override
    public StreamObserver<BiStreamDTO> sendMessage(StreamObserver<BiStreamVO> responseObserver) {

        StreamObserver<BiStreamDTO> streamObserver = new StreamObserver<BiStreamDTO>() {

            final String connectionId = CONTEXT_KEY_CONN_ID.get();
            String remoteIp = CONTEXT_KEY_CONN_REMOTE_IP.get();
            final int remotePort = CONTEXT_KEY_CONN_REMOTE_PORT.get();



            @Override
            public void onNext(BiStreamDTO dto) {
                if (CONNECTION_SETUP_REQUEST.equals(dto.getMessage())) {

                    ConnectionMeta metaInfo = new ConnectionMeta(connectionId, remoteIp, remotePort);
                    GrpcServerConnection connection = new GrpcServerConnection(metaInfo, responseObserver,
                            CONTEXT_KEY_CHANNEL.get());

                    boolean registrySuccess = connectionManager.register(connectionId, connection);
                    if (!registrySuccess) {
                        connection.close();
                    }
                }

            }

            @Override
            public void onError(Throwable t) {
                ServerCallStreamObserver serverCallStreamObserver = (ServerCallStreamObserver) responseObserver;
                if (serverCallStreamObserver.isCancelled()) {
                    return;
                }
                try {
                    serverCallStreamObserver.onCompleted();
                } catch (Throwable throwable) {
                    //ignore
                }
            }

            @Override
            public void onCompleted() {
                ServerCallStreamObserver serverCallStreamObserver = (ServerCallStreamObserver) responseObserver;
                if (serverCallStreamObserver.isCancelled()) {
                    return;
                }
                try {
                    serverCallStreamObserver.onCompleted();
                } catch (Throwable throwable) {
                    //ignore
                }
            }
        };

        return streamObserver;
    }
}
