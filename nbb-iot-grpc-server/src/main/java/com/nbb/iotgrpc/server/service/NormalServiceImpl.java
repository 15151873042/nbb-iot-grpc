package com.nbb.iotgrpc.server.service;

import com.nbb.iotgrpc.api.NormalDTO;
import com.nbb.iotgrpc.api.NormalServiceGrpc;
import com.nbb.iotgrpc.api.NormalVO;
import com.nbb.iotgrpc.server.framework.GrpcServerConstants;
import io.grpc.stub.StreamObserver;
import org.springframework.stereotype.Service;

import static com.nbb.iotgrpc.api.GrpcApiConstants.HEALTH_CHECK;
import static com.nbb.iotgrpc.api.GrpcApiConstants.SERVER_CHECK;

/**
 * 接收客户端发送的普通请求
 * @author 胡鹏
 */
@Service
public class NormalServiceImpl extends NormalServiceGrpc.NormalServiceImplBase{

    @Override
    public void sendMessage(NormalDTO request, StreamObserver<NormalVO> responseObserver) {

        // server check
        if (SERVER_CHECK.equals(request.getMessage())) {
            String connectId = GrpcServerConstants.CONTEXT_KEY_CONN_ID.get();
            NormalVO response = NormalVO.newBuilder().setMessage(connectId).build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }

        if (HEALTH_CHECK.equals(request.getMessage())) {
            NormalVO response = NormalVO.newBuilder().setMessage("success").build();
            responseObserver.onNext(response);
            responseObserver.onCompleted();
            return;
        }


        // 1. 接收客户端请求参数
        String text = request.getMessage();

        // 2. 业务逻辑处理
        String message = "Hello, " + text;

        // 3. 构建响应并返回
        NormalVO response = NormalVO.newBuilder()
                .setMessage(message)
                .build();

        // 发送响应给客户端
        responseObserver.onNext(response);
        // 标识响应完成（必须调用）
        responseObserver.onCompleted();
    }
}
