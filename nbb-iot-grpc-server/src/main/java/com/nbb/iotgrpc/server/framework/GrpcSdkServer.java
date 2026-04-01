package com.nbb.iotgrpc.server.framework;

import com.nbb.iotgrpc.api.BiStreamDTO;
import com.nbb.iotgrpc.api.BiStreamVO;
import com.nbb.iotgrpc.api.NormalDTO;
import com.nbb.iotgrpc.api.NormalVO;
import com.nbb.iotgrpc.server.service.BiStreamServiceImpl;
import com.nbb.iotgrpc.server.service.NormalServiceImpl;
import com.nbb.iotgrpc.server.utils.GlobalExecutor;
import io.grpc.*;
import io.grpc.MethodDescriptor.MethodType;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.protobuf.ProtoUtils;
import io.grpc.stub.ServerCalls;
import io.grpc.stub.StreamObserver;
import io.grpc.util.MutableHandlerRegistry;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.DisposableBean;
import org.springframework.beans.factory.InitializingBean;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Component;

import java.util.Collections;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static com.nbb.iotgrpc.server.framework.GrpcServerConstants.DEFAULT_GRPC_MAX_INBOUND_MSG_SIZE;

/**
 * @author 胡鹏
 */
@Slf4j
@Component
public class GrpcSdkServer implements InitializingBean, DisposableBean {

    @Autowired
    private NormalServiceImpl normalService;

    @Autowired
    private BiStreamServiceImpl biStreamService;

    @Autowired
    private ConnectionManager connectionManager;

    private Server server;


    public void start() throws Exception {
        log.info("grpc服务[{}]启动中。。。。。。", getServicePort());
        startServer();
        log.info("grpc服务[{}]启动成功！！！！！！", getServicePort());

        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            log.info("grpc服务正在停止。。。。。。");
            try {
                log.info("grpc服务停止成功！！！！！！");
            } catch (Exception e) {
                log.info("grpc服务停止失败~~~~~~");
            }
        }));
    }

    protected void startServer() throws Exception {
        MutableHandlerRegistry handlerRegistry = new MutableHandlerRegistry();
        addServices(handlerRegistry, getSeverInterceptors().toArray(new ServerInterceptor[0]));
        NettyServerBuilder builder = NettyServerBuilder.forPort(9001).executor(GlobalExecutor.sdkRpcExecutor);


        for (ServerTransportFilter each : getServerTransportFilters()) {
            builder.addTransportFilter(each);
        }

        server = builder.maxInboundMessageSize(DEFAULT_GRPC_MAX_INBOUND_MSG_SIZE)
                .fallbackHandlerRegistry(handlerRegistry)
                .compressorRegistry(CompressorRegistry.getDefaultInstance())
                .decompressorRegistry(DecompressorRegistry.getDefaultInstance())
                // 定义服务端主动发送 PING 保活包的间隔：如果在这段时间内，连接上没有任何数据收发（既没有客户端请求，也没有服务端响应），服务端就会主动向客户端发送一个 PING 帧，用来探测连接是否还存活。
                .keepAliveTime(2 * 60 * 60, TimeUnit.SECONDS)
                // 发 PING 后如果 2 小时 内收不到客户端的 ACK 响应，就认为连接已断开，服务端会主动关闭这个连接。
                .keepAliveTimeout(2 * 60 * 60, TimeUnit.SECONDS)
                // 服务端设定的 “客户端保活请求最小间隔阈值”。客户端发送的保活 PING 包，两次之间的间隔不能小于这个值，否则服务端会判定为 “过于频繁的保活”，直接拒绝该 PING 包（返回 GOAWAY 帧），甚至断开连接。
                .permitKeepAliveTime(5 * 60, TimeUnit.SECONDS)
                .build();

        server.start();
    }

    protected void stopServer() {
        if (server != null) {
            server.shutdownNow();
        }
    }

    private void addServices(MutableHandlerRegistry handlerRegistry, ServerInterceptor... serverInterceptor) {
        // 普通服务的元数据描述
        MethodDescriptor<NormalDTO, NormalVO> normalMethod = MethodDescriptor.<NormalDTO, NormalVO>newBuilder()
                .setType(MethodType.UNARY)
                .setFullMethodName(
                        MethodDescriptor.generateFullMethodName(
                                GrpcServerConstants.NORMAL_SERVICE_NAME,
                                GrpcServerConstants.NORMAL_METHOD_NAME))
                .setRequestMarshaller(ProtoUtils.marshaller(NormalDTO.getDefaultInstance()))
                .setResponseMarshaller(ProtoUtils.marshaller(NormalVO.getDefaultInstance()))
                .build();

        // 普通服务实现
        final ServerCallHandler<NormalDTO, NormalVO> normalHandler = ServerCalls.asyncUnaryCall(this::handleCommonRequest);

        // 封装普通服务定义（普通服务的元数据描述 + 普通服务实现）
        final ServerServiceDefinition serviceDefOfUnaryPayload = ServerServiceDefinition
                .builder(GrpcServerConstants.NORMAL_SERVICE_NAME)
                .addMethod(normalMethod, normalHandler)
                .build();

        // 注册普通服务
        handlerRegistry.addService(ServerInterceptors.intercept(serviceDefOfUnaryPayload, serverInterceptor));


        // 双向流服务的元数据描述
        final MethodDescriptor<BiStreamDTO, BiStreamVO> biStreamMethod = MethodDescriptor.<BiStreamDTO, BiStreamVO>newBuilder()
                .setType(MethodType.BIDI_STREAMING)
                .setFullMethodName(
                        MethodDescriptor.generateFullMethodName(
                                GrpcServerConstants.BI_STREAM_SERVICE_NAME,
                                GrpcServerConstants.BI_STREAM_METHOD_NAME))
                .setRequestMarshaller(ProtoUtils.marshaller(BiStreamDTO.getDefaultInstance()))
                .setResponseMarshaller(ProtoUtils.marshaller(BiStreamVO.getDefaultInstance()))
                .build();

        // 双向流服务实现
        final ServerCallHandler<BiStreamDTO, BiStreamVO> biStreamHandler = ServerCalls.asyncBidiStreamingCall(
                (responseObserver) -> biStreamService.sendMessage(responseObserver));

        // 封装双向流服务定义（双向流服务的元数据描述 + 双向流服务实现）
        final ServerServiceDefinition serviceDefOfBiStream = ServerServiceDefinition
                .builder(GrpcServerConstants.BI_STREAM_SERVICE_NAME)
                .addMethod(biStreamMethod, biStreamHandler)
                .build();

        // 注册双向流服务
        handlerRegistry.addService(ServerInterceptors.intercept(serviceDefOfBiStream, serverInterceptor));
    }


    protected void handleCommonRequest(NormalDTO request, StreamObserver<NormalVO> responseObserver) {
        normalService.sendMessage(request, responseObserver);
    }



    protected List<ServerInterceptor> getSeverInterceptors() {
        return Collections.singletonList(new GrpcConnectionInterceptor());
    }

    protected List<ServerTransportFilter> getServerTransportFilters() {
        return Collections.singletonList(new AddressTransportFilter(connectionManager));
    }

    public int getServicePort() {
        return 9001;
    }

    @Override
    public void afterPropertiesSet() throws Exception {
        this.start();
    }

    @Override
    public void destroy() {
        this.stopServer();
    }
}
