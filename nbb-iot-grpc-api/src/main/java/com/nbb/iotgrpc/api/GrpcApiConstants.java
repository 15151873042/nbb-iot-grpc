package com.nbb.iotgrpc.api;

/**
 * @author 胡鹏
 */
public class GrpcApiConstants {

    public static final String SERVER_CHECK = "serverCheck";

    public static final String HEALTH_CHECK = "healthCheck";

    /** 双向grpc连接建立后，客户端初次发送的请求 */
    public static final String CONNECTION_SETUP_REQUEST = "ConnectionSetupRequest";
}
