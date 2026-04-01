package com.nbb.iotgrpc.server.framework;

import cn.hutool.core.util.ReflectUtil;
import io.grpc.*;
import io.grpc.ServerCall.Listener;
import io.grpc.netty.shaded.io.netty.channel.Channel;
import lombok.extern.slf4j.Slf4j;

import static com.nbb.iotgrpc.server.framework.GrpcServerConstants.*;

/**
 * @author 胡鹏
 */
@Slf4j
public class GrpcConnectionInterceptor implements ServerInterceptor {
    @Override
    public <ReqT, RespT> Listener<ReqT> interceptCall(ServerCall<ReqT, RespT> call,
                                                      Metadata headers,
                                                      ServerCallHandler<ReqT, RespT> next) {
        Context current = Context.current();

        current = current
                .withValue(CONTEXT_KEY_CONN_ID, call.getAttributes().get(ATTR_TRANS_KEY_CONN_ID))
                .withValue(CONTEXT_KEY_CONN_REMOTE_IP, call.getAttributes().get(ATTR_TRANS_KEY_REMOTE_IP))
                .withValue(CONTEXT_KEY_CONN_REMOTE_PORT, call.getAttributes().get(ATTR_TRANS_KEY_REMOTE_PORT))
                .withValue(CONTEXT_KEY_CONN_LOCAL_PORT, call.getAttributes().get(ATTR_TRANS_KEY_LOCAL_PORT));

        if (BI_STREAM_SERVICE_NAME.equals(call.getMethodDescriptor().getServiceName())) {
            Channel internalChannel = this.getInternalChannel(call);
            current = current.withValue(CONTEXT_KEY_CHANNEL, internalChannel);
        }

        // 继续执行后续逻辑
        return Contexts.interceptCall(current, call, headers, next);
    }

    private Channel getInternalChannel(ServerCall serverCall) {
        // ServerCallImpl内部的stram对象
        Object stream = ReflectUtil.getFieldValue(serverCall, "stream");
        // NettyServerStream内部的writeQueue对象
        Object writeQueue = ReflectUtil.getFieldValue(stream, "writeQueue");
        // WriteQueue内部的channel对象
        Channel internalChannel = (Channel)ReflectUtil.getFieldValue(writeQueue, "channel");
        return internalChannel;
    }
}
