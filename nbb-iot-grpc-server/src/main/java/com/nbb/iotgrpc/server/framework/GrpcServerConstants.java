package com.nbb.iotgrpc.server.framework;

import io.grpc.Attributes;
import io.grpc.Context;
import io.grpc.netty.shaded.io.netty.channel.Channel;

/**
 * @author 胡鹏
 */
public class GrpcServerConstants {

    static final Attributes.Key<String> ATTR_TRANS_KEY_CONN_ID = Attributes.Key.create("conn_id");

    static final Attributes.Key<String> ATTR_TRANS_KEY_REMOTE_IP = Attributes.Key.create("remote_ip");

    static final Attributes.Key<Integer> ATTR_TRANS_KEY_REMOTE_PORT = Attributes.Key.create("remote_port");

    static final Attributes.Key<Integer> ATTR_TRANS_KEY_LOCAL_PORT = Attributes.Key.create("local_port");

    public static final Context.Key<String> CONTEXT_KEY_CONN_ID = Context.key("conn_id");

    public static final Context.Key<String> CONTEXT_KEY_CONN_REMOTE_IP = Context.key("remote_ip");

    public static final Context.Key<Integer> CONTEXT_KEY_CONN_REMOTE_PORT = Context.key("remote_port");

    public static final Context.Key<Integer> CONTEXT_KEY_CONN_LOCAL_PORT = Context.key("local_port");

    public static final Context.Key<Channel> CONTEXT_KEY_CHANNEL = Context.key("ctx_channel");


    static final String NORMAL_SERVICE_NAME = "com.nbb.iotgrpc.api.NormalService";

    static final String NORMAL_METHOD_NAME = "sendMessage";

    static final String BI_STREAM_SERVICE_NAME = "com.nbb.iotgrpc.api.BiStreamService";

    static final String BI_STREAM_METHOD_NAME = "sendMessage";

    static final int DEFAULT_GRPC_MAX_INBOUND_MSG_SIZE = 10 * 1024 * 1024;



}
