package com.nbb.iotgrpc.server.framework;

import cn.hutool.core.util.StrUtil;
import io.grpc.Attributes;
import io.grpc.Grpc;
import io.grpc.ServerTransportFilter;
import lombok.extern.slf4j.Slf4j;

import java.net.InetSocketAddress;

import static com.nbb.iotgrpc.server.framework.GrpcServerConstants.*;

/**
 * 执行顺序：ServerTransportFilter 在连接建立时先执行，之后每一次 RPC 调用才会触发 ServerInterceptor；
 * 粒度差异：一个连接上可能有多次 RPC 调用，ServerTransportFilter 只在连接建立 / 关闭时执行两次，而 ServerInterceptor 每次 RPC 都会执行
 * 能力边界：ServerTransportFilter 无法干预单个 RPC 的执行（比如不能终止某次 RPC），而 ServerInterceptor 可以直接终止 RPC 调用（如权限校验失败时返回错误）
 * @author 胡鹏
 */
@Slf4j
public class AddressTransportFilter extends ServerTransportFilter {

    private final ConnectionManager connectionManager;

    public AddressTransportFilter(ConnectionManager connectionManager) {
        this.connectionManager = connectionManager;
    }

    /**
     * 连接建立时回调
     * 由同一个 ManagedChannel 实例创建的 Stub 对象，仅会触发一次回调
     */
    @Override
    public Attributes transportReady(Attributes transportAttrs) {
        // 当前客户端连接对应的ip和port
        InetSocketAddress remoteAddress = (InetSocketAddress) transportAttrs.get(Grpc.TRANSPORT_ATTR_REMOTE_ADDR);
        // 服务端自己的ip和port
        InetSocketAddress localAddress = (InetSocketAddress) transportAttrs.get(Grpc.TRANSPORT_ATTR_LOCAL_ADDR);
        String remoteIp = remoteAddress.getAddress().getHostAddress();
        int remotePort = remoteAddress.getPort();
        int localPort = localAddress.getPort();
        Attributes attrWrapper = transportAttrs.toBuilder()
                // 以「时间戳 + 客户端 IP + 客户端随机端口」的组合形式生成 connectionId，作为每一次客户端连接请求的唯一身份标识（客户端每次发起连接时，其端口号为随机分配）
                .set(ATTR_TRANS_KEY_CONN_ID, System.currentTimeMillis() + "_" + remoteIp + "_" + remotePort)
                .set(ATTR_TRANS_KEY_REMOTE_IP, remoteIp).set(ATTR_TRANS_KEY_REMOTE_PORT, remotePort)
                .set(ATTR_TRANS_KEY_LOCAL_PORT, localPort).build();

        String connectionId = attrWrapper.get(ATTR_TRANS_KEY_CONN_ID);
        log.info("新连接已建立，connectionId为：【{}】", connectionId);

        return attrWrapper;
    }

    /**
     * 连接关闭时回调
     */
    @Override
    public void transportTerminated(Attributes transportAttrs) {
        String connectionId = null;
        try {
            connectionId = transportAttrs.get(ATTR_TRANS_KEY_CONN_ID);
        } catch (Exception e) {
            // Ignore
        }
        if (StrUtil.isNotBlank(connectionId)) {
            log.info("连接传输终止，connectionId为：【{}】", connectionId);
            connectionManager.unregister(connectionId);
        }
    }
}
