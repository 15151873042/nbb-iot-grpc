package com.nbb.iotgrpc.server.framework;

import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * @author 胡鹏
 */
@Slf4j
@Component
public class ConnectionManager {

    Map<String, GrpcServerConnection> connections = new ConcurrentHashMap<>();

    private Map<String, AtomicInteger> connectionForClientIp = new ConcurrentHashMap<>(16);


    public synchronized boolean register(String connectionId, GrpcServerConnection connection) {

        if (connection.isConnected()) {
            if (connections.containsKey(connectionId)) {
                return true;
            }

            connections.put(connectionId, connection);

            String remoteIp = connection.getMetaInfo().getRemoteIp();
            connectionForClientIp.computeIfAbsent(remoteIp, k -> new AtomicInteger(0)).getAndIncrement();

            log.info("新连接已注册，connectionId为：【{}】", connectionId);
            return true;

        }
        return false;
    }

    public synchronized void unregister(String connectionId) {
        GrpcServerConnection remove = this.connections.remove(connectionId);
        if (remove != null) {
            String clientIp = remove.getMetaInfo().getRemoteIp();
            AtomicInteger atomicInteger = connectionForClientIp.get(clientIp);
            if (atomicInteger != null) {
                int count = atomicInteger.decrementAndGet();
                if (count <= 0) {
                    connectionForClientIp.remove(clientIp);
                }
            }
            remove.close();
            log.info("连接已取消注册，connectionId为：【{}】", connectionId);
        }
    }
}
