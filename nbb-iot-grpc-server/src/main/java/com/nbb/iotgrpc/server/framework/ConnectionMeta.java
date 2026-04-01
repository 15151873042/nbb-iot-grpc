package com.nbb.iotgrpc.server.framework;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * @author 胡鹏
 */
@Data
@AllArgsConstructor
@NoArgsConstructor
public class ConnectionMeta {

    /**
     * Identify Unique connectionId.
     */
    String connectionId;

    /**
     * Remote IP Address.
     */
    String remoteIp;

    /**
     * Remote IP Port.
     */
    int remotePort;
}
