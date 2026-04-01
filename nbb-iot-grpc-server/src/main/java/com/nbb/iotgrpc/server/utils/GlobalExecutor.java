package com.nbb.iotgrpc.server.utils;

import cn.hutool.core.thread.ThreadFactoryBuilder;

import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

/**
 * @author 胡鹏
 */
public class GlobalExecutor {

    public static final ThreadPoolExecutor sdkRpcExecutor = new ThreadPoolExecutor(
            128,
            128, 60L, TimeUnit.SECONDS,
            new LinkedBlockingQueue<>(16384),
            new ThreadFactoryBuilder().setDaemon(true).setNamePrefix("iot-grpc-executor-%d").build());
}
