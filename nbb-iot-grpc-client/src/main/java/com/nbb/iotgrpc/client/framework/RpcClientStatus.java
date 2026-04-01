package com.nbb.iotgrpc.client.framework;

/**
 * 客户端状态枚举
 * @author 胡鹏
 */
public enum RpcClientStatus {

    /**
     * 等待初始化
     */
    WAIT_INIT(0, "等待初始化服务列表工厂..."),

    /**
     * 已完成初始化
     */
    INITIALIZED(1, "服务列表工厂已就绪，等待启动..."),

    /**
     * 启动中
     */
    STARTING(2, "客户端已开始启动，等待与服务端建立连接..."),

    /**
     * 状态异常（非健康）
     */
    UNHEALTHY(3, "客户端状态异常，可能被服务端关闭，正在重连中"),

    /**
     * 运行中
     */
    RUNNING(4, "客户端正常运行"),

    /**
     * 已关闭
     */
    SHUTDOWN(5, "客户端已关闭");

    // 状态编码
    int status;

    // 状态描述
    String desc;

    /**
     * 构造方法
     * @param status 状态编码
     * @param desc 状态描述
     */
    RpcClientStatus(int status, String desc) {
        this.status = status;
        this.desc = desc;
    }
}
