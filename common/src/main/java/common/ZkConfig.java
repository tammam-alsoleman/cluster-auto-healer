package common;

public class ZkConfig {
    public static final String ZOOKEEPER_ADDRESS = "192.168.98.208:2181";
    public static final int SESSION_TIMEOUT = 5000;

    // Root paths for the cluster components
    public static final String NODES_PARENT_PATH = "/nodes";
    public static final String WORKERS_PARENT_PATH = "/workers";
    public static final String TASKS_PARENT_PATH = "/tasks";

    // Shared log file path
    public static final String CLUSTER_LOG_FILE = "cluster_events.log";
}