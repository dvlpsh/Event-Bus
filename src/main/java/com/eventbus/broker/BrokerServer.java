package com.eventbus.broker;

import com.eventbus.cluster.ClusterManager;
import com.eventbus.cluster.MetadataManager;
import com.eventbus.network.SocketServer;
import com.eventbus.replication.ReplicaManager;
import com.eventbus.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.Properties;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class BrokerServer implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(BrokerServer.class);
    
    private final Properties config;
    private final String brokerId;
    private final String host;
    private final int port;
    
    private LogManager logManager;
    private TopicManager topicManager;
    private PartitionManager partitionManager;
    private ClusterManager clusterManager;
    private MetadataManager metadataManager;
    private ReplicaManager replicaManager;
    private RequestHandler requestHandler;
    private SocketServer socketServer;
    private ScheduledExecutorService scheduler;
    
    public BrokerServer(Properties config) {
        this.config = config;
        this.brokerId = config.getProperty("broker.id", "0");
        this.host = config.getProperty("broker.host", "localhost");
        this.port = Integer.parseInt(config.getProperty("broker.port", "9092"));
    }
    
    public void start() throws Exception {
        logger.info("Starting Event Bus Broker (ID: {})", brokerId);
        
        // Initialize components
        initializeLogManager();
        initializeTopicManager();
        initializePartitionManager();
        initializeClusterManager();
        initializeMetadataManager();
        initializeReplicaManager();
        initializeRequestHandler();
        initializeNetworking();
        initializeScheduler();
        
        // Start server
        socketServer.start();
        
        logger.info("Event Bus Broker started successfully on {}:{}", host, port);
    }
    
    private void initializeLogManager() throws IOException {
        String logDir = config.getProperty("log.dir", "/tmp/event-bus-logs");
        long segmentSize = Long.parseLong(config.getProperty("log.segment.bytes", "1073741824"));
        long retentionHours = Long.parseLong(config.getProperty("log.retention.hours", "168"));
        long retentionMs = retentionHours * 60 * 60 * 1000;
        
        this.logManager = new LogManager(logDir, segmentSize, retentionMs);
        logger.info("LogManager initialized with directory: {}", logDir);
    }
    
    private void initializeTopicManager() {
        String logDir = config.getProperty("log.dir", "/tmp/event-bus-logs");
        int defaultPartitions = Integer.parseInt(config.getProperty("num.partitions", "1"));
        int defaultReplicationFactor = Integer.parseInt(config.getProperty("default.replication.factor", "1"));
        
        this.topicManager = new TopicManager(logDir, defaultPartitions, defaultReplicationFactor);
        logger.info("TopicManager initialized");
    }
    
    private void initializePartitionManager() {
        this.partitionManager = new PartitionManager(brokerId);
        logger.info("PartitionManager initialized");
    }
    
    private void initializeClusterManager() throws IOException {
        String logDir = config.getProperty("log.dir", "/tmp/event-bus-logs");
        this.clusterManager = new ClusterManager(brokerId, host, port, logDir);
        logger.info("ClusterManager initialized");
    }
    
    private void initializeMetadataManager() {
        this.metadataManager = new MetadataManager(brokerId, topicManager, partitionManager, clusterManager);
        logger.info("MetadataManager initialized");
    }
    
    private void initializeReplicaManager() {
        this.replicaManager = new ReplicaManager(brokerId, logManager, partitionManager, clusterManager);
        logger.info("ReplicaManager initialized");
    }
    
    private void initializeRequestHandler() {
        this.requestHandler = new RequestHandler(logManager, topicManager, partitionManager, brokerId);
        logger.info("RequestHandler initialized");
    }
    
    private void initializeNetworking() {
        this.socketServer = new SocketServer(host, port, requestHandler);
        logger.info("SocketServer initialized on {}:{}", host, port);
    }
    
    private void initializeScheduler() {
        this.scheduler = Executors.newScheduledThreadPool(2);
        
        // Schedule log cleanup every hour
        scheduler.scheduleAtFixedRate(
            this::performLogCleanup,
            1, 1, TimeUnit.HOURS
        );
        
        logger.info("Scheduler initialized");
    }
    
    private void performLogCleanup() {
        try {
            logger.debug("Performing log cleanup...");
            logManager.cleanupLogs();
        } catch (Exception e) {
            logger.error("Error during log cleanup", e);
        }
    }
    
    public void awaitTermination() throws InterruptedException {
        if (socketServer != null) {
            socketServer.awaitTermination();
        }
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Shutting down Event Bus Broker...");
        
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(10, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        if (replicaManager != null) {
            replicaManager.close();
        }
        
        if (metadataManager != null) {
            metadataManager.close();
        }
        
        if (clusterManager != null) {
            clusterManager.close();
        }
        
        if (socketServer != null) {
            socketServer.close();
        }
        
        if (logManager != null) {
            logManager.close();
        }
        
        logger.info("Event Bus Broker shutdown complete");
    }
    
    public String getBrokerId() {
        return brokerId;
    }
    
    public String getHost() {
        return host;
    }
    
    public int getPort() {
        return port;
    }
}