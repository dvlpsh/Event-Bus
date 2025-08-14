package com.eventbus.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class ClusterManager implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(ClusterManager.class);
    
    private final String brokerId;
    private final String host;
    private final int port;
    private final Map<String, BrokerInfo> clusterNodes;
    private final Path clusterMetadataFile;
    private final ScheduledExecutorService scheduler;
    private volatile boolean isLeader = false;
    private volatile String currentLeader = null;
    
    public ClusterManager(String brokerId, String host, int port, String logDir) {
        this.brokerId = brokerId;
        this.host = host;
        this.port = port;
        this.clusterNodes = new ConcurrentHashMap<>();
        this.clusterMetadataFile = Paths.get(logDir, "cluster-metadata.properties");
        this.scheduler = Executors.newScheduledThreadPool(2);
        
        // Add self to cluster
        addBroker(brokerId, host, port);
        loadClusterMetadata();
        
        // Start heartbeat and leader election
        startHeartbeat();
        startLeaderElection();
        
        logger.info("ClusterManager initialized for broker {} at {}:{}", brokerId, host, port);
    }
    
    public void addBroker(String brokerId, String host, int port) {
        BrokerInfo brokerInfo = new BrokerInfo(brokerId, host, port);
        clusterNodes.put(brokerId, brokerInfo);
        
        saveClusterMetadata();
        logger.info("Added broker {} to cluster at {}:{}", brokerId, host, port);
    }
    
    public void removeBroker(String brokerId) {
        BrokerInfo removed = clusterNodes.remove(brokerId);
        if (removed != null) {
            saveClusterMetadata();
            logger.info("Removed broker {} from cluster", brokerId);
            
            // If the removed broker was the leader, trigger leader election
            if (brokerId.equals(currentLeader)) {
                currentLeader = null;
                electLeader();
            }
        }
    }
    
    public BrokerInfo getBrokerInfo(String brokerId) {
        return clusterNodes.get(brokerId);
    }
    
    public Set<String> getAllBrokers() {
        return new HashSet<>(clusterNodes.keySet());
    }
    
    public List<BrokerInfo> getAliveBrokers() {
        List<BrokerInfo> aliveBrokers = new ArrayList<>();
        long currentTime = System.currentTimeMillis();
        
        for (BrokerInfo broker : clusterNodes.values()) {
            if (currentTime - broker.getLastHeartbeat() < 30000) { // 30 seconds timeout
                aliveBrokers.add(broker);
            }
        }
        
        return aliveBrokers;
    }
    
    public boolean isLeader() {
        return isLeader;
    }
    
    public String getLeader() {
        return currentLeader;
    }
    
    public void electLeader() {
        List<BrokerInfo> aliveBrokers = getAliveBrokers();
        if (aliveBrokers.isEmpty()) {
            logger.warn("No alive brokers found for leader election");
            return;
        }
        
        // Simple leader election: choose broker with lowest ID among alive brokers
        aliveBrokers.sort(Comparator.comparing(BrokerInfo::getBrokerId));
        String newLeader = aliveBrokers.get(0).getBrokerId();
        
        if (!Objects.equals(newLeader, currentLeader)) {
            currentLeader = newLeader;
            isLeader = brokerId.equals(newLeader);
            
            logger.info("Leader elected: {} (isLeader: {})", newLeader, isLeader);
            
            if (isLeader) {
                onBecomeLeader();
            }
        }
    }
    
    private void onBecomeLeader() {
        logger.info("Became cluster leader, initializing leader responsibilities");
        // TODO: Initialize partition assignments, coordinate replication, etc.
    }
    
    public void updateHeartbeat(String brokerId) {
        BrokerInfo broker = clusterNodes.get(brokerId);
        if (broker != null) {
            broker.updateHeartbeat();
        }
    }
    
    private void startHeartbeat() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                updateHeartbeat(brokerId);
                logger.debug("Updated heartbeat for broker {}", brokerId);
            } catch (Exception e) {
                logger.error("Error updating heartbeat", e);
            }
        }, 0, 5, TimeUnit.SECONDS);
    }
    
    private void startLeaderElection() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                electLeader();
            } catch (Exception e) {
                logger.error("Error during leader election", e);
            }
        }, 10, 10, TimeUnit.SECONDS);
    }
    
    private void loadClusterMetadata() {
        if (!Files.exists(clusterMetadataFile)) {
            logger.debug("No existing cluster metadata file found");
            return;
        }
        
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(clusterMetadataFile.toFile())) {
            props.load(fis);
            
            for (String brokerId : props.stringPropertyNames()) {
                String[] parts = props.getProperty(brokerId).split(":");
                if (parts.length >= 2) {
                    String host = parts[0];
                    int port = Integer.parseInt(parts[1]);
                    
                    if (!this.brokerId.equals(brokerId)) {
                        addBroker(brokerId, host, port);
                    }
                }
            }
            
            logger.info("Loaded cluster metadata with {} brokers", clusterNodes.size());
            
        } catch (IOException | NumberFormatException e) {
            logger.error("Failed to load cluster metadata from {}", clusterMetadataFile, e);
        }
    }
    
    private void saveClusterMetadata() {
        Properties props = new Properties();
        
        for (BrokerInfo broker : clusterNodes.values()) {
            props.setProperty(broker.getBrokerId(), broker.getHost() + ":" + broker.getPort());
        }
        
        try {
            Files.createDirectories(clusterMetadataFile.getParent());
            try (FileOutputStream fos = new FileOutputStream(clusterMetadataFile.toFile())) {
                props.store(fos, "Event Bus Cluster Metadata");
            }
            
            logger.debug("Saved cluster metadata to {}", clusterMetadataFile);
            
        } catch (IOException e) {
            logger.error("Failed to save cluster metadata to {}", clusterMetadataFile, e);
        }
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Shutting down ClusterManager...");
        
        if (scheduler != null) {
            scheduler.shutdown();
            try {
                if (!scheduler.awaitTermination(5, TimeUnit.SECONDS)) {
                    scheduler.shutdownNow();
                }
            } catch (InterruptedException e) {
                scheduler.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        logger.info("ClusterManager shutdown complete");
    }
    
    public static class BrokerInfo {
        private final String brokerId;
        private final String host;
        private final int port;
        private volatile long lastHeartbeat;
        
        public BrokerInfo(String brokerId, String host, int port) {
            this.brokerId = brokerId;
            this.host = host;
            this.port = port;
            this.lastHeartbeat = System.currentTimeMillis();
        }
        
        public String getBrokerId() { return brokerId; }
        public String getHost() { return host; }
        public int getPort() { return port; }
        public long getLastHeartbeat() { return lastHeartbeat; }
        
        public void updateHeartbeat() {
            this.lastHeartbeat = System.currentTimeMillis();
        }
        
        public boolean isAlive() {
            return System.currentTimeMillis() - lastHeartbeat < 30000; // 30 seconds
        }
        
        @Override
        public String toString() {
            return "BrokerInfo{" +
                    "brokerId='" + brokerId + '\'' +
                    ", host='" + host + '\'' +
                    ", port=" + port +
                    ", lastHeartbeat=" + lastHeartbeat +
                    '}';
        }
    }
}