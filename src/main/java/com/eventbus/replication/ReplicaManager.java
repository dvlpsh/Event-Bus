package com.eventbus.replication;

import com.eventbus.broker.PartitionManager;
import com.eventbus.cluster.ClusterManager;
import com.eventbus.protocol.Message;
import com.eventbus.storage.LogManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.*;

public class ReplicaManager implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(ReplicaManager.class);
    
    private final String brokerId;
    private final LogManager logManager;
    private final PartitionManager partitionManager;
    private final ClusterManager clusterManager;
    private final Map<String, ReplicationTask> replicationTasks;
    private final ScheduledExecutorService replicationExecutor;
    private final ExecutorService fetchExecutor;
    
    public ReplicaManager(String brokerId, LogManager logManager, 
                         PartitionManager partitionManager, ClusterManager clusterManager) {
        this.brokerId = brokerId;
        this.logManager = logManager;
        this.partitionManager = partitionManager;
        this.clusterManager = clusterManager;
        this.replicationTasks = new ConcurrentHashMap<>();
        this.replicationExecutor = Executors.newScheduledThreadPool(4);
        this.fetchExecutor = Executors.newFixedThreadPool(8);
        
        // Start replication monitoring
        startReplicationMonitoring();
        
        logger.info("ReplicaManager initialized for broker {}", brokerId);
    }
    
    public void startReplication(String topic, int partition, List<String> replicas) {
        String partitionKey = getPartitionKey(topic, partition);
        
        if (replicationTasks.containsKey(partitionKey)) {
            logger.debug("Replication already started for {}", partitionKey);
            return;
        }
        
        boolean isLeader = partitionManager.isPartitionLeader(topic, partition);
        ReplicationTask task = new ReplicationTask(topic, partition, replicas, isLeader);
        replicationTasks.put(partitionKey, task);
        
        if (isLeader) {
            // As leader, start replicating to followers
            startLeaderReplication(task);
        } else if (replicas.contains(brokerId)) {
            // As follower, start fetching from leader
            startFollowerReplication(task);
        }
        
        logger.info("Started replication for {} (isLeader: {})", partitionKey, isLeader);
    }
    
    public void stopReplication(String topic, int partition) {
        String partitionKey = getPartitionKey(topic, partition);
        ReplicationTask task = replicationTasks.remove(partitionKey);
        
        if (task != null) {
            task.stop();
            logger.info("Stopped replication for {}", partitionKey);
        }
    }
    
    private void startLeaderReplication(ReplicationTask task) {
        // Leader sends updates to all replicas
        replicationExecutor.scheduleWithFixedDelay(() -> {
            try {
                replicateToFollowers(task);
            } catch (Exception e) {
                logger.error("Error replicating to followers for {}", 
                           getPartitionKey(task.topic, task.partition), e);
            }
        }, 100, 100, TimeUnit.MILLISECONDS);
    }
    
    private void startFollowerReplication(ReplicationTask task) {
        // Follower fetches updates from leader
        replicationExecutor.scheduleWithFixedDelay(() -> {
            try {
                fetchFromLeader(task);
            } catch (Exception e) {
                logger.error("Error fetching from leader for {}", 
                           getPartitionKey(task.topic, task.partition), e);
            }
        }, 200, 200, TimeUnit.MILLISECONDS);
    }
    
    private void replicateToFollowers(ReplicationTask task) {
        if (!task.isActive()) return;
        
        PartitionManager.PartitionInfo partitionInfo = 
            partitionManager.getPartitionInfo(task.topic, task.partition);
        
        if (partitionInfo == null || !brokerId.equals(partitionInfo.getLeader())) {
            return; // Not the leader anymore
        }
        
        long highWaterMark = logManager.getHighWaterMark(task.topic, task.partition);
        
        for (String replica : task.replicas) {
            if (!replica.equals(brokerId)) { // Don't replicate to self
                CompletableFuture.runAsync(() -> {
                    try {
                        replicateToFollower(task.topic, task.partition, replica, highWaterMark);
                    } catch (Exception e) {
                        logger.error("Error replicating to follower {} for {}:{}", 
                                   replica, task.topic, task.partition, e);
                    }
                }, fetchExecutor);
            }
        }
    }
    
    private void replicateToFollower(String topic, int partition, String followerId, long highWaterMark) {
        // In a real implementation, this would send replication requests to followers
        // For now, we'll simulate successful replication
        logger.debug("Replicated to follower {} for {}:{} up to offset {}", 
                    followerId, topic, partition, highWaterMark);
    }
    
    private void fetchFromLeader(ReplicationTask task) {
        if (!task.isActive()) return;
        
        PartitionManager.PartitionInfo partitionInfo = 
            partitionManager.getPartitionInfo(task.topic, task.partition);
        
        if (partitionInfo == null) return;
        
        String leaderId = partitionInfo.getLeader();
        if (brokerId.equals(leaderId)) {
            return; // We are the leader, no need to fetch
        }
        
        // Get current offset for this partition
        long currentOffset = logManager.getHighWaterMark(task.topic, task.partition);
        
        // In a real implementation, this would fetch from the leader
        // For now, we'll simulate successful fetching
        logger.debug("Fetched from leader {} for {}:{} from offset {}", 
                    leaderId, task.topic, task.partition, currentOffset);
    }
    
    public boolean isInSyncReplica(String topic, int partition, String brokerId) {
        String partitionKey = getPartitionKey(topic, partition);
        ReplicationTask task = replicationTasks.get(partitionKey);
        
        if (task == null) return false;
        
        // For simplicity, assume all replicas are in-sync if replication is active
        // In a real implementation, this would check replication lag
        return task.replicas.contains(brokerId) && task.isActive();
    }
    
    public Set<String> getInSyncReplicas(String topic, int partition) {
        String partitionKey = getPartitionKey(topic, partition);
        ReplicationTask task = replicationTasks.get(partitionKey);
        
        if (task == null) return Collections.emptySet();
        
        // For simplicity, return all replicas as in-sync
        return new HashSet<>(task.replicas);
    }
    
    public void handlePartitionLeaderChange(String topic, int partition, String newLeader) {
        String partitionKey = getPartitionKey(topic, partition);
        ReplicationTask task = replicationTasks.get(partitionKey);
        
        if (task != null) {
            boolean wasLeader = task.isLeader;
            boolean isNewLeader = brokerId.equals(newLeader);
            
            if (wasLeader != isNewLeader) {
                // Leadership changed, restart replication with new role
                stopReplication(topic, partition);
                startReplication(topic, partition, task.replicas);
                
                logger.info("Replication role changed for {} from {} to {}", 
                           partitionKey, wasLeader ? "leader" : "follower", 
                           isNewLeader ? "leader" : "follower");
            }
        }
    }
    
    private void startReplicationMonitoring() {
        replicationExecutor.scheduleWithFixedDelay(() -> {
            try {
                monitorReplicationHealth();
            } catch (Exception e) {
                logger.error("Error during replication monitoring", e);
            }
        }, 30, 30, TimeUnit.SECONDS);
    }
    
    private void monitorReplicationHealth() {
        logger.debug("Monitoring replication health for {} tasks", replicationTasks.size());
        
        for (ReplicationTask task : replicationTasks.values()) {
            if (!task.isActive()) {
                logger.warn("Replication task inactive for {}:{}", task.topic, task.partition);
            }
        }
    }
    
    private String getPartitionKey(String topic, int partition) {
        return topic + ":" + partition;
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Shutting down ReplicaManager...");
        
        // Stop all replication tasks
        for (ReplicationTask task : replicationTasks.values()) {
            task.stop();
        }
        replicationTasks.clear();
        
        if (replicationExecutor != null) {
            replicationExecutor.shutdown();
            try {
                if (!replicationExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    replicationExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                replicationExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        if (fetchExecutor != null) {
            fetchExecutor.shutdown();
            try {
                if (!fetchExecutor.awaitTermination(10, TimeUnit.SECONDS)) {
                    fetchExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                fetchExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
        
        logger.info("ReplicaManager shutdown complete");
    }
    
    private static class ReplicationTask {
        final String topic;
        final int partition;
        final List<String> replicas;
        final boolean isLeader;
        volatile boolean active;
        
        ReplicationTask(String topic, int partition, List<String> replicas, boolean isLeader) {
            this.topic = topic;
            this.partition = partition;
            this.replicas = new ArrayList<>(replicas);
            this.isLeader = isLeader;
            this.active = true;
        }
        
        boolean isActive() {
            return active;
        }
        
        void stop() {
            active = false;
        }
    }
}