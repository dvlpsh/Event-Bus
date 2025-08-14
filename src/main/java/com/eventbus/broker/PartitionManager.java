package com.eventbus.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class PartitionManager {
    private static final Logger logger = LoggerFactory.getLogger(PartitionManager.class);
    
    private final String brokerId;
    private final Map<String, PartitionInfo> partitionAssignments;
    
    public PartitionManager(String brokerId) {
        this.brokerId = brokerId;
        this.partitionAssignments = new ConcurrentHashMap<>();
        
        logger.info("PartitionManager initialized for broker {}", brokerId);
    }
    
    public void assignPartition(String topic, int partition, String leader, List<String> replicas) {
        String partitionKey = getPartitionKey(topic, partition);
        PartitionInfo info = new PartitionInfo(topic, partition, leader, replicas);
        partitionAssignments.put(partitionKey, info);
        
        logger.info("Assigned partition {}:{} to leader {} with replicas {}", 
                   topic, partition, leader, replicas);
    }
    
    public void assignPartitionsForTopic(String topic, int partitionCount, List<String> brokers) {
        if (brokers.isEmpty()) {
            brokers = Collections.singletonList(brokerId);
        }
        
        for (int i = 0; i < partitionCount; i++) {
            // Simple round-robin assignment for leader
            String leader = brokers.get(i % brokers.size());
            
            // For replicas, use next brokers in the list
            List<String> replicas = new ArrayList<>();
            for (int j = 0; j < Math.min(brokers.size(), 3); j++) { // Max 3 replicas
                String replica = brokers.get((i + j) % brokers.size());
                replicas.add(replica);
            }
            
            assignPartition(topic, i, leader, replicas);
        }
        
        logger.info("Assigned {} partitions for topic {} across {} brokers", 
                   partitionCount, topic, brokers.size());
    }
    
    public PartitionInfo getPartitionInfo(String topic, int partition) {
        String partitionKey = getPartitionKey(topic, partition);
        return partitionAssignments.get(partitionKey);
    }
    
    public List<PartitionInfo> getPartitionsForTopic(String topic) {
        List<PartitionInfo> partitions = new ArrayList<>();
        
        for (PartitionInfo info : partitionAssignments.values()) {
            if (info.getTopic().equals(topic)) {
                partitions.add(info);
            }
        }
        
        partitions.sort(Comparator.comparingInt(PartitionInfo::getPartition));
        return partitions;
    }
    
    public List<PartitionInfo> getPartitionsForBroker(String brokerId) {
        List<PartitionInfo> partitions = new ArrayList<>();
        
        for (PartitionInfo info : partitionAssignments.values()) {
            if (info.getLeader().equals(brokerId) || info.getReplicas().contains(brokerId)) {
                partitions.add(info);
            }
        }
        
        return partitions;
    }
    
    public boolean isPartitionLeader(String topic, int partition) {
        PartitionInfo info = getPartitionInfo(topic, partition);
        return info != null && brokerId.equals(info.getLeader());
    }
    
    public boolean isPartitionReplica(String topic, int partition) {
        PartitionInfo info = getPartitionInfo(topic, partition);
        return info != null && info.getReplicas().contains(brokerId);
    }
    
    public void removePartitionsForTopic(String topic) {
        partitionAssignments.entrySet().removeIf(entry -> 
            entry.getValue().getTopic().equals(topic));
        
        logger.info("Removed all partition assignments for topic {}", topic);
    }
    
    public void electNewLeader(String topic, int partition, String newLeader) {
        PartitionInfo currentInfo = getPartitionInfo(topic, partition);
        if (currentInfo == null) {
            logger.warn("Cannot elect leader for non-existent partition {}:{}", topic, partition);
            return;
        }
        
        if (!currentInfo.getReplicas().contains(newLeader)) {
            logger.warn("New leader {} is not a replica for partition {}:{}", newLeader, topic, partition);
            return;
        }
        
        PartitionInfo newInfo = new PartitionInfo(topic, partition, newLeader, currentInfo.getReplicas());
        String partitionKey = getPartitionKey(topic, partition);
        partitionAssignments.put(partitionKey, newInfo);
        
        logger.info("Elected new leader {} for partition {}:{}", newLeader, topic, partition);
    }
    
    private String getPartitionKey(String topic, int partition) {
        return topic + ":" + partition;
    }
    
    public static class PartitionInfo {
        private final String topic;
        private final int partition;
        private final String leader;
        private final List<String> replicas;
        
        public PartitionInfo(String topic, int partition, String leader, List<String> replicas) {
            this.topic = topic;
            this.partition = partition;
            this.leader = leader;
            this.replicas = new ArrayList<>(replicas);
        }
        
        public String getTopic() { return topic; }
        public int getPartition() { return partition; }
        public String getLeader() { return leader; }
        public List<String> getReplicas() { return new ArrayList<>(replicas); }
        
        public boolean isInSyncReplica(String brokerId) {
            // For simplicity, assume all replicas are in-sync
            // In a real implementation, this would check replication lag
            return replicas.contains(brokerId);
        }
        
        @Override
        public String toString() {
            return "PartitionInfo{" +
                    "topic='" + topic + '\'' +
                    ", partition=" + partition +
                    ", leader='" + leader + '\'' +
                    ", replicas=" + replicas +
                    '}';
        }
    }
}