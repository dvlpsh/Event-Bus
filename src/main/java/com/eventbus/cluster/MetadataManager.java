package com.eventbus.cluster;

import com.eventbus.broker.PartitionManager;
import com.eventbus.broker.TopicManager;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;

public class MetadataManager implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(MetadataManager.class);
    
    private final String brokerId;
    private final TopicManager topicManager;
    private final PartitionManager partitionManager;
    private final ClusterManager clusterManager;
    private final Map<String, ClusterMetadata> cachedMetadata;
    private final ScheduledExecutorService scheduler;
    
    public MetadataManager(String brokerId, TopicManager topicManager, 
                          PartitionManager partitionManager, ClusterManager clusterManager) {
        this.brokerId = brokerId;
        this.topicManager = topicManager;
        this.partitionManager = partitionManager;
        this.clusterManager = clusterManager;
        this.cachedMetadata = new ConcurrentHashMap<>();
        this.scheduler = Executors.newScheduledThreadPool(1);
        
        // Start metadata synchronization
        startMetadataSync();
        
        logger.info("MetadataManager initialized for broker {}", brokerId);
    }
    
    public ClusterMetadata getClusterMetadata() {
        return generateClusterMetadata();
    }
    
    public TopicMetadata getTopicMetadata(String topic) {
        TopicManager.TopicMetadata topicMeta = topicManager.getTopicMetadata(topic);
        if (topicMeta == null) {
            return null;
        }
        
        List<PartitionMetadata> partitions = new ArrayList<>();
        for (int i = 0; i < topicMeta.getPartitions(); i++) {
            PartitionManager.PartitionInfo partitionInfo = partitionManager.getPartitionInfo(topic, i);
            if (partitionInfo != null) {
                partitions.add(new PartitionMetadata(
                    i,
                    partitionInfo.getLeader(),
                    partitionInfo.getReplicas(),
                    getInSyncReplicas(topic, i)
                ));
            } else {
                // Create default partition metadata if not assigned
                partitions.add(new PartitionMetadata(
                    i,
                    brokerId, // Default to current broker as leader
                    Collections.singletonList(brokerId),
                    Collections.singletonList(brokerId)
                ));
            }
        }
        
        return new TopicMetadata(topic, partitions);
    }
    
    public void updateTopicMetadata(String topic, int partitions, int replicationFactor) {
        // Create topic if it doesn't exist
        if (!topicManager.topicExists(topic)) {
            topicManager.createTopic(topic, partitions, replicationFactor);
        }
        
        // Assign partitions across available brokers
        List<String> brokers = new ArrayList<>(clusterManager.getAllBrokers());
        partitionManager.assignPartitionsForTopic(topic, partitions, brokers);
        
        logger.info("Updated metadata for topic {} with {} partitions", topic, partitions);
        
        // Invalidate cache
        cachedMetadata.remove(topic);
    }
    
    public void handleBrokerJoin(String newBrokerId) {
        logger.info("Handling broker join: {}", newBrokerId);
        
        // If we're the leader, rebalance partitions
        if (clusterManager.isLeader()) {
            rebalancePartitions();
        }
    }
    
    public void handleBrokerLeave(String leavingBrokerId) {
        logger.info("Handling broker leave: {}", leavingBrokerId);
        
        // If we're the leader, reassign partitions from the leaving broker
        if (clusterManager.isLeader()) {
            reassignPartitionsFromBroker(leavingBrokerId);
        }
    }
    
    private void rebalancePartitions() {
        Set<String> allBrokers = clusterManager.getAllBrokers();
        Set<String> topics = topicManager.listTopics();
        
        for (String topic : topics) {
            TopicManager.TopicMetadata topicMeta = topicManager.getTopicMetadata(topic);
            if (topicMeta != null) {
                // Reassign partitions to distribute load evenly
                partitionManager.assignPartitionsForTopic(topic, 
                    topicMeta.getPartitions(), new ArrayList<>(allBrokers));
            }
        }
        
        logger.info("Rebalanced partitions across {} brokers", allBrokers.size());
    }
    
    private void reassignPartitionsFromBroker(String leavingBrokerId) {
        Set<String> remainingBrokers = clusterManager.getAllBrokers();
        remainingBrokers.remove(leavingBrokerId);
        
        if (remainingBrokers.isEmpty()) {
            logger.warn("No remaining brokers to reassign partitions from {}", leavingBrokerId);
            return;
        }
        
        // Find partitions led by the leaving broker and reassign them
        for (String topic : topicManager.listTopics()) {
            List<PartitionManager.PartitionInfo> partitions = 
                partitionManager.getPartitionsForTopic(topic);
            
            for (PartitionManager.PartitionInfo partition : partitions) {
                if (leavingBrokerId.equals(partition.getLeader())) {
                    // Find a new leader from remaining replicas
                    List<String> availableReplicas = new ArrayList<>(partition.getReplicas());
                    availableReplicas.removeIf(replica -> !remainingBrokers.contains(replica));
                    
                    if (!availableReplicas.isEmpty()) {
                        String newLeader = availableReplicas.get(0);
                        partitionManager.electNewLeader(topic, partition.getPartition(), newLeader);
                        
                        logger.info("Reassigned partition {}:{} from {} to {}", 
                                   topic, partition.getPartition(), leavingBrokerId, newLeader);
                    }
                }
            }
        }
    }
    
    private List<String> getInSyncReplicas(String topic, int partition) {
        PartitionManager.PartitionInfo partitionInfo = partitionManager.getPartitionInfo(topic, partition);
        if (partitionInfo != null) {
            // For simplicity, assume all replicas are in-sync
            return partitionInfo.getReplicas();
        }
        return Collections.emptyList();
    }
    
    private ClusterMetadata generateClusterMetadata() {
        List<BrokerMetadata> brokers = new ArrayList<>();
        
        for (ClusterManager.BrokerInfo brokerInfo : clusterManager.getAliveBrokers()) {
            brokers.add(new BrokerMetadata(
                brokerInfo.getBrokerId(),
                brokerInfo.getHost(),
                brokerInfo.getPort(),
                brokerInfo.isAlive()
            ));
        }
        
        Map<String, TopicMetadata> topics = new HashMap<>();
        for (String topicName : topicManager.listTopics()) {
            TopicMetadata topicMeta = getTopicMetadata(topicName);
            if (topicMeta != null) {
                topics.put(topicName, topicMeta);
            }
        }
        
        return new ClusterMetadata(brokers, topics, clusterManager.getLeader());
    }
    
    private void startMetadataSync() {
        scheduler.scheduleAtFixedRate(() -> {
            try {
                syncMetadata();
            } catch (Exception e) {
                logger.error("Error during metadata synchronization", e);
            }
        }, 30, 30, TimeUnit.SECONDS);
    }
    
    private void syncMetadata() {
        if (clusterManager.isLeader()) {
            // As leader, ensure all partition assignments are valid
            validatePartitionAssignments();
        }
        
        // Clear cached metadata to force refresh
        cachedMetadata.clear();
    }
    
    private void validatePartitionAssignments() {
        Set<String> aliveBrokers = new HashSet<>();
        for (ClusterManager.BrokerInfo broker : clusterManager.getAliveBrokers()) {
            aliveBrokers.add(broker.getBrokerId());
        }
        
        for (String topic : topicManager.listTopics()) {
            List<PartitionManager.PartitionInfo> partitions = 
                partitionManager.getPartitionsForTopic(topic);
            
            for (PartitionManager.PartitionInfo partition : partitions) {
                // Check if leader is alive
                if (!aliveBrokers.contains(partition.getLeader())) {
                    // Find a new leader from alive replicas
                    List<String> aliveReplicas = new ArrayList<>(partition.getReplicas());
                    aliveReplicas.retainAll(aliveBrokers);
                    
                    if (!aliveReplicas.isEmpty()) {
                        String newLeader = aliveReplicas.get(0);
                        partitionManager.electNewLeader(topic, partition.getPartition(), newLeader);
                        
                        logger.warn("Elected new leader {} for partition {}:{} (old leader {} unavailable)", 
                                   newLeader, topic, partition.getPartition(), partition.getLeader());
                    }
                }
            }
        }
    }
    
    @Override
    public void close() throws IOException {
        logger.info("Shutting down MetadataManager...");
        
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
        
        logger.info("MetadataManager shutdown complete");
    }
    
    public static class ClusterMetadata {
        private final List<BrokerMetadata> brokers;
        private final Map<String, TopicMetadata> topics;
        private final String leader;
        
        public ClusterMetadata(List<BrokerMetadata> brokers, Map<String, TopicMetadata> topics, String leader) {
            this.brokers = new ArrayList<>(brokers);
            this.topics = new HashMap<>(topics);
            this.leader = leader;
        }
        
        public List<BrokerMetadata> getBrokers() { return new ArrayList<>(brokers); }
        public Map<String, TopicMetadata> getTopics() { return new HashMap<>(topics); }
        public String getLeader() { return leader; }
    }
    
    public static class BrokerMetadata {
        private final String brokerId;
        private final String host;
        private final int port;
        private final boolean alive;
        
        public BrokerMetadata(String brokerId, String host, int port, boolean alive) {
            this.brokerId = brokerId;
            this.host = host;
            this.port = port;
            this.alive = alive;
        }
        
        public String getBrokerId() { return brokerId; }
        public String getHost() { return host; }
        public int getPort() { return port; }
        public boolean isAlive() { return alive; }
    }
    
    public static class TopicMetadata {
        private final String name;
        private final List<PartitionMetadata> partitions;
        
        public TopicMetadata(String name, List<PartitionMetadata> partitions) {
            this.name = name;
            this.partitions = new ArrayList<>(partitions);
        }
        
        public String getName() { return name; }
        public List<PartitionMetadata> getPartitions() { return new ArrayList<>(partitions); }
    }
    
    public static class PartitionMetadata {
        private final int partition;
        private final String leader;
        private final List<String> replicas;
        private final List<String> inSyncReplicas;
        
        public PartitionMetadata(int partition, String leader, List<String> replicas, List<String> inSyncReplicas) {
            this.partition = partition;
            this.leader = leader;
            this.replicas = new ArrayList<>(replicas);
            this.inSyncReplicas = new ArrayList<>(inSyncReplicas);
        }
        
        public int getPartition() { return partition; }
        public String getLeader() { return leader; }
        public List<String> getReplicas() { return new ArrayList<>(replicas); }
        public List<String> getInSyncReplicas() { return new ArrayList<>(inSyncReplicas); }
    }
}