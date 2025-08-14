package com.eventbus.broker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class TopicManager {
    private static final Logger logger = LoggerFactory.getLogger(TopicManager.class);
    
    private final Map<String, TopicMetadata> topics;
    private final Path metadataFile;
    private final int defaultPartitions;
    private final int defaultReplicationFactor;
    
    public TopicManager(String logDir, int defaultPartitions, int defaultReplicationFactor) {
        this.topics = new ConcurrentHashMap<>();
        this.metadataFile = Paths.get(logDir, "topic-metadata.properties");
        this.defaultPartitions = defaultPartitions;
        this.defaultReplicationFactor = defaultReplicationFactor;
        
        loadTopicMetadata();
        logger.info("TopicManager initialized with {} topics", topics.size());
    }
    
    public boolean createTopic(String topicName, int partitions, int replicationFactor) {
        if (topics.containsKey(topicName)) {
            logger.warn("Topic {} already exists", topicName);
            return false;
        }
        
        TopicMetadata metadata = new TopicMetadata(topicName, partitions, replicationFactor);
        topics.put(topicName, metadata);
        
        saveTopicMetadata();
        logger.info("Created topic {} with {} partitions and replication factor {}", 
                   topicName, partitions, replicationFactor);
        return true;
    }
    
    public boolean createTopic(String topicName) {
        return createTopic(topicName, defaultPartitions, defaultReplicationFactor);
    }
    
    public boolean deleteTopic(String topicName) {
        TopicMetadata removed = topics.remove(topicName);
        if (removed != null) {
            saveTopicMetadata();
            logger.info("Deleted topic {}", topicName);
            return true;
        }
        
        logger.warn("Topic {} does not exist", topicName);
        return false;
    }
    
    public TopicMetadata getTopicMetadata(String topicName) {
        return topics.get(topicName);
    }
    
    public Set<String> listTopics() {
        return new HashSet<>(topics.keySet());
    }
    
    public boolean topicExists(String topicName) {
        return topics.containsKey(topicName);
    }
    
    public int getPartitionCount(String topicName) {
        TopicMetadata metadata = topics.get(topicName);
        return metadata != null ? metadata.getPartitions() : 0;
    }
    
    public boolean ensureTopicExists(String topicName) {
        if (!topicExists(topicName)) {
            return createTopic(topicName);
        }
        return true;
    }
    
    private void loadTopicMetadata() {
        if (!Files.exists(metadataFile)) {
            logger.debug("No existing topic metadata file found");
            return;
        }
        
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(metadataFile.toFile())) {
            props.load(fis);
            
            for (String topicName : props.stringPropertyNames()) {
                String[] parts = props.getProperty(topicName).split(",");
                if (parts.length >= 2) {
                    int partitions = Integer.parseInt(parts[0]);
                    int replicationFactor = Integer.parseInt(parts[1]);
                    
                    TopicMetadata metadata = new TopicMetadata(topicName, partitions, replicationFactor);
                    topics.put(topicName, metadata);
                }
            }
            
            logger.info("Loaded {} topics from metadata file", topics.size());
            
        } catch (IOException | NumberFormatException e) {
            logger.error("Failed to load topic metadata from {}", metadataFile, e);
        }
    }
    
    private void saveTopicMetadata() {
        Properties props = new Properties();
        
        for (TopicMetadata metadata : topics.values()) {
            String value = metadata.getPartitions() + "," + metadata.getReplicationFactor();
            props.setProperty(metadata.getName(), value);
        }
        
        try {
            Files.createDirectories(metadataFile.getParent());
            try (FileOutputStream fos = new FileOutputStream(metadataFile.toFile())) {
                props.store(fos, "Event Bus Topic Metadata");
            }
            
            logger.debug("Saved topic metadata to {}", metadataFile);
            
        } catch (IOException e) {
            logger.error("Failed to save topic metadata to {}", metadataFile, e);
        }
    }
    
    public static class TopicMetadata {
        private final String name;
        private final int partitions;
        private final int replicationFactor;
        private final long createdTime;
        
        public TopicMetadata(String name, int partitions, int replicationFactor) {
            this.name = name;
            this.partitions = partitions;
            this.replicationFactor = replicationFactor;
            this.createdTime = System.currentTimeMillis();
        }
        
        public String getName() { return name; }
        public int getPartitions() { return partitions; }
        public int getReplicationFactor() { return replicationFactor; }
        public long getCreatedTime() { return createdTime; }
        
        @Override
        public String toString() {
            return "TopicMetadata{" +
                    "name='" + name + '\'' +
                    ", partitions=" + partitions +
                    ", replicationFactor=" + replicationFactor +
                    ", createdTime=" + createdTime +
                    '}';
        }
    }
}