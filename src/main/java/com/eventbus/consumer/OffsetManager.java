package com.eventbus.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;

public class OffsetManager {
    private static final Logger logger = LoggerFactory.getLogger(OffsetManager.class);
    
    private final String groupId;
    private final ConcurrentHashMap<String, Long> offsets;
    private final Path offsetsFile;
    
    public OffsetManager(String groupId) {
        this.groupId = groupId;
        this.offsets = new ConcurrentHashMap<>();
        this.offsetsFile = Paths.get(System.getProperty("java.io.tmpdir"), 
                                    "event-bus-offsets-" + groupId + ".properties");
        
        loadOffsets();
        logger.info("OffsetManager initialized for group: {}", groupId);
    }
    
    public long getOffset(String topic, int partition) {
        String key = getOffsetKey(topic, partition);
        return offsets.getOrDefault(key, 0L);
    }
    
    public void updateOffset(String topic, int partition, long offset) {
        String key = getOffsetKey(topic, partition);
        offsets.put(key, offset);
        logger.debug("Updated offset for {}:{} to {}", topic, partition, offset);
    }
    
    public void commitOffsets() throws IOException {
        Properties props = new Properties();
        
        for (String key : offsets.keySet()) {
            props.setProperty(key, String.valueOf(offsets.get(key)));
        }
        
        try (FileOutputStream fos = new FileOutputStream(offsetsFile.toFile())) {
            props.store(fos, "Event Bus Consumer Offsets for group: " + groupId);
        }
        
        logger.debug("Committed {} offsets to file: {}", offsets.size(), offsetsFile);
    }
    
    private void loadOffsets() {
        if (!Files.exists(offsetsFile)) {
            logger.debug("No existing offset file found: {}", offsetsFile);
            return;
        }
        
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(offsetsFile.toFile())) {
            props.load(fis);
            
            for (String key : props.stringPropertyNames()) {
                long offset = Long.parseLong(props.getProperty(key));
                offsets.put(key, offset);
            }
            
            logger.info("Loaded {} offsets from file: {}", offsets.size(), offsetsFile);
            
        } catch (IOException e) {
            logger.warn("Failed to load offsets from file: {}", offsetsFile, e);
        } catch (NumberFormatException e) {
            logger.warn("Invalid offset value in file: {}", offsetsFile, e);
        }
    }
    
    private String getOffsetKey(String topic, int partition) {
        return topic + ":" + partition;
    }
    
    public void reset() {
        offsets.clear();
        try {
            Files.deleteIfExists(offsetsFile);
            logger.info("Reset all offsets for group: {}", groupId);
        } catch (IOException e) {
            logger.error("Failed to delete offset file: {}", offsetsFile, e);
        }
    }
    
    public void resetTopic(String topic) {
        offsets.entrySet().removeIf(entry -> entry.getKey().startsWith(topic + ":"));
        logger.info("Reset offsets for topic: {} in group: {}", topic, groupId);
    }
}