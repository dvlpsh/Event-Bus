package com.eventbus.cluster;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class LeaderElection {
    private static final Logger logger = LoggerFactory.getLogger(LeaderElection.class);
    
    private final String brokerId;
    private final Map<String, Long> brokerHeartbeats;
    private final Path electionFile;
    private final long heartbeatTimeoutMs;
    
    public LeaderElection(String brokerId, String logDir, long heartbeatTimeoutMs) {
        this.brokerId = brokerId;
        this.brokerHeartbeats = new ConcurrentHashMap<>();
        this.electionFile = Paths.get(logDir, "leader-election.properties");
        this.heartbeatTimeoutMs = heartbeatTimeoutMs;
        
        loadElectionState();
        logger.info("LeaderElection initialized for broker {}", brokerId);
    }
    
    public String electLeader(Set<String> candidateBrokers) {
        if (candidateBrokers.isEmpty()) {
            logger.warn("No candidate brokers available for leader election");
            return null;
        }
        
        // Update heartbeat for current broker
        updateHeartbeat(brokerId);
        
        // Filter out brokers that haven't sent heartbeats recently
        Set<String> aliveBrokers = getAliveBrokers(candidateBrokers);
        
        if (aliveBrokers.isEmpty()) {
            logger.warn("No alive brokers found among candidates: {}", candidateBrokers);
            return null;
        }
        
        // Simple leader election: choose broker with lowest ID
        String leader = Collections.min(aliveBrokers);
        
        // Save election result
        saveElectionResult(leader);
        
        logger.info("Elected leader: {} from candidates: {}", leader, aliveBrokers);
        return leader;
    }
    
    public void updateHeartbeat(String brokerId) {
        brokerHeartbeats.put(brokerId, System.currentTimeMillis());
        logger.debug("Updated heartbeat for broker {}", brokerId);
    }
    
    public boolean isAlive(String brokerId) {
        Long lastHeartbeat = brokerHeartbeats.get(brokerId);
        if (lastHeartbeat == null) {
            return false;
        }
        
        return System.currentTimeMillis() - lastHeartbeat < heartbeatTimeoutMs;
    }
    
    public Set<String> getAliveBrokers(Set<String> brokers) {
        Set<String> aliveBrokers = new HashSet<>();
        long currentTime = System.currentTimeMillis();
        
        for (String broker : brokers) {
            Long lastHeartbeat = brokerHeartbeats.get(broker);
            if (lastHeartbeat != null && currentTime - lastHeartbeat < heartbeatTimeoutMs) {
                aliveBrokers.add(broker);
            }
        }
        
        return aliveBrokers;
    }
    
    public String getCurrentLeader() {
        return loadElectionResult();
    }
    
    public boolean isCurrentLeader() {
        String currentLeader = getCurrentLeader();
        return brokerId.equals(currentLeader) && isAlive(brokerId);
    }
    
    public void removeFromElection(String brokerId) {
        brokerHeartbeats.remove(brokerId);
        logger.info("Removed broker {} from leader election", brokerId);
    }
    
    private void loadElectionState() {
        if (!Files.exists(electionFile)) {
            logger.debug("No existing election state file found");
            return;
        }
        
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(electionFile.toFile())) {
            props.load(fis);
            
            // Load heartbeats
            for (String broker : props.stringPropertyNames()) {
                if (broker.startsWith("heartbeat.")) {
                    String brokerId = broker.substring("heartbeat.".length());
                    long timestamp = Long.parseLong(props.getProperty(broker));
                    brokerHeartbeats.put(brokerId, timestamp);
                }
            }
            
            logger.debug("Loaded election state with {} broker heartbeats", brokerHeartbeats.size());
            
        } catch (IOException | NumberFormatException e) {
            logger.error("Failed to load election state from {}", electionFile, e);
        }
    }
    
    private void saveElectionResult(String leader) {
        Properties props = new Properties();
        
        // Save current leader
        props.setProperty("current.leader", leader);
        props.setProperty("election.timestamp", String.valueOf(System.currentTimeMillis()));
        
        // Save heartbeats
        for (Map.Entry<String, Long> entry : brokerHeartbeats.entrySet()) {
            props.setProperty("heartbeat." + entry.getKey(), String.valueOf(entry.getValue()));
        }
        
        try {
            Files.createDirectories(electionFile.getParent());
            try (FileOutputStream fos = new FileOutputStream(electionFile.toFile())) {
                props.store(fos, "Event Bus Leader Election State");
            }
            
            logger.debug("Saved election result: leader={}", leader);
            
        } catch (IOException e) {
            logger.error("Failed to save election result to {}", electionFile, e);
        }
    }
    
    private String loadElectionResult() {
        if (!Files.exists(electionFile)) {
            return null;
        }
        
        Properties props = new Properties();
        try (FileInputStream fis = new FileInputStream(electionFile.toFile())) {
            props.load(fis);
            
            String leader = props.getProperty("current.leader");
            String timestampStr = props.getProperty("election.timestamp");
            
            if (leader != null && timestampStr != null) {
                long electionTime = Long.parseLong(timestampStr);
                
                // Check if election result is still valid (within timeout)
                if (System.currentTimeMillis() - electionTime < heartbeatTimeoutMs * 2) {
                    return leader;
                }
            }
            
        } catch (IOException | NumberFormatException e) {
            logger.error("Failed to load election result from {}", electionFile, e);
        }
        
        return null;
    }
    
    public void cleanup() {
        try {
            Files.deleteIfExists(electionFile);
            brokerHeartbeats.clear();
            logger.info("Cleaned up election state for broker {}", brokerId);
        } catch (IOException e) {
            logger.error("Failed to cleanup election file: {}", electionFile, e);
        }
    }
    
    public Map<String, Long> getAllHeartbeats() {
        return new HashMap<>(brokerHeartbeats);
    }
}