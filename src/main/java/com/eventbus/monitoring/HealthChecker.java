package com.eventbus.monitoring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

public class HealthChecker {
    private static final Logger logger = LoggerFactory.getLogger(HealthChecker.class);
    
    private final Map<String, HealthCheck> healthChecks;
    private volatile HealthStatus overallHealth;
    
    public HealthChecker() {
        this.healthChecks = new ConcurrentHashMap<>();
        this.overallHealth = HealthStatus.HEALTHY;
        
        registerDefaultHealthChecks();
        logger.info("HealthChecker initialized");
    }
    
    private void registerDefaultHealthChecks() {
        // Memory health check
        registerHealthCheck("memory", () -> {
            Runtime runtime = Runtime.getRuntime();
            long maxMemory = runtime.maxMemory();
            long totalMemory = runtime.totalMemory();
            long freeMemory = runtime.freeMemory();
            long usedMemory = totalMemory - freeMemory;
            
            double memoryUsage = (double) usedMemory / maxMemory;
            
            if (memoryUsage > 0.9) {
                return new HealthCheckResult(HealthStatus.UNHEALTHY, 
                    "Memory usage too high: " + String.format("%.1f%%", memoryUsage * 100));
            } else if (memoryUsage > 0.8) {
                return new HealthCheckResult(HealthStatus.WARNING, 
                    "Memory usage warning: " + String.format("%.1f%%", memoryUsage * 100));
            } else {
                return new HealthCheckResult(HealthStatus.HEALTHY, 
                    "Memory usage normal: " + String.format("%.1f%%", memoryUsage * 100));
            }
        });
        
        // Disk space health check
        registerHealthCheck("disk", () -> {
            try {
                Path tempDir = Path.of(System.getProperty("java.io.tmpdir"));
                long totalSpace = Files.getFileStore(tempDir).getTotalSpace();
                long usableSpace = Files.getFileStore(tempDir).getUsableSpace();
                
                double diskUsage = 1.0 - (double) usableSpace / totalSpace;
                
                if (diskUsage > 0.95) {
                    return new HealthCheckResult(HealthStatus.UNHEALTHY, 
                        "Disk usage critical: " + String.format("%.1f%%", diskUsage * 100));
                } else if (diskUsage > 0.85) {
                    return new HealthCheckResult(HealthStatus.WARNING, 
                        "Disk usage warning: " + String.format("%.1f%%", diskUsage * 100));
                } else {
                    return new HealthCheckResult(HealthStatus.HEALTHY, 
                        "Disk usage normal: " + String.format("%.1f%%", diskUsage * 100));
                }
            } catch (IOException e) {
                return new HealthCheckResult(HealthStatus.UNHEALTHY, 
                    "Unable to check disk space: " + e.getMessage());
            }
        });
        
        // Thread health check
        registerHealthCheck("threads", () -> {
            ThreadGroup rootGroup = Thread.currentThread().getThreadGroup();
            while (rootGroup.getParent() != null) {
                rootGroup = rootGroup.getParent();
            }
            
            int activeThreads = rootGroup.activeCount();
            
            if (activeThreads > 1000) {
                return new HealthCheckResult(HealthStatus.UNHEALTHY, 
                    "Too many active threads: " + activeThreads);
            } else if (activeThreads > 500) {
                return new HealthCheckResult(HealthStatus.WARNING, 
                    "High thread count: " + activeThreads);
            } else {
                return new HealthCheckResult(HealthStatus.HEALTHY, 
                    "Thread count normal: " + activeThreads);
            }
        });
    }
    
    public void registerHealthCheck(String name, HealthCheck healthCheck) {
        healthChecks.put(name, healthCheck);
        logger.debug("Registered health check: {}", name);
    }
    
    public void removeHealthCheck(String name) {
        healthChecks.remove(name);
        logger.debug("Removed health check: {}", name);
    }
    
    public HealthCheckResult runHealthCheck(String name) {
        HealthCheck healthCheck = healthChecks.get(name);
        if (healthCheck == null) {
            return new HealthCheckResult(HealthStatus.UNKNOWN, "Health check not found: " + name);
        }
        
        try {
            return healthCheck.check();
        } catch (Exception e) {
            logger.error("Error running health check: {}", name, e);
            return new HealthCheckResult(HealthStatus.UNHEALTHY, "Health check failed: " + e.getMessage());
        }
    }
    
    public Map<String, HealthCheckResult> runAllHealthChecks() {
        Map<String, HealthCheckResult> results = new HashMap<>();
        
        for (Map.Entry<String, HealthCheck> entry : healthChecks.entrySet()) {
            String name = entry.getKey();
            HealthCheckResult result = runHealthCheck(name);
            results.put(name, result);
        }
        
        // Update overall health status
        updateOverallHealth(results);
        
        return results;
    }
    
    private void updateOverallHealth(Map<String, HealthCheckResult> results) {
        HealthStatus worstStatus = HealthStatus.HEALTHY;
        
        for (HealthCheckResult result : results.values()) {
            if (result.getStatus().ordinal() > worstStatus.ordinal()) {
                worstStatus = result.getStatus();
            }
        }
        
        if (overallHealth != worstStatus) {
            logger.info("Overall health status changed from {} to {}", overallHealth, worstStatus);
            overallHealth = worstStatus;
        }
    }
    
    public HealthStatus getOverallHealth() {
        return overallHealth;
    }
    
    public boolean isHealthy() {
        return overallHealth == HealthStatus.HEALTHY;
    }
    
    public Set<String> getHealthCheckNames() {
        return new HashSet<>(healthChecks.keySet());
    }
    
    @FunctionalInterface
    public interface HealthCheck {
        HealthCheckResult check() throws Exception;
    }
    
    public enum HealthStatus {
        HEALTHY,
        WARNING, 
        UNHEALTHY,
        UNKNOWN
    }
    
    public static class HealthCheckResult {
        private final HealthStatus status;
        private final String message;
        private final long timestamp;
        private final Map<String, Object> details;
        
        public HealthCheckResult(HealthStatus status, String message) {
            this(status, message, Collections.emptyMap());
        }
        
        public HealthCheckResult(HealthStatus status, String message, Map<String, Object> details) {
            this.status = status;
            this.message = message;
            this.timestamp = System.currentTimeMillis();
            this.details = new HashMap<>(details);
        }
        
        public HealthStatus getStatus() { return status; }
        public String getMessage() { return message; }
        public long getTimestamp() { return timestamp; }
        public Map<String, Object> getDetails() { return new HashMap<>(details); }
        
        @Override
        public String toString() {
            return "HealthCheckResult{" +
                    "status=" + status +
                    ", message='" + message + '\'' +
                    ", timestamp=" + timestamp +
                    ", details=" + details +
                    '}';
        }
    }
}