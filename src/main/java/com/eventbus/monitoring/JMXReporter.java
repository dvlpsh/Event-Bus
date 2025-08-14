package com.eventbus.monitoring;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.management.*;
import java.lang.management.ManagementFactory;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

public class JMXReporter {
    private static final Logger logger = LoggerFactory.getLogger(JMXReporter.class);
    
    private final MBeanServer mBeanServer;
    private final String domainName;
    private final Map<ObjectName, Object> registeredMBeans;
    
    public JMXReporter(String domainName) {
        this.mBeanServer = ManagementFactory.getPlatformMBeanServer();
        this.domainName = domainName;
        this.registeredMBeans = new ConcurrentHashMap<>();
        
        registerEventBusMBeans();
        logger.info("JMXReporter initialized with domain: {}", domainName);
    }
    
    private void registerEventBusMBeans() {
        try {
            // Register metrics MBean
            EventBusMetricsMBean metricsMBean = new EventBusMetrics();
            ObjectName metricsName = new ObjectName(domainName + ":type=Metrics");
            registerMBean(metricsName, metricsMBean);
            
            // Register health MBean
            EventBusHealthMBean healthMBean = new EventBusHealth();
            ObjectName healthName = new ObjectName(domainName + ":type=Health");
            registerMBean(healthName, healthMBean);
            
        } catch (Exception e) {
            logger.error("Error registering Event Bus MBeans", e);
        }
    }
    
    public void registerMBean(ObjectName name, Object mbean) throws MBeanRegistrationException, 
            InstanceAlreadyExistsException, NotCompliantMBeanException {
        mBeanServer.registerMBean(mbean, name);
        registeredMBeans.put(name, mbean);
        logger.debug("Registered MBean: {}", name);
    }
    
    public void unregisterMBean(ObjectName name) throws MBeanRegistrationException, 
            InstanceNotFoundException {
        mBeanServer.unregisterMBean(name);
        registeredMBeans.remove(name);
        logger.debug("Unregistered MBean: {}", name);
    }
    
    public void shutdown() {
        for (ObjectName name : registeredMBeans.keySet()) {
            try {
                unregisterMBean(name);
            } catch (Exception e) {
                logger.error("Error unregistering MBean: {}", name, e);
            }
        }
        registeredMBeans.clear();
        logger.info("JMXReporter shutdown complete");
    }
    
    // MBean interfaces
    public interface EventBusMetricsMBean {
        long getMessagesProduced();
        long getMessagesConsumed();
        long getBytesProduced();
        long getBytesConsumed();
        long getActiveConnections();
        long getTotalConnections();
        double getProduceRequestSuccessRate();
        double getFetchRequestSuccessRate();
        double getAverageProduceLatency();
        double getAverageFetchLatency();
    }
    
    public interface EventBusHealthMBean {
        String getOverallHealthStatus();
        boolean isHealthy();
        String getMemoryHealth();
        String getDiskHealth();
        String getThreadHealth();
        long getUptimeSeconds();
    }
    
    // MBean implementations
    public static class EventBusMetrics implements EventBusMetricsMBean {
        private final MetricsCollector metricsCollector = MetricsCollector.getInstance();
        
        @Override
        public long getMessagesProduced() {
            return metricsCollector.getMessagesProduced();
        }
        
        @Override
        public long getMessagesConsumed() {
            return metricsCollector.getMessagesConsumed();
        }
        
        @Override
        public long getBytesProduced() {
            return metricsCollector.getBytesProduced();
        }
        
        @Override
        public long getBytesConsumed() {
            return metricsCollector.getBytesConsumed();
        }
        
        @Override
        public long getActiveConnections() {
            return metricsCollector.getActiveConnections();
        }
        
        @Override
        public long getTotalConnections() {
            return metricsCollector.getTotalConnections();
        }
        
        @Override
        public double getProduceRequestSuccessRate() {
            MetricsCollector.RequestMetrics produceMetrics = metricsCollector.getRequestMetrics("PRODUCE");
            return produceMetrics != null ? produceMetrics.getSuccessRate() : 0.0;
        }
        
        @Override
        public double getFetchRequestSuccessRate() {
            MetricsCollector.RequestMetrics fetchMetrics = metricsCollector.getRequestMetrics("FETCH");
            return fetchMetrics != null ? fetchMetrics.getSuccessRate() : 0.0;
        }
        
        @Override
        public double getAverageProduceLatency() {
            MetricsCollector.RequestMetrics produceMetrics = metricsCollector.getRequestMetrics("PRODUCE");
            return produceMetrics != null ? produceMetrics.getAverageLatency() : 0.0;
        }
        
        @Override
        public double getAverageFetchLatency() {
            MetricsCollector.RequestMetrics fetchMetrics = metricsCollector.getRequestMetrics("FETCH");
            return fetchMetrics != null ? fetchMetrics.getAverageLatency() : 0.0;
        }
    }
    
    public static class EventBusHealth implements EventBusHealthMBean {
        private final HealthChecker healthChecker = new HealthChecker();
        private final long startTime = System.currentTimeMillis();
        
        @Override
        public String getOverallHealthStatus() {
            return healthChecker.getOverallHealth().name();
        }
        
        @Override
        public boolean isHealthy() {
            return healthChecker.isHealthy();
        }
        
        @Override
        public String getMemoryHealth() {
            HealthChecker.HealthCheckResult result = healthChecker.runHealthCheck("memory");
            return result.getStatus().name() + ": " + result.getMessage();
        }
        
        @Override
        public String getDiskHealth() {
            HealthChecker.HealthCheckResult result = healthChecker.runHealthCheck("disk");
            return result.getStatus().name() + ": " + result.getMessage();
        }
        
        @Override
        public String getThreadHealth() {
            HealthChecker.HealthCheckResult result = healthChecker.runHealthCheck("threads");
            return result.getStatus().name() + ": " + result.getMessage();
        }
        
        @Override
        public long getUptimeSeconds() {
            return (System.currentTimeMillis() - startTime) / 1000;
        }
    }
}