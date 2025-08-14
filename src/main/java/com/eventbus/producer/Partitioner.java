package com.eventbus.producer;

public interface Partitioner {
    int partition(String topic, String key, byte[] value);
}

class RoundRobinPartitioner implements Partitioner {
    private int counter = 0;
    
    @Override
    public int partition(String topic, String key, byte[] value) {
        // For now, always use partition 0
        // In a real implementation, this would use metadata to determine partition count
        if (key != null) {
            return Math.abs(key.hashCode()) % getPartitionCount(topic);
        }
        return Math.abs(counter++) % getPartitionCount(topic);
    }
    
    private int getPartitionCount(String topic) {
        // TODO: Get partition count from metadata
        return 1; // Single partition for now
    }
}