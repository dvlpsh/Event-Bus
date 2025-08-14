package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;

public class MetadataResponse extends Response {
    private final String topic;
    private final int partitions;
    private final String leader;
    
    @JsonCreator
    public MetadataResponse(@JsonProperty("correlationId") String correlationId, 
                           @JsonProperty("topic") String topic, 
                           @JsonProperty("partitions") int partitions, 
                           @JsonProperty("leader") String leader) {
        super(correlationId);
        this.topic = topic;
        this.partitions = partitions;
        this.leader = leader;
    }
    
    public String getTopic() { return topic; }
    public int getPartitions() { return partitions; }
    public String getLeader() { return leader; }
}