package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

public class FetchResponse extends Response {
    private final String topic;
    private final int partition;
    private final List<Message> messages;
    
    @JsonCreator
    public FetchResponse(@JsonProperty("correlationId") String correlationId, 
                        @JsonProperty("topic") String topic, 
                        @JsonProperty("partition") int partition, 
                        @JsonProperty("messages") List<Message> messages) {
        super(correlationId);
        this.topic = topic;
        this.partition = partition;
        this.messages = messages;
    }
    
    public String getTopic() { return topic; }
    public int getPartition() { return partition; }
    public List<Message> getMessages() { return messages; }
}