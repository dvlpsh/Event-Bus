package com.eventbus.protocol;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

public class JacksonTest {
    
    @Test
    void testProduceRequestSerialization() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        
        // Create a produce request
        ProduceRequest request = new ProduceRequest("123", "test-client", "test-topic", 0, "test-key", "test-value".getBytes());
        
        // Serialize to JSON
        String json = mapper.writeValueAsString(request);
        System.out.println("Serialized: " + json);
        
        // Deserialize back
        Request deserialized = mapper.readValue(json, Request.class);
        
        assertNotNull(deserialized);
        assertTrue(deserialized instanceof ProduceRequest);
        assertEquals("123", deserialized.getCorrelationId());
        assertEquals("test-client", deserialized.getClientId());
        
        ProduceRequest deserializedProduce = (ProduceRequest) deserialized;
        assertEquals("test-topic", deserializedProduce.getTopic());
        assertEquals(0, deserializedProduce.getPartition());
        assertEquals("test-key", deserializedProduce.getKey());
        assertArrayEquals("test-value".getBytes(), deserializedProduce.getValue());
    }
    
    @Test
    void testFetchResponseSerialization() throws Exception {
        ObjectMapper mapper = new ObjectMapper();
        
        // Create some messages
        java.util.List<Message> messages = java.util.Arrays.asList(
            new Message(0, System.currentTimeMillis(), "key1", "value1".getBytes(), 0),
            new Message(1, System.currentTimeMillis(), "key2", "value2".getBytes(), 0)
        );
        
        // Create a fetch response
        FetchResponse response = new FetchResponse("456", "test-topic", 0, messages);
        
        // Serialize to JSON
        String json = mapper.writeValueAsString(response);
        System.out.println("FetchResponse Serialized: " + json);
        
        // Deserialize back
        Response deserialized = mapper.readValue(json, Response.class);
        
        assertNotNull(deserialized);
        assertTrue(deserialized instanceof FetchResponse);
        assertEquals("456", deserialized.getCorrelationId());
        
        FetchResponse deserializedFetch = (FetchResponse) deserialized;
        assertEquals("test-topic", deserializedFetch.getTopic());
        assertEquals(0, deserializedFetch.getPartition());
        assertEquals(2, deserializedFetch.getMessages().size());
    }
}