package com.eventbus.protocol;

import com.fasterxml.jackson.annotation.JsonCreator;
import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonProperty;
import java.nio.ByteBuffer;
import java.util.Objects;

public class Message {
    private final long offset;
    private final long timestamp;
    private final String key;
    private final byte[] value;
    private final int partition;
    
    @JsonCreator
    public Message(@JsonProperty("offset") long offset, 
                  @JsonProperty("timestamp") long timestamp, 
                  @JsonProperty("key") String key, 
                  @JsonProperty("value") byte[] value, 
                  @JsonProperty("partition") int partition) {
        this.offset = offset;
        this.timestamp = timestamp;
        this.key = key;
        this.value = value != null ? value.clone() : null;
        this.partition = partition;
    }
    
    public long getOffset() {
        return offset;
    }
    
    public long getTimestamp() {
        return timestamp;
    }
    
    public String getKey() {
        return key;
    }
    
    public byte[] getValue() {
        return value != null ? value.clone() : null;
    }
    
    public int getPartition() {
        return partition;
    }
    
    @JsonIgnore
    public int getSize() {
        int size = 8 + 8 + 4; // offset + timestamp + partition
        if (key != null) {
            size += 4 + key.getBytes().length; // length + key bytes
        } else {
            size += 4; // null key marker
        }
        if (value != null) {
            size += 4 + value.length; // length + value bytes
        } else {
            size += 4; // null value marker
        }
        return size;
    }
    
    @JsonIgnore
    public ByteBuffer serialize() {
        ByteBuffer buffer = ByteBuffer.allocate(getSize());
        buffer.putLong(offset);
        buffer.putLong(timestamp);
        buffer.putInt(partition);
        
        if (key != null) {
            byte[] keyBytes = key.getBytes();
            buffer.putInt(keyBytes.length);
            buffer.put(keyBytes);
        } else {
            buffer.putInt(-1);
        }
        
        if (value != null) {
            buffer.putInt(value.length);
            buffer.put(value);
        } else {
            buffer.putInt(-1);
        }
        
        buffer.flip();
        return buffer;
    }
    
    public static Message deserialize(ByteBuffer buffer) {
        long offset = buffer.getLong();
        long timestamp = buffer.getLong();
        int partition = buffer.getInt();
        
        String key = null;
        int keyLength = buffer.getInt();
        if (keyLength >= 0) {
            byte[] keyBytes = new byte[keyLength];
            buffer.get(keyBytes);
            key = new String(keyBytes);
        }
        
        byte[] value = null;
        int valueLength = buffer.getInt();
        if (valueLength >= 0) {
            value = new byte[valueLength];
            buffer.get(value);
        }
        
        return new Message(offset, timestamp, key, value, partition);
    }
    
    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (o == null || getClass() != o.getClass()) return false;
        Message message = (Message) o;
        return offset == message.offset &&
               timestamp == message.timestamp &&
               partition == message.partition &&
               Objects.equals(key, message.key) &&
               java.util.Arrays.equals(value, message.value);
    }
    /*
    31 * result - Multiplies the existing hash by 31 (a prime number)
    - Prime multiplier: 31 is chosen because it's an odd prime, which provides good hash distribution
    - Performance: 31 * i can be optimized by the JVM as (i << 5) - i (bit shift)
     */
    @Override
    public int hashCode() {
        int result = Objects.hash(offset, timestamp, key, partition);
        result = 31 * result + java.util.Arrays.hashCode(value);
        return result;
    }
    
    @Override
    public String toString() {
        return "Message{" +
                "offset=" + offset +
                ", timestamp=" + timestamp +
                ", key='" + key + '\'' +
                ", valueSize=" + (value != null ? value.length : 0) +
                ", partition=" + partition +
                '}';
    }
}