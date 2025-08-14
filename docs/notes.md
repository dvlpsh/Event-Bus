# Generalised notes from the code base

- [`@JsonCreator`](https://www.baeldung.com/jackson-annotations#1-jsoncreator) is an annotation used for unmarshalling a JSON input
- [`@JsonProperty`](https://www.baeldung.com/jackson-annotations#1-jsonproperty) is an annotation to mark the property name of the Json attribute
- [`@JsonIgnore`](https://www.baeldung.com/jackson-annotations#2-jsonignore) is used to ignore the property id from serialization:

# Specific notes:
## Serialization 
the Event Bus system uses two different serialization formats depending on the context:

### 1. Network Protocol Serialization (JSON)

For client-broker communication, the system uses JSON serialization via Jackson:

Format: JSON over TCP

Location: src/main/java/com/eventbus/network/ProtocolHandler.java

Example ProduceRequest:
```
{
"type": "PRODUCE",
"correlationId": "123",
"clientId": "test-client",
"topic": "test-topic",
"partition": 0,
"key": "test-key",
"value": "dGVzdC12YWx1ZQ=="
}
```
Example FetchResponse:
```
{
    "type": "FETCH",
    "correlationId": "456",
    "topic": "test-topic",
    "partition": 0,
    "messages": [
        {
            "offset": 0,
            "timestamp": 1755075253550,
            "key": "key1",
            "value": "dmFsdWUx",
            "partition": 0
        },
        {
            "offset": 1,
            "timestamp": 1755075253550,
            "key": "key2",
            "value": "dmFsdWUy",
            "partition": 0
        }
    ]
}
```
#### Key Features:
- Uses Jackson @JsonTypeInfo for polymorphic request/response types
- Binary data (byte arrays) are Base64 encoded in JSON
- UTF-8 encoding for network transport

---
### 2. Storage Serialization (Binary)

For persistent storage, individual messages use custom binary format:

Format: Custom Binary Protocol

Location: src/main/java/com/eventbus/protocol/Message.java#L66

Binary Layout:

[offset:8][timestamp:8][partition:4][keyLen:4][keyBytes:N][valueLen:4][valueBytes:N]

Example Message Serialization:

Message msg = new Message(42, 1755075253550L, "user123", "Hello World".getBytes(), 0);
ByteBuffer buffer = msg.serialize();

Binary Structure:
Offset:     42 (8 bytes - long)
Timestamp:  1755075253550 (8 bytes - long)
Partition:  0 (4 bytes - int)
Key Length: 7 (4 bytes - int)
Key Data:   "user123" (7 bytes - UTF-8)
Value Length: 11 (4 bytes - int)
Value Data: "Hello World" (11 bytes - raw bytes)
Total: 42 bytes

#### Key Features:
- Fixed-width fields for metadata (offset, timestamp, partition)
- Length-prefixed strings and byte arrays
- Null values encoded as length = -1
- Efficient for disk storage and reading

---
### Serialization Flow:

1. Client → Broker: JSON serialization via ProtocolHandler
2. Broker Storage: Binary serialization via Message.serialize()
3. Broker → Client: JSON serialization via ProtocolHandler

This dual approach optimizes for:
- Network: Human-readable JSON for debugging/interoperability
- Storage: Compact binary format for performance and space efficiency
