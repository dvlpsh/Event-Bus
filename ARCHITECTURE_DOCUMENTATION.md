# Event Bus Architecture Documentation

## Overview
The Event Bus is a distributed message streaming system similar to Apache Kafka, built in Java. It provides producer-consumer messaging with topics, partitions, and persistent storage.

## Module Structure

The system is organized into the following modules:

1. **Protocol Module** - Message serialization and communication protocols
2. **Producer Module** - Message publishing functionality  
3. **Consumer Module** - Message consumption functionality
4. **Broker Module** - Central message broker and coordination
5. **Storage Module** - Persistent message storage
6. **Network Module** - Network communication layer
7. **Cluster Module** - Distributed coordination and metadata management
8. **Replication Module** - Data replication across brokers
9. **Monitoring Module** - Health monitoring and metrics
10. **Utils Module** - Common utilities
11. **Integration Tests** - End-to-end testing

---

## 1. Protocol Module (`com.eventbus.protocol`)

### Abstract Base Classes

#### [`Request.java`](src/main/java/com/eventbus/protocol/Request.java)
**Purpose**: Abstract base class for all client requests to the broker.

**Methods**:
- [`Request(String correlationId, String clientId)`](src/main/java/com/eventbus/protocol/Request.java) - Constructor
- [`String getCorrelationId()`](src/main/java/com/eventbus/protocol/Request.java) - Gets unique request identifier
- [`String getClientId()`](src/main/java/com/eventbus/protocol/Request.java) - Gets client identifier
- [`abstract RequestType getType()`](src/main/java/com/eventbus/protocol/Request.java) - Gets request type (implemented by subclasses)

**Features**:
- Uses Jackson `@JsonTypeInfo` for polymorphic serialization
- Supports request types: PRODUCE, FETCH, METADATA

---

#### [`Response.java`](src/main/java/com/eventbus/protocol/Response.java)
**Purpose**: Abstract base class for all broker responses to clients.

**Methods**:
- `Response(String correlationId)` - Constructor
- `String getCorrelationId()` - Gets correlation ID matching the request

**Features**:
- Uses Jackson `@JsonTypeInfo` for polymorphic serialization
- Supports response types: PRODUCE, FETCH, METADATA, ERROR

---

### Request Implementations

#### [`ProduceRequest.java`](src/main/java/com/eventbus/protocol/ProduceRequest.java)
**Purpose**: Client request to publish a message to a topic partition.

**Methods**:
- [`ProduceRequest(...)`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Constructor with Jackson annotations
- [`@JsonIgnore RequestType getType()`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Returns PRODUCE type
- [`String getTopic()`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Gets target topic name
- [`int getPartition()`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Gets target partition number
- [`String getKey()`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Gets message key for partitioning
- [`byte[] getValue()`](src/main/java/com/eventbus/protocol/ProduceRequest.java) - Gets message payload

---

#### [`FetchRequest.java`](src/main/java/com/eventbus/protocol/FetchRequest.java)
**Purpose**: Client request to retrieve messages from a topic partition.

**Methods**:
- `FetchRequest(String correlationId, String clientId, String topic, int partition, long offset, int maxBytes)` - Constructor with Jackson annotations
- `@JsonIgnore RequestType getType()` - Returns FETCH type
- `String getTopic()` - Gets topic to fetch from
- `int getPartition()` - Gets partition to fetch from
- `long getOffset()` - Gets starting offset for fetch
- `int getMaxBytes()` - Gets maximum bytes to fetch

---

#### [`MetadataRequest.java`](src/main/java/com/eventbus/protocol/MetadataRequest.java)
**Purpose**: Client request to retrieve topic metadata information.

**Methods**:
- `MetadataRequest(String correlationId, String clientId, String topic)` - Constructor with Jackson annotations
- `@JsonIgnore RequestType getType()` - Returns METADATA type
- `String getTopic()` - Gets topic to get metadata for

---

### Response Implementations

#### [`ProduceResponse.java`](src/main/java/com/eventbus/protocol/ProduceResponse.java)
**Purpose**: Broker response confirming message publication.

**Methods**:
- `ProduceResponse(String correlationId, String topic, int partition, long offset)` - Constructor with Jackson annotations
- `String getTopic()` - Gets topic where message was stored
- `int getPartition()` - Gets partition where message was stored
- `long getOffset()` - Gets assigned offset for the message

---

#### [`FetchResponse.java`](src/main/java/com/eventbus/protocol/FetchResponse.java)
**Purpose**: Broker response containing fetched messages.

**Methods**:
- `FetchResponse(String correlationId, String topic, int partition, List<Message> messages)` - Constructor with Jackson annotations
- `String getTopic()` - Gets topic messages were fetched from
- `int getPartition()` - Gets partition messages were fetched from
- `List<Message> getMessages()` - Gets list of fetched messages

---

#### [`MetadataResponse.java`](src/main/java/com/eventbus/protocol/MetadataResponse.java)
**Purpose**: Broker response containing topic metadata.

**Methods**:
- `MetadataResponse(String correlationId, String topic, int partitions, String leader)` - Constructor with Jackson annotations
- `String getTopic()` - Gets topic name
- `int getPartitions()` - Gets number of partitions
- `String getLeader()` - Gets leader broker information

---

#### [`ErrorResponse.java`](src/main/java/com/eventbus/protocol/ErrorResponse.java)
**Purpose**: Broker response indicating an error occurred.

**Methods**:
- `ErrorResponse(String correlationId, String error, String message)` - Constructor with Jackson annotations
- `String getError()` - Gets error type/code
- `String getMessage()` - Gets detailed error message

---

### Data Classes

#### [`Message.java`](src/main/java/com/eventbus/protocol/Message.java)
**Purpose**: Represents a single message stored in the event bus.

**Methods**:
- `Message(long offset, long timestamp, String key, byte[] value, int partition)` - Constructor with Jackson annotations
- `long getOffset()` - Gets message offset within partition
- `long getTimestamp()` - Gets message timestamp
- `String getKey()` - Gets message key
- `byte[] getValue()` - Gets message payload (cloned for safety)
- `int getPartition()` - Gets partition number
- `@JsonIgnore int getSize()` - Calculates serialized size
- `@JsonIgnore ByteBuffer serialize()` - Serializes to binary format
- `static Message deserialize(ByteBuffer buffer)` - Deserializes from binary format
- `boolean equals(Object o)` - Equality comparison
- `int hashCode()` - Hash code calculation
- `String toString()` - String representation

---

## 2. Producer Module (`com.eventbus.producer`)

#### [`Producer.java`](src/main/java/com/eventbus/producer/Producer.java)
**Purpose**: Client API for publishing messages to the Event Bus.

**Key Inner Classes**:
- `ProducerRecord` - Represents a message to be produced
- `ProduceResult` - Result of a successful produce operation

**Methods**:
- `Producer(Properties config)` - Constructor with configuration
- `Future<ProduceResult> send(ProducerRecord record)` - Asynchronously sends message
- `void flush()` - Blocks until all pending sends complete
- `void close()` - Closes producer and releases resources

**ProducerRecord Methods**:
- `ProducerRecord(String topic, String key, byte[] value)` - Constructor
- `String getTopic()`, `String getKey()`, `byte[] getValue()` - Getters

**ProduceResult Methods**:
- `ProduceResult(String topic, int partition, long offset)` - Constructor
- `String getTopic()`, `int getPartition()`, `long getOffset()` - Getters

---

#### [`Partitioner.java`](src/main/java/com/eventbus/producer/Partitioner.java)
**Purpose**: Determines which partition to send messages to.

**Methods**:
- `int partition(String topic, String key, byte[] value, int numPartitions)` - Calculates target partition
- Uses hash-based partitioning for keys, round-robin for null keys

---

## 3. Consumer Module (`com.eventbus.consumer`)

#### [`Consumer.java`](src/main/java/com/eventbus/consumer/Consumer.java)
**Purpose**: Client API for consuming messages from the Event Bus.

**Key Inner Classes**:
- `ConsumerRecord` - Represents a consumed message
- `ConsumerRecords` - Collection of consumed records

**Methods**:
- `Consumer(Properties config)` - Constructor with configuration
- `void subscribe(String topic)` - Subscribes to a topic
- `ConsumerRecords poll(Duration timeout)` - Polls for new messages
- `void close()` - Closes consumer and releases resources

**ConsumerRecord Methods**:
- `ConsumerRecord(String topic, int partition, long offset, String key, byte[] value)` - Constructor
- `String getTopic()`, `int getPartition()`, `long getOffset()`, `String getKey()`, `byte[] getValue()` - Getters

**ConsumerRecords Methods**:
- `ConsumerRecords()` - Constructor
- `void add(ConsumerRecord record)` - Adds a record
- `Iterator<ConsumerRecord> iterator()` - Iterates over records
- `boolean isEmpty()`, `int count()` - Collection operations

---

#### [`OffsetManager.java`](src/main/java/com/eventbus/consumer/OffsetManager.java)
**Purpose**: Manages consumer offset tracking and persistence.

**Methods**:
- `OffsetManager(String groupId)` - Constructor with consumer group ID
- `long getOffset(String topic, int partition)` - Gets current offset for topic-partition
- `void updateOffset(String topic, int partition, long offset)` - Updates offset
- `void saveOffsets()` - Persists offsets to disk
- `void loadOffsets()` - Loads offsets from disk

---

## 4. Broker Module (`com.eventbus.broker`)

#### [`BrokerServer.java`](src/main/java/com/eventbus/broker/BrokerServer.java)
**Purpose**: Main broker server that coordinates all broker functionality.

**Methods**:
- `BrokerServer(Properties config)` - Constructor with broker configuration
- `void start()` - Starts all broker subsystems
- `void close()` - Gracefully shuts down broker
- Private initialization methods for each subsystem

**Subsystems Managed**:
- LogManager (storage)
- TopicManager (topic metadata)
- PartitionManager (partition assignments)
- ClusterManager (cluster coordination)
- MetadataManager (distributed metadata)
- ReplicaManager (replication)
- RequestHandler (request processing)
- SocketServer (network communication)

---

#### [`TopicManager.java`](src/main/java/com/eventbus/broker/TopicManager.java)
**Purpose**: Manages topic creation, configuration, and metadata.

**Methods**:
- `TopicManager(String metadataFile)` - Constructor with metadata file path
- `void createTopic(String topicName, int partitions, int replicationFactor)` - Creates new topic
- `boolean topicExists(String topicName)` - Checks if topic exists
- `int getPartitionCount(String topicName)` - Gets partition count for topic
- `int getReplicationFactor(String topicName)` - Gets replication factor
- `Set<String> getAllTopics()` - Gets all topic names
- `void saveTopicMetadata()` - Persists topic metadata
- `void loadTopicMetadata()` - Loads topic metadata from disk

---

#### [`PartitionManager.java`](src/main/java/com/eventbus/broker/PartitionManager.java)
**Purpose**: Manages partition assignments and leadership.

**Methods**:
- `PartitionManager(int brokerId)` - Constructor with broker ID
- `void assignPartitions(String topic, int partitions, int replicationFactor, Set<Integer> availableBrokers)` - Assigns partitions to brokers
- `boolean isLeader(String topic, int partition)` - Checks if this broker is partition leader
- `int getLeader(String topic, int partition)` - Gets leader broker for partition
- `List<Integer> getReplicas(String topic, int partition)` - Gets replica brokers for partition

---

#### [`RequestHandler.java`](src/main/java/com/eventbus/broker/RequestHandler.java)
**Purpose**: Processes client requests and coordinates responses.

**Methods**:
- `RequestHandler(LogManager logManager, TopicManager topicManager, PartitionManager partitionManager)` - Constructor
- `Response handleRequest(Request request)` - Main request processing method
- `ProduceResponse handleProduceRequest(ProduceRequest request)` - Handles message production
- `FetchResponse handleFetchRequest(FetchRequest request)` - Handles message fetching
- `MetadataResponse handleMetadataRequest(MetadataRequest request)` - Handles metadata requests

---

## 5. Storage Module (`com.eventbus.storage`)

#### [`LogManager.java`](src/main/java/com/eventbus/storage/LogManager.java)
**Purpose**: Manages persistent storage of messages across all topics and partitions.

**Methods**:
- `LogManager(String logDirectory)` - Constructor with storage directory
- `void appendMessage(String topic, int partition, Message message)` - Stores a new message
- `List<Message> readMessages(String topic, int partition, long startOffset, int maxMessages)` - Reads messages
- `long getHighWatermark(String topic, int partition)` - Gets highest offset
- `void createPartition(String topic, int partition)` - Creates new partition storage
- `void close()` - Closes all log segments and releases resources
- `void loadExistingLogs()` - Loads existing logs on startup

---

#### [`LogSegment.java`](src/main/java/com/eventbus/storage/LogSegment.java)
**Purpose**: Manages storage for a single topic-partition with efficient file I/O.

**Methods**:
- `LogSegment(String topic, int partition, long baseOffset, String logDirectory)` - Constructor
- `long append(Message message)` - Appends message and returns assigned offset
- `List<Message> read(long startOffset, int maxMessages)` - Reads messages from offset
- `long getHighWatermark()` - Gets highest committed offset
- `long getBaseOffset()` - Gets starting offset for this segment
- `boolean shouldRoll(long maxSegmentSize)` - Checks if segment should be rotated
- `void close()` - Closes segment files
- `void flush()` - Forces data to disk

---

## 6. Network Module (`com.eventbus.network`)

#### [`SocketServer.java`](src/main/java/com/eventbus/network/SocketServer.java)
**Purpose**: Netty-based network server for handling client connections.

**Methods**:
- `SocketServer(String host, int port, RequestProcessor requestProcessor)` - Constructor
- `void start()` - Starts Netty server and begins accepting connections
- `void shutdown()` - Gracefully shuts down server and closes connections

**Features**:
- Uses Netty NIO for high-performance networking
- Handles multiple concurrent client connections
- Integrates with ProtocolHandler for message parsing

---

#### [`ProtocolHandler.java`](src/main/java/com/eventbus/network/ProtocolHandler.java)
**Purpose**: Handles serialization/deserialization of protocol messages.

**Methods**:
- `ProtocolHandler()` - Constructor with Jackson ObjectMapper
- `Request decodeRequest(String json)` - Deserializes JSON to Request object
- `String encodeResponse(Response response)` - Serializes Response object to JSON

**Features**:
- Uses Jackson for JSON serialization with polymorphic type handling
- Handles all request/response types transparently
- Provides error handling for malformed messages

---

#### [`RequestProcessor.java`](src/main/java/com/eventbus/network/RequestProcessor.java)
**Purpose**: Processes incoming network requests and manages client sessions.

**Methods**:
- `RequestProcessor(RequestHandler requestHandler)` - Constructor
- `void channelActive(ChannelHandlerContext ctx)` - Handles new client connections
- `void channelInactive(ChannelHandlerContext ctx)` - Handles client disconnections
- `void channelRead0(ChannelHandlerContext ctx, String message)` - Processes incoming messages

**Features**:
- Integrates with Netty channel pipeline
- Manages client connection lifecycle
- Coordinates with RequestHandler for business logic

---

#### [`ConnectionManager.java`](src/main/java/com/eventbus/network/ConnectionManager.java)
**Purpose**: Client-side connection management for producers and consumers.

**Methods**:
- `ConnectionManager(String host, int port)` - Constructor with broker address
- `void connect()` - Establishes connection to broker
- `Future<Response> sendRequest(Request request)` - Sends request and returns future response
- `void close()` - Closes connection and releases resources

**Features**:
- Maintains persistent connection to broker
- Handles request/response correlation
- Provides asynchronous communication API

---

## 7. Cluster Module (`com.eventbus.cluster`)

#### [`ClusterManager.java`](src/main/java/com/eventbus/cluster/ClusterManager.java)
**Purpose**: Manages cluster membership and broker coordination.

**Methods**:
- `ClusterManager(int brokerId, String host, int port, String dataDirectory)` - Constructor
- `void start()` - Starts cluster services and heartbeat
- `void addBroker(int brokerId, String address)` - Adds broker to cluster
- `void removeBroker(int brokerId)` - Removes broker from cluster
- `Set<Integer> getAliveBrokers()` - Gets currently active brokers
- `boolean isLeader()` - Checks if this broker is cluster leader
- `int getLeaderId()` - Gets current cluster leader ID
- `void close()` - Shuts down cluster services

---

#### [`MetadataManager.java`](src/main/java/com/eventbus/cluster/MetadataManager.java)
**Purpose**: Manages distributed metadata across cluster.

**Methods**:
- `MetadataManager(int brokerId, ClusterManager clusterManager)` - Constructor
- `void publishMetadata(String key, String value)` - Publishes metadata to cluster
- `String getMetadata(String key)` - Retrieves metadata value
- `void onMetadataUpdate(String key, String value)` - Handles metadata updates
- `void syncMetadata()` - Synchronizes metadata with other brokers

---

#### [`LeaderElection.java`](src/main/java/com/eventbus/cluster/LeaderElection.java)
**Purpose**: Handles cluster leader election process.

**Methods**:
- `LeaderElection(int brokerId, ClusterManager clusterManager)` - Constructor
- `void startElection()` - Initiates leader election
- `void handleElectionRequest(int candidateId)` - Processes election requests
- `void handleElectionResponse(int brokerId, boolean vote)` - Processes election votes
- `void becomeLeader()` - Transitions to leader role
- `void becomeFollower(int leaderId)` - Transitions to follower role

---

## 8. Replication Module (`com.eventbus.replication`)

#### [`ReplicaManager.java`](src/main/java/com/eventbus/replication/ReplicaManager.java)
**Purpose**: Manages data replication across broker replicas.

**Methods**:
- `ReplicaManager(int brokerId, ClusterManager clusterManager, LogManager logManager)` - Constructor
- `void replicateMessage(String topic, int partition, Message message)` - Replicates message to followers
- `void handleReplicationRequest(String topic, int partition, Message message)` - Processes replication from leader
- `void syncReplica(String topic, int partition, long offset)` - Synchronizes replica with leader
- `boolean isInSync(String topic, int partition, int replicaId)` - Checks if replica is in sync
- `void close()` - Shuts down replication services

---

## 9. Monitoring Module (`com.eventbus.monitoring`)

#### [`MetricsCollector.java`](src/main/java/com/eventbus/monitoring/MetricsCollector.java)
**Purpose**: Collects system performance metrics and statistics.

**Methods**:
- `MetricsCollector()` - Constructor initializing metrics storage
- `void recordMessageProduced(String topic, int partition)` - Records message production
- `void recordMessageConsumed(String topic, int partition)` - Records message consumption
- `void recordRequestLatency(long latencyMs)` - Records request processing time
- `Map<String, Object> getMetrics()` - Gets current metrics snapshot
- `void resetMetrics()` - Resets all collected metrics

---

#### [`HealthChecker.java`](src/main/java/com/eventbus/monitoring/HealthChecker.java)
**Purpose**: Monitors system health and broker availability.

**Methods**:
- `HealthChecker(BrokerServer brokerServer)` - Constructor with broker reference
- `boolean isHealthy()` - Checks overall broker health
- `HealthStatus checkStorage()` - Checks storage system health
- `HealthStatus checkNetwork()` - Checks network connectivity
- `HealthStatus checkReplication()` - Checks replication health
- `Map<String, HealthStatus> getDetailedStatus()` - Gets detailed health report

---

#### [`JMXReporter.java`](src/main/java/com/eventbus/monitoring/JMXReporter.java)
**Purpose**: Exposes metrics via JMX for monitoring tools.

**Methods**:
- `JMXReporter(MetricsCollector metricsCollector)` - Constructor
- `void start()` - Starts JMX reporting
- `void stop()` - Stops JMX reporting
- JMX MBean methods for exposing metrics to management tools

---

## 10. Utils Module (`com.eventbus.utils`)

#### [`ConfigUtils.java`](src/main/java/com/eventbus/utils/ConfigUtils.java)
**Purpose**: Utilities for configuration parsing and validation.

**Methods**:
- `static Properties loadConfig(String configFile)` - Loads configuration from file
- `static String getRequiredProperty(Properties props, String key)` - Gets required property with validation
- `static String getProperty(Properties props, String key, String defaultValue)` - Gets property with default
- `static int getIntProperty(Properties props, String key, int defaultValue)` - Gets integer property
- `static boolean getBooleanProperty(Properties props, String key, boolean defaultValue)` - Gets boolean property

---

#### [`TimeUtils.java`](src/main/java/com/eventbus/utils/TimeUtils.java)
**Purpose**: Time-related utilities and formatting.

**Methods**:
- `static long currentTimeMillis()` - Gets current timestamp
- `static String formatTimestamp(long timestamp)` - Formats timestamp for display
- `static long parseTimestamp(String timestampStr)` - Parses timestamp from string
- `static void sleep(long millis)` - Safe sleep utility

---

#### [`CrcUtils.java`](src/main/java/com/eventbus/utils/CrcUtils.java)
**Purpose**: CRC checksum utilities for data integrity.

**Methods**:
- `static long crc32(byte[] data)` - Calculates CRC32 checksum
- `static boolean validateChecksum(byte[] data, long expectedCrc)` - Validates data integrity
- `static byte[] appendChecksum(byte[] data)` - Appends checksum to data
- `static byte[] removeChecksum(byte[] dataWithCrc)` - Removes checksum from data

---

## 11. Main Entry Point

#### [`EventBusMain.java`](src/main/java/com/eventbus/EventBusMain.java)
**Purpose**: Main application entry point and broker startup.

**Methods**:
- `public static void main(String[] args)` - Application entry point
- `private static void startBroker(Properties config)` - Starts broker with configuration
- `private static void setupShutdownHook(BrokerServer broker)` - Sets up graceful shutdown

---

## 12. Test Modules

### Integration Tests (`com.eventbus.integration`)

#### [`EndToEndTest.java`](src/test/java/com/eventbus/integration/EndToEndTest.java)
**Purpose**: End-to-end integration testing of producer-broker-consumer flow.

**Methods**:
- `@BeforeEach void setUp()` - Sets up test environment with unique directories
- `@AfterEach void tearDown()` - Cleans up test resources
- `@Test void testProduceAndConsume()` - Tests basic message flow
- `@Test void testMultipleMessages()` - Tests multiple message handling
- `@Test void testIntegrationDisabled()` - Placeholder for integration tests

### Protocol Tests (`com.eventbus.protocol`)

#### [`JacksonTest.java`](src/test/java/com/eventbus/protocol/JacksonTest.java)
**Purpose**: Tests JSON serialization/deserialization of protocol classes.

**Methods**:
- `@Test void testProduceRequestSerialization()` - Tests ProduceRequest JSON handling
- `@Test void testFetchResponseSerialization()` - Tests FetchResponse JSON handling

---

## Architecture Patterns

### 1. **Modular Design**
- Clear separation of concerns across modules
- Each module has specific responsibilities
- Loose coupling between modules through interfaces

### 2. **Event-Driven Architecture**
- Asynchronous message processing
- Producer-consumer pattern with persistent queues
- Event sourcing through append-only logs

### 3. **Distributed Systems Patterns**
- Leader-follower replication
- Distributed consensus for metadata
- Partitioning for horizontal scaling

### 4. **Network Communication**
- Request-response protocol over TCP
- JSON serialization for cross-platform compatibility
- Connection pooling and management

### 5. **Persistent Storage**
- Append-only log files for durability
- Segmented logs for efficient management
- Configurable retention policies

This documentation provides a comprehensive overview of the Event Bus architecture, covering all classes, their methods, and their purposes within the distributed messaging system.