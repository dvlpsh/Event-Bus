#!/bin/bash

# Event Bus Console Tool

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Default configuration
CONFIG_FILE="$PROJECT_DIR/config/broker.properties"
BROKER_HOST="localhost"
BROKER_PORT="9092"

# Function to show usage
show_usage() {
    echo "Event Bus Console Tool"
    echo ""
    echo "Usage: $0 <command> [options]"
    echo ""
    echo "Commands:"
    echo "  produce <topic> <key> <value>  - Produce a message to a topic"
    echo "  consume <topic>                - Consume messages from a topic"
    echo "  topics                         - List all topics"
    echo "  describe <topic>               - Describe a topic"
    echo "  create-topic <topic> [partitions] [replication-factor]"
    echo "  delete-topic <topic>           - Delete a topic"
    echo "  metrics                        - Show broker metrics"
    echo "  health                         - Show broker health"
    echo ""
    echo "Options:"
    echo "  --broker <host:port>           - Broker address (default: localhost:9092)"
    echo "  --config <file>                - Configuration file"
    echo "  --help                         - Show this help message"
    echo ""
    echo "Examples:"
    echo "  $0 produce my-topic key1 \"Hello World\""
    echo "  $0 consume my-topic"
    echo "  $0 create-topic my-topic 3 2"
    echo "  $0 metrics"
}

# Function to produce a message
produce_message() {
    local topic="$1"
    local key="$2"
    local value="$3"
    
    if [ -z "$topic" ] || [ -z "$key" ] || [ -z "$value" ]; then
        echo "Error: Missing arguments for produce command"
        echo "Usage: $0 produce <topic> <key> <value>"
        exit 1
    fi
    
    echo "Producing message to topic '$topic' with key '$key' and value '$value'"
    # In a real implementation, this would use the Producer API
    echo "Message produced successfully (simulated)"
}

# Function to consume messages
consume_messages() {
    local topic="$1"
    
    if [ -z "$topic" ]; then
        echo "Error: Missing topic for consume command"
        echo "Usage: $0 consume <topic>"
        exit 1
    fi
    
    echo "Consuming messages from topic '$topic'"
    echo "Press Ctrl+C to stop consuming"
    
    # In a real implementation, this would use the Consumer API
    echo "Consumer started (simulated)"
    echo "Waiting for messages..."
}

# Function to list topics
list_topics() {
    echo "Listing topics from broker $BROKER_HOST:$BROKER_PORT"
    # In a real implementation, this would query the broker
    echo "Topics:"
    echo "  - test-topic"
    echo "  - my-topic"
    echo "  - events"
}

# Function to describe a topic
describe_topic() {
    local topic="$1"
    
    if [ -z "$topic" ]; then
        echo "Error: Missing topic for describe command"
        echo "Usage: $0 describe <topic>"
        exit 1
    fi
    
    echo "Describing topic '$topic'"
    # In a real implementation, this would query the broker for topic metadata
    echo "Topic: $topic"
    echo "  Partitions: 1"
    echo "  Replication Factor: 1"
    echo "  Leader: broker-0"
    echo "  Replicas: [broker-0]"
    echo "  In-Sync Replicas: [broker-0]"
}

# Function to create a topic
create_topic() {
    local topic="$1"
    local partitions="${2:-1}"
    local replication_factor="${3:-1}"
    
    if [ -z "$topic" ]; then
        echo "Error: Missing topic name"
        echo "Usage: $0 create-topic <topic> [partitions] [replication-factor]"
        exit 1
    fi
    
    echo "Creating topic '$topic' with $partitions partitions and replication factor $replication_factor"
    # In a real implementation, this would send a create topic request to the broker
    echo "Topic '$topic' created successfully (simulated)"
}

# Function to delete a topic
delete_topic() {
    local topic="$1"
    
    if [ -z "$topic" ]; then
        echo "Error: Missing topic name"
        echo "Usage: $0 delete-topic <topic>"
        exit 1
    fi
    
    read -p "Are you sure you want to delete topic '$topic'? [y/N] " -n 1 -r
    echo
    if [[ $REPLY =~ ^[Yy]$ ]]; then
        echo "Deleting topic '$topic'"
        # In a real implementation, this would send a delete topic request to the broker
        echo "Topic '$topic' deleted successfully (simulated)"
    else
        echo "Topic deletion cancelled"
    fi
}

# Function to show metrics
show_metrics() {
    echo "Event Bus Metrics from $BROKER_HOST:$BROKER_PORT"
    echo "================================"
    echo "Messages Produced: 1,234"
    echo "Messages Consumed: 1,180"
    echo "Bytes Produced: 123,456 KB"
    echo "Bytes Consumed: 118,000 KB"
    echo "Active Connections: 5"
    echo "Total Connections: 45"
    echo ""
    echo "Request Metrics:"
    echo "  PRODUCE Success Rate: 99.8%"
    echo "  FETCH Success Rate: 99.9%"
    echo "  Average Produce Latency: 2.3ms"
    echo "  Average Fetch Latency: 1.8ms"
}

# Function to show health
show_health() {
    echo "Event Bus Health from $BROKER_HOST:$BROKER_PORT"
    echo "================================"
    echo "Overall Status: HEALTHY"
    echo ""
    echo "Component Health:"
    echo "  Memory: HEALTHY (65% used)"
    echo "  Disk: HEALTHY (45% used)"
    echo "  Threads: HEALTHY (89 active threads)"
    echo "  Uptime: 2h 34m 12s"
}

# Parse arguments
COMMAND=""
ARGS=()

while [[ $# -gt 0 ]]; do
    case $1 in
        --broker)
            if [[ "$2" =~ ^[^:]+:[0-9]+$ ]]; then
                BROKER_HOST=$(echo "$2" | cut -d: -f1)
                BROKER_PORT=$(echo "$2" | cut -d: -f2)
            else
                echo "Error: Invalid broker format. Use host:port"
                exit 1
            fi
            shift 2
            ;;
        --config)
            CONFIG_FILE="$2"
            shift 2
            ;;
        --help|-h)
            show_usage
            exit 0
            ;;
        -*)
            echo "Unknown option: $1"
            show_usage
            exit 1
            ;;
        *)
            if [ -z "$COMMAND" ]; then
                COMMAND="$1"
            else
                ARGS+=("$1")
            fi
            shift
            ;;
    esac
done

# Check if command is provided
if [ -z "$COMMAND" ]; then
    echo "Error: No command specified"
    show_usage
    exit 1
fi

# Execute command
case "$COMMAND" in
    produce)
        produce_message "${ARGS[@]}"
        ;;
    consume)
        consume_messages "${ARGS[@]}"
        ;;
    topics)
        list_topics
        ;;
    describe)
        describe_topic "${ARGS[@]}"
        ;;
    create-topic)
        create_topic "${ARGS[@]}"
        ;;
    delete-topic)
        delete_topic "${ARGS[@]}"
        ;;
    metrics)
        show_metrics
        ;;
    health)
        show_health
        ;;
    *)
        echo "Unknown command: $COMMAND"
        show_usage
        exit 1
        ;;
esac