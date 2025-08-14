#!/bin/bash

# Event Bus Broker Startup Script

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# Default configuration
CONFIG_FILE="$PROJECT_DIR/config/broker.properties"
JVM_OPTS="-Xmx1G -Xms512M -server -XX:+UseG1GC"

# Parse command line arguments
while [[ $# -gt 0 ]]; do
    case $1 in
        -c|--config)
            CONFIG_FILE="$2"
            shift 2
            ;;
        -m|--memory)
            JVM_OPTS="-Xmx$2 -Xms512M -server -XX:+UseG1GC"
            shift 2
            ;;
        -h|--help)
            echo "Usage: $0 [-c config_file] [-m memory] [-h]"
            echo "  -c, --config    Configuration file path"
            echo "  -m, --memory    Maximum heap memory (e.g., 2G, 1024M)"
            echo "  -h, --help      Show this help message"
            exit 0
            ;;
        *)
            echo "Unknown option: $1"
            exit 1
            ;;
    esac
done

# Check if Java is available
if ! command -v java &> /dev/null; then
    echo "Error: Java is not installed or not in PATH"
    exit 1
fi

# Check if configuration file exists
if [[ ! -f "$CONFIG_FILE" ]]; then
    echo "Error: Configuration file not found: $CONFIG_FILE"
    exit 1
fi

# Check if JAR file exists
JAR_FILE="$PROJECT_DIR/target/event-bus-1.0.0-SNAPSHOT.jar"
if [[ ! -f "$JAR_FILE" ]]; then
    echo "Error: JAR file not found. Please run 'mvn package' first."
    exit 1
fi

echo "Starting Event Bus Broker..."
echo "Configuration: $CONFIG_FILE"
echo "JVM Options: $JVM_OPTS"

# Start the broker
exec java $JVM_OPTS -jar "$JAR_FILE" --config "$CONFIG_FILE"