#!/bin/bash

# Event Bus Broker Stop Script

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

# PID file location
PID_FILE="$PROJECT_DIR/logs/event-bus.pid"

# Function to check if process is running
is_running() {
    [ -f "$PID_FILE" ] && kill -0 "$(cat "$PID_FILE")" 2>/dev/null
}

# Function to stop the broker
stop_broker() {
    if [ -f "$PID_FILE" ]; then
        PID=$(cat "$PID_FILE")
        echo "Stopping Event Bus Broker (PID: $PID)..."
        
        if kill -0 "$PID" 2>/dev/null; then
            # Try graceful shutdown first
            kill -TERM "$PID"
            
            # Wait up to 30 seconds for graceful shutdown
            for i in {1..30}; do
                if ! kill -0 "$PID" 2>/dev/null; then
                    echo "Event Bus Broker stopped gracefully"
                    rm -f "$PID_FILE"
                    exit 0
                fi
                sleep 1
            done
            
            # Force kill if still running
            echo "Forcing shutdown..."
            kill -KILL "$PID" 2>/dev/null
            
            # Wait a bit more
            sleep 2
            
            if kill -0 "$PID" 2>/dev/null; then
                echo "Error: Unable to stop Event Bus Broker"
                exit 1
            else
                echo "Event Bus Broker force stopped"
                rm -f "$PID_FILE"
            fi
        else
            echo "Event Bus Broker is not running (stale PID file)"
            rm -f "$PID_FILE"
        fi
    else
        echo "Event Bus Broker is not running (no PID file found)"
    fi
}

# Parse command line arguments
case "${1:-}" in
    --force|-f)
        if [ -f "$PID_FILE" ]; then
            PID=$(cat "$PID_FILE")
            echo "Force stopping Event Bus Broker (PID: $PID)..."
            kill -KILL "$PID" 2>/dev/null || true
            rm -f "$PID_FILE"
        else
            echo "Event Bus Broker is not running"
        fi
        ;;
    --help|-h)
        echo "Usage: $0 [--force|-f] [--help|-h]"
        echo "  --force, -f    Force stop the broker immediately"
        echo "  --help, -h     Show this help message"
        exit 0
        ;;
    "")
        stop_broker
        ;;
    *)
        echo "Unknown option: $1"
        echo "Use --help for usage information"
        exit 1
        ;;
esac