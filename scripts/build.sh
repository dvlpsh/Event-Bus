#!/bin/bash

# Event Bus Build Script

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"

echo "Building Event Bus..."
echo "Project directory: $PROJECT_DIR"

# Change to project directory
cd "$PROJECT_DIR"

# Clean previous builds
echo "Cleaning previous builds..."
if command -v mvn &> /dev/null; then
    mvn clean
else
    echo "Maven not found. Skipping clean."
fi

# Run tests
echo "Running tests..."
if command -v mvn &> /dev/null; then
    mvn test
else
    echo "Maven not found. Skipping tests."
fi

# Build the project
echo "Building project..."
if command -v mvn &> /dev/null; then
    mvn package -DskipTests
else
    echo "Error: Maven is required to build the project"
    exit 1
fi

# Check if JAR was created
JAR_FILE="target/event-bus-1.0.0-SNAPSHOT.jar"
if [ -f "$JAR_FILE" ]; then
    echo "Build successful! JAR created: $JAR_FILE"
    echo "File size: $(du -h "$JAR_FILE" | cut -f1)"
else
    echo "Error: JAR file not created"
    exit 1
fi

# Make scripts executable
echo "Making scripts executable..."
chmod +x bin/*.sh
chmod +x scripts/*.sh

echo "Build completed successfully!"
echo ""
echo "To start the broker:"
echo "  ./bin/start-broker.sh"
echo ""
echo "To use the console tool:"
echo "  ./bin/event-bus-console.sh --help"