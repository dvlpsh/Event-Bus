package com.eventbus.storage;

import com.eventbus.protocol.Message;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.*;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

public class LogSegment implements Closeable {
    private static final Logger logger = LoggerFactory.getLogger(LogSegment.class);
    
    private final String topicPartition;
    private final long baseOffset;
    private final Path logFile;
    private final Path indexFile;
    private final long maxSegmentSize;
    
    private FileChannel logChannel;
    private FileChannel indexChannel;
    private long nextOffset;
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    public LogSegment(String topicPartition, long baseOffset, Path logDir, long maxSegmentSize) throws IOException {
        this.topicPartition = topicPartition;
        this.baseOffset = baseOffset;
        this.maxSegmentSize = maxSegmentSize;
        this.nextOffset = baseOffset;
        
        this.logFile = logDir.resolve(String.format("%s-%020d.log", topicPartition, baseOffset));
        this.indexFile = logDir.resolve(String.format("%s-%020d.index", topicPartition, baseOffset));
        
        initializeFiles();
    }
    
    private void initializeFiles() throws IOException {
        Files.createDirectories(logFile.getParent());
        
        this.logChannel = FileChannel.open(logFile, 
            StandardOpenOption.CREATE, 
            StandardOpenOption.READ, 
            StandardOpenOption.WRITE);
            
        this.indexChannel = FileChannel.open(indexFile,
            StandardOpenOption.CREATE,
            StandardOpenOption.READ,
            StandardOpenOption.WRITE);
            
        // If files exist, recover the next offset
        if (logChannel.size() > 0) {
            recoverNextOffset();
        }
        
        logger.info("Initialized log segment for {} with base offset {}", topicPartition, baseOffset);
    }
    
    private void recoverNextOffset() throws IOException {
        long position = 0;
        long lastOffset = baseOffset;
        
        while (position < logChannel.size()) {
            ByteBuffer sizeBuffer = ByteBuffer.allocate(4);
            int bytesRead = logChannel.read(sizeBuffer, position);
            if (bytesRead < 4) break;
            
            sizeBuffer.flip();
            int messageSize = sizeBuffer.getInt();
            
            if (messageSize <= 0 || position + 4 + messageSize > logChannel.size()) {
                break;
            }
            
            ByteBuffer messageBuffer = ByteBuffer.allocate(messageSize);
            bytesRead = logChannel.read(messageBuffer, position + 4);
            if (bytesRead < messageSize) break;
            
            messageBuffer.flip();
            Message message = Message.deserialize(messageBuffer);
            lastOffset = message.getOffset();
            
            position += 4 + messageSize;
        }
        
        this.nextOffset = lastOffset + 1;
        logger.debug("Recovered next offset: {} for segment {}", nextOffset, baseOffset);
    }
    
    public boolean append(Message message) throws IOException {
        lock.writeLock().lock();
        try {
            if (isFull()) {
                return false;
            }
            
            ByteBuffer serialized = message.serialize();
            ByteBuffer sizeBuffer = ByteBuffer.allocate(4);
            sizeBuffer.putInt(serialized.remaining());
            sizeBuffer.flip();
            
            long position = logChannel.size();
            
            // Write message size first, then message
            logChannel.write(sizeBuffer, position);
            logChannel.write(serialized, position + 4);
            
            // Update index every 4KB or so
            if (position % 4096 == 0) {
                writeIndexEntry(message.getOffset(), position);
            }
            
            logChannel.force(false);
            nextOffset = message.getOffset() + 1;
            
            logger.debug("Appended message with offset {} to segment {}", message.getOffset(), baseOffset);
            return true;
            
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    private void writeIndexEntry(long offset, long position) throws IOException {
        ByteBuffer indexEntry = ByteBuffer.allocate(16);
        indexEntry.putLong(offset);
        indexEntry.putLong(position);
        indexEntry.flip();
        
        long indexPosition = indexChannel.size();
        indexChannel.write(indexEntry, indexPosition);
    }
    
    public List<Message> read(long startOffset, int maxMessages) throws IOException {
        lock.readLock().lock();
        try {
            List<Message> messages = new ArrayList<>();
            long position = findPosition(startOffset);
            
            if (position < 0) {
                return messages;
            }
            
            int messagesRead = 0;
            while (position < logChannel.size() && messagesRead < maxMessages) {
                ByteBuffer sizeBuffer = ByteBuffer.allocate(4);
                int bytesRead = logChannel.read(sizeBuffer, position);
                if (bytesRead < 4) break;
                
                sizeBuffer.flip();
                int messageSize = sizeBuffer.getInt();
                
                if (messageSize <= 0 || position + 4 + messageSize > logChannel.size()) {
                    break;
                }
                
                ByteBuffer messageBuffer = ByteBuffer.allocate(messageSize);
                bytesRead = logChannel.read(messageBuffer, position + 4);
                if (bytesRead < messageSize) break;
                
                messageBuffer.flip();
                Message message = Message.deserialize(messageBuffer);
                
                if (message.getOffset() >= startOffset) {
                    messages.add(message);
                    messagesRead++;
                }
                
                position += 4 + messageSize;
            }
            
            return messages;
            
        } finally {
            lock.readLock().unlock();
        }
    }
    
    private long findPosition(long offset) throws IOException {
        if (offset < baseOffset) {
            return -1;
        }
        
        // Use index to find approximate position
        long indexEntries = indexChannel.size() / 16;
        if (indexEntries == 0) {
            return 0;
        }
        
        // Binary search in index
        long left = 0;
        long right = indexEntries - 1;
        long position = 0;
        
        while (left <= right) {
            long mid = (left + right) / 2;
            ByteBuffer indexEntry = ByteBuffer.allocate(16);
            indexChannel.read(indexEntry, mid * 16);
            indexEntry.flip();
            
            long indexOffset = indexEntry.getLong();
            long indexPosition = indexEntry.getLong();
            
            if (indexOffset <= offset) {
                position = indexPosition;
                left = mid + 1;
            } else {
                right = mid - 1;
            }
        }
        
        return position;
    }
    
    public boolean isFull() throws IOException {
        return logChannel.size() >= maxSegmentSize;
    }
    
    public long getBaseOffset() {
        return baseOffset;
    }
    
    public long getNextOffset() {
        lock.readLock().lock();
        try {
            return nextOffset;
        } finally {
            lock.readLock().unlock();
        }
    }
    
    public long size() throws IOException {
        lock.readLock().lock();
        try {
            return logChannel.size();
        } finally {
            lock.readLock().unlock();
        }
    }
    
    @Override
    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            if (logChannel != null) {
                logChannel.close();
            }
            if (indexChannel != null) {
                indexChannel.close();
            }
            logger.info("Closed log segment for {} with base offset {}", topicPartition, baseOffset);
        } finally {
            lock.writeLock().unlock();
        }
    }
    
    public void delete() throws IOException {
        close();
        Files.deleteIfExists(logFile);
        Files.deleteIfExists(indexFile);
        logger.info("Deleted log segment for {} with base offset {}", topicPartition, baseOffset);
    }
}