package com.simplekafka.broker.storage;

import com.simplekafka.client.Message;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.locks.ReadWriteLock;
import java.util.concurrent.locks.ReentrantReadWriteLock;

/**
 * Manages the segments for a specific topic partition.
 * Handles Concurrency Control and Segment-Based Log Design.
 */
public class Partition {
    private final Path partitionDirectory;
    private final List<LogSegment> segments;
    private LogSegment activeSegment;
    private long globalOffset = 0;
    
    // Concurrency Control: ReadWriteLock allows multiple consumers to read simultaneously, 
    // but ensures only one producer can write at a time.
    private final ReadWriteLock lock = new ReentrantReadWriteLock();
    
    // Max size of a single segment before we roll over to a new file (e.g., 10MB for testing)
    private static final long MAX_SEGMENT_SIZE = 10 * 1024 * 1024; 

    public Partition(Path partitionDirectory) throws IOException {
        this.partitionDirectory = partitionDirectory;
        if (!Files.exists(partitionDirectory)) {
            Files.createDirectories(partitionDirectory);
        }
        this.segments = new ArrayList<>();
        
        // State Recovery: In a real system, we would scan the directory for existing files here.
        // For now, we initialize a fresh segment at offset 0.
        this.activeSegment = new LogSegment(partitionDirectory, globalOffset);
        this.segments.add(activeSegment);
    }

    /**
     * Appends a message to the active segment. Thread-safe.
     */
    public void append(Message message) throws IOException {
        lock.writeLock().lock();
        try {
            // Segment-Based Log Design: If the current file is too large, roll over!
            if (activeSegment.getCurrentSize() >= MAX_SEGMENT_SIZE) {
                rollNewSegment();
            }
            
            activeSegment.append(message);
            globalOffset++;
            
        } finally {
            lock.writeLock().unlock();
        }
    }

    private void rollNewSegment() throws IOException {
        System.out.println("Segment full. Rolling over to new segment at offset " + globalOffset);
        // The new file's name becomes the exact global offset it starts at
        LogSegment newSegment = new LogSegment(partitionDirectory, globalOffset);
        segments.add(newSegment);
        activeSegment = newSegment;
    }

    /**
     * Reads a message at the specified offset.
     */
    public Message read(long offset) throws IOException {
        lock.readLock().lock();
        try {
            for (LogSegment segment : segments) {
                Message message = segment.read(offset);
                if (message != null) {
                    return message;
                }
            }
            return null; // Message not found
        } finally {
            lock.readLock().unlock();
        }
    }

    public void close() throws IOException {
        lock.writeLock().lock();
        try {
            for (LogSegment segment : segments) {
                segment.close();
            }
        } finally {
            lock.writeLock().unlock();
        }
    }
}