package com.simplekafka.broker;

import com.simplekafka.broker.storage.Partition;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Manages Topic-based message organization with partitioned storage.
 */
public class TopicManager {
    private final Path baseStorageDir;
    // Maps: Topic Name -> (Partition ID -> Partition Object)
    private final Map<String, Map<Integer, Partition>> topics = new ConcurrentHashMap<>();

    public TopicManager(Path baseStorageDir) {
        this.baseStorageDir = baseStorageDir;
    }

    /**
     * Creates a new topic with the specified number of partitions.
     */
    public void createTopic(String topicName, int numPartitions) throws IOException {
        topics.putIfAbsent(topicName, new ConcurrentHashMap<>());
        Map<Integer, Partition> topicPartitions = topics.get(topicName);

        for (int i = 0; i < numPartitions; i++) {
            if (!topicPartitions.containsKey(i)) {
                // Creates a folder like: /tmp/kafka-data/my-topic-0
                Path partitionDir = baseStorageDir.resolve(topicName + "-" + i);
                topicPartitions.put(i, new Partition(partitionDir));
            }
        }
        System.out.println("Created topic '" + topicName + "' with " + numPartitions + " partitions.");
    }

    /**
     * Retrieves a specific partition for reading or writing.
     */
    public Partition getPartition(String topicName, int partitionId) {
        Map<Integer, Partition> topicPartitions = topics.get(topicName);
        if (topicPartitions != null) {
            return topicPartitions.get(partitionId);
        }
        throw new IllegalArgumentException("Topic or partition does not exist: " + topicName + "-" + partitionId);
    }
}