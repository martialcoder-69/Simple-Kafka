package com.simplekafka;

import com.simplekafka.broker.BrokerInfo;
import com.simplekafka.broker.SimpleKafkaBroker;
import com.simplekafka.client.Message;
import com.simplekafka.client.SimpleProducer;
import com.simplekafka.client.SimpleConsumer;

import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

public class Main {
    public static void main(String[] args) throws Exception {
        // ---------------------------------------------------------
        // PREREQUISITE: Ensure ZooKeeper is running locally on port 2181!
        // ---------------------------------------------------------

        System.out.println("--- Starting SimpleKafka Cluster ---");

        // 1. Configure and start the Broker in a separate thread
        BrokerInfo brokerInfo = new BrokerInfo(1, "127.0.0.1", 9092);
        Path storageDirectory = Path.of(System.getProperty("java.io.tmpdir"), "simplekafka-data");
        
        SimpleKafkaBroker broker = new SimpleKafkaBroker(brokerInfo, storageDirectory, "127.0.0.1:2181");
        
        // Create a topic with 3 partitions using reflection for testing
        java.lang.reflect.Field tmField = broker.getClass().getDeclaredField("topicManager");
        tmField.setAccessible(true);
        com.simplekafka.broker.TopicManager tm = (com.simplekafka.broker.TopicManager) tmField.get(broker);
        tm.createTopic("test-topic", 3);
        
        // Start the broker in a background thread so it doesn't block the main thread
        Thread brokerThread = new Thread(() -> {
            broker.start();
        });
        brokerThread.start();

        // Give the broker a second to boot up and register with ZooKeeper
        Thread.sleep(2000);

        // ---------------------------------------------------------

        System.out.println("\n--- Starting Client Producer ---");

        // 2. Start the Producer and connect to the Broker
        SimpleProducer producer = new SimpleProducer("127.0.0.1", 9092);
        producer.connect();

        // 3. Create a test message
        byte[] key = "user-123".getBytes(StandardCharsets.UTF_8);
        byte[] value = "{\"event\": \"sign_up\", \"plan\": \"premium\"}".getBytes(StandardCharsets.UTF_8);
        Message message = new Message(key, value);

        // 4. Send the message to topic 'test-topic', partition 0
        producer.send("test-topic", 0, message);
        producer.close();
        
        // Give the broker a tiny fraction of a second to flush the write to disk
        Thread.sleep(500);

        // ---------------------------------------------------------

        System.out.println("\n--- Starting Client Consumer ---");
        
        // 5. Start the Consumer and fetch the message back
        SimpleConsumer consumer = new SimpleConsumer("127.0.0.1", 9092);
        consumer.connect();
        
        // Fetch message at offset 0 from partition 0
        Message fetchedMsg = consumer.fetch("test-topic", 0, 0); 
        
        if (fetchedMsg != null) {
            System.out.println("✅ CONSUMER READ: " + new String(fetchedMsg.getValue(), StandardCharsets.UTF_8));
        } else {
            System.out.println("❌ CONSUMER READ: No message found.");
        }
        
        // Clean up Consumer
        consumer.close();
        
        // Keep the app running for a moment so you can read the console
        Thread.sleep(3000);
        System.exit(0);
    }
}