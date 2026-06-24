package com.simplekafka.broker;

import java.io.DataInputStream;
import java.io.EOFException;
import java.io.IOException;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

/**
 * The main server class representing a single node in the Kafka cluster.
 */
public class SimpleKafkaBroker {
    private final BrokerInfo brokerInfo;
    private final ZooKeeperRegistry zkRegistry; // Use ZookeeperClient if you renamed the file
    private final TopicManager topicManager;
    private volatile boolean running = true;

    public SimpleKafkaBroker(BrokerInfo brokerInfo, Path storageDir, String zkHostPort) throws Exception {
        this.brokerInfo = brokerInfo;
        
        // 1. Initialize Topic-based partitioned storage
        this.topicManager = new TopicManager(storageDir);
        
        // 2. ZooKeeper for cluster coordination and metadata management
        this.zkRegistry = new ZooKeeperRegistry(); 
        this.zkRegistry.connect(zkHostPort);
        this.zkRegistry.registerBroker(brokerInfo);
        this.zkRegistry.watchActiveBrokers();
    }

    /**
     * Starts the broker's network listener to accept client connections.
     */
    public void start() {
        System.out.println("🚀 Starting Broker " + brokerInfo.getId() + " on port " + brokerInfo.getPort());
        
        // Open a raw TCP socket to listen for Producers and Consumers
        try (ServerSocket serverSocket = new ServerSocket(brokerInfo.getPort())) {
            while (running) {
                Socket clientSocket = serverSocket.accept();
                
                // Spin up a new thread for every client so the broker doesn't block
                new Thread(() -> handleClient(clientSocket)).start();
            }
        } catch (IOException e) {
            System.err.println("Server exception: " + e.getMessage());
        }
    }
    
    private void handleClient(Socket clientSocket) {
        System.out.println("Client connected from: " + clientSocket.getRemoteSocketAddress());
        
        try (DataInputStream in = new DataInputStream(clientSocket.getInputStream());
             DataOutputStream out = new DataOutputStream(clientSocket.getOutputStream())) {
            // Keep listening for messages on this connection until the client disconnects
            while (true) {
                int requestType = in.readInt();
                
                if (requestType == 1) { // PRODUCE REQUEST
                    // 1. Read Topic Name
                    int topicLength = in.readInt();
                    byte[] topicBytes = new byte[topicLength];
                    in.readFully(topicBytes);
                    String topic = new String(topicBytes, StandardCharsets.UTF_8);

                    // 2. Read Partition ID
                    int partitionId = in.readInt();

                    // 3. Read the Message Payload
                    int payloadLength = in.readInt(); // Size of the incoming payload
                    long timestamp = in.readLong();   // Read to advance the stream
                    
                    int keyLength = in.readInt();
                    byte[] key = new byte[keyLength];
                    in.readFully(key);
                    
                    int valueLength = in.readInt();
                    byte[] value = new byte[valueLength];
                    in.readFully(value);

                    // Reconstruct the message and save it to the hard drive!
                    com.simplekafka.client.Message message = new com.simplekafka.client.Message(key, value);
                    topicManager.getPartition(topic, partitionId).append(message);
                    
                    System.out.println("✅ Broker saved message to topic '" + topic + "' [Partition " + partitionId + "]");
                } 
                else if (requestType == 2) { // FETCH REQUEST
                    // 1. Read Topic Name
                    int topicLength = in.readInt();
                    byte[] topicBytes = new byte[topicLength];
                    in.readFully(topicBytes);
                    String topic = new String(topicBytes, StandardCharsets.UTF_8);

                    // 2. Read Partition ID
                    int partitionId = in.readInt();
                    
                    // 3. Read requested offset
                    long offset = in.readLong();
                    
                    // Fetch the message from the hard drive
                    com.simplekafka.client.Message msg = topicManager.getPartition(topic, partitionId).read(offset);
                    
                    if (msg == null) {
                        out.writeInt(0); // Tell consumer: Message not found
                    } else {
                        out.writeInt(1); // Tell consumer: Success!
                        
                        byte[] key = msg.getKey() == null ? new byte[0] : msg.getKey();
                        byte[] value = msg.getValue() == null ? new byte[0] : msg.getValue();
                        
                        out.writeLong(msg.getTimestamp());
                        out.writeInt(key.length);
                        out.write(key);
                        out.writeInt(value.length);
                        out.write(value);
                    }
                    out.flush();
                    System.out.println("📤 Broker fetched offset " + offset + " from topic '" + topic + "'");
                }
            }
        } catch (EOFException e) {
            System.out.println("Client disconnected.");
        } catch (Exception e) {
            System.err.println("Error handling client: " + e.getMessage());
        }
    }

    public void stop() throws InterruptedException {
        running = false;
        zkRegistry.close();
    }
    
    // Main method to run this specific broker node directly
    public static void main(String[] args) {
        try {
            // Configure this specific node
            BrokerInfo info = new BrokerInfo(1, "127.0.0.1", 9092);
            Path dataDirectory = Path.of(System.getProperty("java.io.tmpdir"), "simplekafka-data-broker1");
            
            // Note: This assumes you have a local ZooKeeper server running on default port 2181
            SimpleKafkaBroker broker = new SimpleKafkaBroker(info, dataDirectory, "127.0.0.1:2181");
            
            // Set up a test topic
            broker.topicManager.createTopic("test-topic", 3);
            
            // Start listening for traffic
            broker.start();
            
        } catch (Exception e) {
            e.printStackTrace();
        }
    }
}