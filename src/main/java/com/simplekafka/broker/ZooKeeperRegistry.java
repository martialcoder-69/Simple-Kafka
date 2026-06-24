package com.simplekafka.broker;

import org.apache.zookeeper.CreateMode;
import org.apache.zookeeper.WatchedEvent;
import org.apache.zookeeper.Watcher;
import org.apache.zookeeper.ZooDefs;
import org.apache.zookeeper.ZooKeeper;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CountDownLatch;


public class ZooKeeperRegistry {
    private static final String BROKERS_PATH = "/simplekafka/brokers";
    private ZooKeeper zooKeeper;
    private final CountDownLatch connectedSignal = new CountDownLatch(1);

    public void connect (String hostPort) throws IOException, InterruptedException {
        zooKeeper = new ZooKeeper(hostPort, 5000, new Watcher(){
            @Override
            public void process(WatchedEvent event){
                if (event.getState() == Event.KeeperState.SyncConnected){
                    connectedSignal.countDown();
                }
            }
        });
        connectedSignal.await();
        System.out.println("Connected to Zookeeper at " + hostPort);
    }
    public void registerBroker(BrokerInfo brokerInfo) throws Exception {
        // 1. Ensure the parent directory exists
        if (zooKeeper.exists("/simplekafka", false) == null) {
            zooKeeper.create("/simplekafka", new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        }
        if (zooKeeper.exists(BROKERS_PATH, false) == null) {
            zooKeeper.create(BROKERS_PATH, new byte[0], ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.PERSISTENT);
        }

        // 2. Create the specific path for this broker (e.g., /simplekafka/brokers/1)
        String brokerPath = BROKERS_PATH + "/" + brokerInfo.getId();
        
        // 3. Convert broker info to a simple JSON-like string, then to bytes
        String brokerData = String.format("{\"host\":\"%s\", \"port\":%d}", brokerInfo.getHost(), brokerInfo.getPort());
        byte[] dataBytes = brokerData.getBytes(StandardCharsets.UTF_8);

        // 4. Create an EPHEMERAL node
        if (zooKeeper.exists(brokerPath, false) != null) {
            // If it already exists (e.g., from a quick restart), delete it first
            zooKeeper.delete(brokerPath, -1);
        }
        
        zooKeeper.create(brokerPath, dataBytes, ZooDefs.Ids.OPEN_ACL_UNSAFE, CreateMode.EPHEMERAL);
        System.out.println("Broker " + brokerInfo.getId() + " registered successfully at " + brokerPath);
        
    }
    /**
     * Sets a watch on the brokers directory to detect when brokers join or leave.
     */
    public void watchActiveBrokers() throws Exception {
        // We pass a custom Watcher to listen specifically for children changes
        List<String> currentBrokers = zooKeeper.getChildren(BROKERS_PATH, new Watcher() {
            @Override
            public void process(WatchedEvent event) {
                // If a child node is added or removed, this triggers
                if (event.getType() == Event.EventType.NodeChildrenChanged) {
                    System.out.println("🚨 CLUSTER ALERT: A broker has joined or left the cluster!");
                    try {
                        // CRITICAL: ZooKeeper watches are "one-time triggers". 
                        // Once it fires, we must call the method again to set a new watch.
                        watchActiveBrokers();
                    } catch (Exception e) {
                        System.err.println("Failed to re-register broker watch: " + e.getMessage());
                    }
                }
            }
        });

        System.out.println("Currently active brokers in cluster: " + currentBrokers);
    }
    public void close() throws InterruptedException {
        if (zooKeeper != null) {
            zooKeeper.close();
        }
    }
    
}
