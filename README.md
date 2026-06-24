SimpleKafka: A Distributed Message Broker from Scratch

SimpleKafka is a custom-built, distributed message broker written entirely in Java. It replicates the core mechanics of Apache Kafka, including append-only log storage, custom TCP wire protocols, and ZooKeeper-based cluster coordination.

🚀 Features

Custom TCP Wire Protocol: Bypasses HTTP entirely using raw sockets and DataInputStream/DataOutputStream for high-performance, multiplexed network communication.

Segment-Based Append-Only Log: Implements a Kafka-style storage engine using Java NIO (FileChannel, ByteBuffer). Messages are appended to .log files with mapped .index files for O(1) read lookups.

Distributed Cluster Coordination: Integrates Apache ZooKeeper for broker registration, ephemeral node management, and cluster watch triggers.

Topic & Partition Management: Data is isolated into distinct topic folders and partitions, allowing concurrent reads/writes via ReentrantReadWriteLock.

Producer/Consumer Client APIs: Includes fully functional Producer (Push) and Consumer (Pull/Fetch) clients.

🧠 Architecture Overview

The Broker: Listens on a raw TCP port (default 9092). It intercepts a custom byte sequence, decodes the topic, partition, and payload, and flushes it to disk.

The Storage Layer: Data is written to [offset].log files. To prevent massive file sizes, segments roll over automatically. An [offset].index file maps message offsets to exact byte positions on the disk.

ZooKeeper Registry: On startup, the broker connects to ZooKeeper (default 2181) and creates an Ephemeral ZNode containing its IP and Port.

🛠️ Quick Start (Run Locally)

Prerequisites

Java 17+

Apache ZooKeeper

1. Start ZooKeeper

Download and extract ZooKeeper. Rename conf/zoo_sample.cfg to zoo.cfg. Run the server:

# Windows
.\bin\zkServer.cmd

# Mac/Linux
./bin/zkServer.sh start


2. Run the Broker & Test Pipeline

Run the Main.java file. This will:

Start the SimpleKafkaBroker on port 9092.

Connect the SimpleProducer and write a JSON payload to the disk.

Connect the SimpleConsumer to fetch that exact payload back via offset mapping.

# Example Output:
🚀 Starting Broker 1 on port 9092
✅ Broker saved message to topic 'test-topic' [Partition 0]
📤 Broker fetched offset 0 from topic 'test-topic'
✅ CONSUMER READ: {"event": "sign_up", "plan": "premium"}
