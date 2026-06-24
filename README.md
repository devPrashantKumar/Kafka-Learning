**video url**  
[**Kafka Learning and Installation Video**](https://youtu.be/QI5WRCdp0vs?si=M4DuDfUAYD8SzDjw)

**download Java**

**download Kafka Binary**  
wget https://www.apache.org/dyn/closer.lua/kafka/4.3.0/kafka\_2.13-4.3.0.tgz?action=download

**extract tar**  
sudo tar \-xvf kafka\_2.13-4.3.0.tgz?action=download

For **Apache Kafka 4.3.0** on Linux, Kafka runs only in **KRaft mode** (ZooKeeper has been removed). You need **Java 17+** installed. ([Apache Kafka](https://kafka.apache.org/43/getting-started/quickstart/?utm_source=chatgpt.com))

### **1\. Verify Java**

java \-version

If Java is not installed:

**Ubuntu/Debian**

sudo apt update  
sudo apt install openjdk-17-jdk \-y

### **2\. Download Kafka 4.3.0**

wget https://downloads.apache.org/kafka/4.3.0/kafka\_2.13-4.3.0.tgz

Extract it:

tar \-xzf kafka\_2.13-4.3.0.tgz  
cd kafka\_2.13-4.3.0

### **3\. Generate Cluster ID**

export KAFKA\_CLUSTER\_ID=$(bin/kafka-storage.sh random-uuid)  
echo $KAFKA\_CLUSTER\_ID

### **4\. Format Storage**

bin/kafka-storage.sh format \--standalone \-t $KAFKA\_CLUSTER\_ID \-c config/server.properties

This initializes Kafka metadata storage. ([Apache Kafka](https://kafka.apache.org/43/getting-started/quickstart/?utm_source=chatgpt.com))

### **5\. Start Kafka Server**

bin/kafka-server-start.sh config/server.properties

Kafka starts on:

localhost:9092

([Apache Kafka](https://kafka.apache.org/43/getting-started/quickstart/?utm_source=chatgpt.com))

### **6\. Verify Kafka is Running**

Open another terminal:

netstat \-tulpn | grep 9092

or

ss \-tulpn | grep 9092

### **7\. Create a Topic**

bin/kafka-topics.sh \\  
  \--create \\  
  \--topic test-topic \\  
  \--bootstrap-server localhost:9092

### **8\. Start Producer**

bin/kafka-console-producer.sh \\  
  \--topic test-topic \\  
  \--bootstrap-server localhost:9092

Type messages:

Hello Kafka  
Kafka 4.3.0

### **9\. Start Consumer**

Open a new terminal:

bin/kafka-console-consumer.sh \\  
  \--topic test-topic \\  
  \--from-beginning \\  
  \--bootstrap-server localhost:9092

You should see:

Hello Kafka  
Kafka 4.3.0

([Apache Kafka](https://kafka.apache.org/43/getting-started/quickstart/?utm_source=chatgpt.com))

### **Run Kafka in Background**

nohup bin/kafka-server-start.sh config/server.properties \> kafka.log 2\>&1 &

Check process:

ps \-ef | grep kafka

Stop Kafka:

bin/kafka-server-stop.sh

As a Java developer, after installation the next useful step is to create a simple **Spring Boot Kafka Producer and Consumer** application and connect it to this local Kafka broker.

\========================================================

Since your broker is running on **localhost:9092**, you can connect using Kafka's built-in console producer and consumer.

### **1\. Create a Topic**

bin/kafka-topics.sh \\

  \--create \\

  \--topic test-topic \\

  \--bootstrap-server localhost:9092

Verify:

bin/kafka-topics.sh \\

  \--list \\

  \--bootstrap-server localhost:9092

---

### **2\. Start a Console Consumer**

Open a new terminal:

bin/kafka-console-consumer.sh \\

  \--topic test-topic \\

  \--from-beginning \\

  \--bootstrap-server localhost:9092

The consumer will wait for messages.

---

### **3\. Start a Console Producer**

Open another terminal:

bin/kafka-console-producer.sh \\

  \--topic test-topic \\

  \--bootstrap-server localhost:9092

Type messages:

Hello Kafka

Message 1

Message 2

Press Enter after each message.

---

### **4\. Verify**

The consumer terminal should immediately display:

Hello Kafka

Message 1

Message 2

---

### **Useful Commands**

**Describe topic**

bin/kafka-topics.sh \\

  \--describe \\

  \--topic test-topic \\

  \--bootstrap-server localhost:9092

**Describe consumer group**

bin/kafka-consumer-groups.sh \\

  \--describe \\

  \--group orders-group \\

  \--bootstrap-server localhost:9092

**List topics**

bin/kafka-topics.sh \\

  \--bootstrap-server localhost:9092 \\

  \--list

**List consumer groups**

bin/kafka-consumer-groups.sh \\

  \--bootstrap-server localhost:9092 \\

  \--list

**Delete topic**

bin/kafka-topics.sh \\

  \--delete \\

  \--topic test-topic \\

  \--bootstrap-server localhost:9092

\======================================================================

bin/kafka-console-producer.sh \\

  \--topic orders \\

  \--bootstrap-server localhost:9092 \\

  \--property parse.key=true \\

  \--property key.separator=:


  

  bin/kafka-console-consumer.sh \\

  \--topic orders \\

  \--from-beginning \\

  \--bootstrap-server localhost:9092 \\

  \--group orders-group

