# Real-Time Clickstream Analysis with AWS, Hadoop & Couchbase

## Description

This project provides a complete blueprint for building a big data pipeline to analyze user behavior on an e-commerce website. The system captures clickstream data in near real-time, processes it using Hadoop MapReduce to derive key business metrics, and serves the aggregated results from a high-performance NoSQL database (Couchbase) for dashboarding and analysis. This solution is designed to provide "Trendify," a fictional online fashion retailer, with insights into page popularity and user engagement.

The workflow is as follows:
1.  User activity logs are streamed from web servers.
2.  The data is ingested and stored in a distributed file system (HDFS), with a persistent backup in AWS S3.
3.  A MapReduce job runs periodically to process the raw logs and calculate aggregates.
4.  The processed data is transferred to Couchbase for low-latency access.
5.  A business intelligence dashboard or an internal API can then query Couchbase to display the results.

## System Architecture

Here is a simplified diagram illustrating the data flow through the system:

```
[Web Servers] -> [Apache Flume Agent] -> [HDFS] -> [Hadoop MapReduce] -> [HDFS (Processed)] -> [Python Script] -> [Couchbase] -> [Dashboard/API]
      |                                    ^
      |                                    | (Backup)
      +--------------------------------> [AWS S3]
```

## Tech Stack

*   **Cloud Provider:** AWS
*   **Compute:** AWS EC2 (for Hadoop Cluster & other services)
*   **Storage:** AWS S3 (for persistent data backup), Hadoop HDFS
*   **Data Ingestion:** Apache Flume
*   **Data Processing:** Hadoop MapReduce
*   **Database:** Couchbase
*   **Programming Language:** Java (for MapReduce), Python (for data transfer)
*   **Operating System:** Linux (e.g., Ubuntu 20.04)

## Setup Instructions

### 1. AWS Infrastructure Setup

**A. VPC & Security Groups**

1.  **Create a VPC:** Use the AWS Management Console to create a new VPC (e.g., `trendify-vpc`).
2.  **Create a Security Group (`hadoop-sg`):** This will be used by all EC2 instances in the cluster.
    *   Allow all inbound traffic from sources within the same security group. This enables the Hadoop nodes to communicate freely.
    *   Allow inbound SSH (port 22) from your IP address for management.
    *   Allow inbound TCP on ports `9870` (NameNode UI), `8088` (ResourceManager UI), and other Hadoop-specific ports as needed from your IP.
    *   Allow inbound TCP on ports `8091-8096` and `11210` from your IP for Couchbase Web Console access and client connections.

**B. S3 Bucket**

*   Create an S3 bucket (e.g., `trendify-clickstream-data`) to store raw and processed data backups. This provides a durable, long-term storage solution.

**C. EC2 Instances**

1.  **Launch Instances:** Launch three EC2 instances (e.g., `t2.large` with Ubuntu 20.04).
    *   1 Master Node (`hadoop-master`)
    *   2 Worker Nodes (`hadoop-worker-1`, `hadoop-worker-2`)
2.  **Assign Security Group:** Attach the `hadoop-sg` to all three instances.
3.  **Install Java:** On all three instances, install OpenJDK.
    ```bash
    sudo apt-get update
    sudo apt-get install -y openjdk-8-jdk
    ```

### 2. Hadoop Cluster Installation

*   Follow a standard guide to install and configure Hadoop (e.g., version 3.x) on the EC2 instances.
*   **Key Configuration Files:**
    *   `core-site.xml`: Set `fs.defaultFS` to `hdfs://hadoop-master:9000`.
    *   `hdfs-site.xml`: Configure the replication factor and directories for NameNode and DataNode data.
    *   `yarn-site.xml`: Configure the ResourceManager address.
    *   `workers`: List the hostnames of the worker nodes (`hadoop-worker-1`, `hadoop-worker-2`).
*   Format the NameNode and start all Hadoop services (HDFS and YARN).

### 3. Couchbase Installation

*   On a separate EC2 instance (or on the master node for a small setup), install Couchbase Server.
*   Follow the official Couchbase documentation for installation on Ubuntu.
*   Once installed, access the Couchbase Web Console at `http://<your-ec2-ip>:8091` and complete the setup.
*   Create a bucket named `trendify-analytics`.

### 4. Flume Configuration

*   On one of the Hadoop nodes (or a dedicated agent machine), install Apache Flume.
*   Create a configuration file `flume.conf`:
    ```properties
    # Name the components on this agent
    a1.sources = r1
    a1.sinks = k1
    a1.channels = c1

    # Describe/configure the source
    a1.sources.r1.type = netcat
    a1.sources.r1.bind = localhost
    a1.sources.r1.port = 44444

    # Describe the sink
    a1.sinks.k1.type = hdfs
    a1.sinks.k1.hdfs.path = hdfs://hadoop-master:9000/user/trendify/logs/raw/%Y-%m-%d
    a1.sinks.k1.hdfs.fileType = DataStream
    a1.sinks.k1.hdfs.writeFormat = Text
    a1.sinks.k1.hdfs.rollInterval = 3600 # New file every hour

    # Use a channel which buffers events in memory
    a1.channels.c1.type = memory
    a1.channels.c1.capacity = 1000
    a1.channels.c1.transactionCapacity = 100

    # Bind the source and sink to the channel
    a1.sources.r1.channels = c1
    a1.sinks.k1.channel = c1
    ```

## Usage

### 1. Start Data Ingestion

*   **Start the Flume Agent:**
    ```bash
    bin/flume-ng agent --conf conf --conf-file /path/to/flume.conf --name a1
    ```
*   **Simulate Log Data:** In a real-world scenario, your web application would send logs to port `44444`. For testing, you can use `netcat`:
    ```bash
    # Sample Log Format: timestamp,user_id,page_id,event_type
    echo "2023-10-27T10:00:00Z,user_abc,product_123,view" | nc localhost 44444
    echo "2023-10-27T10:01:00Z,user_abc,product_456,view" | nc localhost 44444
    ```

### 2. Run the MapReduce Job

This job processes raw logs from `/user/trendify/logs/raw` and outputs aggregated data to `/user/trendify/logs/processed`.

**Sample MapReduce Logic (Java Pseudo-Code):**

```java
// Mapper: Emits (page_id, 1) for page views and (user_id, timestamp) for session calculation.
public class LogMapper extends Mapper<LongWritable, Text, Text, Text> {
    public void map(LongWritable key, Text value, Context context) {
        String[] fields = value.toString().split(","); // "timestamp,user_id,page_id,event_type"
        String timestamp = fields[0];
        String userId = fields[1];
        String pageId = fields[2];
        String eventType = fields[3];

        if ("view".equals(eventType)) {
            // Emit for page view count
            context.write(new Text(pageId), new Text("1"));
        }

        // Emit for session time calculation
        context.write(new Text(userId), new Text(timestamp));
    }
}

// Reducer: Aggregates counts for pages and calculates session duration for users.
public class LogReducer extends Reducer<Text, Text, Text, Text> {
    public void reduce(Text key, Iterable<Text> values, Context context) {
        // Check if the key is a user_id or a page_id (e.g., by prefix or format)
        if (key.toString().startsWith("user_")) {
            long minTimestamp = Long.MAX_VALUE;
            long maxTimestamp = Long.MIN_VALUE;
            for (Text val : values) {
                long timestamp = Instant.parse(val.toString()).toEpochMilli();
                if (timestamp < minTimestamp) minTimestamp = timestamp;
                if (timestamp > maxTimestamp) maxTimestamp = timestamp;
            }
            double sessionMinutes = (maxTimestamp - minTimestamp) / (1000.0 * 60.0);
            // Output format: user_stats::user_abc, {"avg_session_time_minutes": 15.5}
            context.write(new Text("user_stats::" + key.toString()), new Text("{\"avg_session_time_minutes\": " + sessionMinutes + "}"));
        } else { // Assumes it's a page_id
            int sum = 0;
            for (Text val : values) {
                sum += Integer.parseInt(val.toString());
            }
            // Output format: page_stats::product_123, {"total_views": 5400}
            context.write(new Text("page_stats::" + key.toString()), new Text("{\"total_views\": " + sum + "}"));
        }
    }
}
```

*   **Compile and Run:**
    1.  Compile the Java code into a JAR file (e.g., `trendify-analytics.jar`).
    2.  Run the job on the Hadoop cluster:
        ```bash
        hadoop jar trendify-analytics.jar com.trendify.LogAnalyzer \
               /user/trendify/logs/raw \
               /user/trendify/logs/processed
        ```

### 3. Transfer Data to Couchbase

*   Run a Python script on a machine that can access both HDFS and Couchbase.
*   **`transfer_to_couchbase.py`:**
    ```python
    import json
    from hdfs import InsecureClient
    from couchbase.cluster import Cluster
    from couchbase.auth import PasswordAuthenticator
    from couchbase.options import ClusterOptions

    # HDFS connection
    hdfs_client = InsecureClient('http://hadoop-master:9870', user='hadoop')

    # Couchbase connection
    cluster = Cluster('couchbase://<your-couchbase-ip>', ClusterOptions(PasswordAuthenticator('username', 'password')))
    bucket = cluster.bucket('trendify-analytics')
    collection = bucket.default_collection()

    # Read from HDFS and write to Couchbase
    with hdfs_client.read('/user/trendify/logs/processed/part-r-00000') as reader:
        for line in reader:
            # Line format is "key<tab>value"
            key, value_str = line.strip().decode('utf-8').split('\t', 1)
            value_json = json.loads(value_str)

            # Insert into Couchbase
            collection.upsert(key, value_json)
            print(f"Upserted key: {key}")

    print("Data transfer complete.")
    ```
*   **Run the script:**
    ```bash
    pip install hdfs couchbase
    python transfer_to_couchbase.py
    ```

## Sample Output

### Couchbase Documents

Here is how the data would look inside the `trendify-analytics` bucket in Couchbase.

**Page View Statistics:**
*   **Key:** `page_stats::product_123`
*   **Value:**
    ```json
    {
      "total_views": 5400
    }
    ```

**User Session Statistics:**
*   **Key:** `user_stats::user_abc`
*   **Value:**
    ```json
    {
      "avg_session_time_minutes": 15.5
    }
    ```

### N1QL Queries

You can query this data using Couchbase's N1QL (SQL for JSON).

*   **Get the top 5 most viewed pages:**
    ```sql
    SELECT META().id AS document_key, t.total_views
    FROM `trendify-analytics`._default._default t
    WHERE META().id LIKE 'page_stats::%'
    ORDER BY t.total_views DESC
    LIMIT 5;
    ```

*   **Get the average session time for a specific user:**
    ```sql
    SELECT t.avg_session_time_minutes
    FROM `trendify-analytics`._default._default t
    WHERE META().id = 'user_stats::user_abc';
    ```
