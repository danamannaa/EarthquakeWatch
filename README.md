# 🌍 EarthquakeWatch

## 1. Project Overview
EarthquakeWatch is a Big Data monitoring system designed to collect, process, analyze, and visualize earthquake events from the USGS earthquake feed.

The system monitors global seismic activity, with a particular focus on Palestine and the surrounding Levant region.

It uses Apache Kafka for real-time data ingestion, Apache Spark for stream and batch processing, MongoDB for data storage, and Streamlit for interactive visualization.

## 2. System Architecture

USGS → Python Producer → Apache Kafka → Apache Spark → MongoDB → Streamlit Dashboard

## 3. Technologies Used
- Python
- Apache Kafka 3.8.0
- Apache Spark 4.2.0
- Scala 2.13.18
- MongoDB
- MongoDB Spark Connector 11.2.0
- Streamlit
- Pandas
- Plotly

## 4. Main Components

### 4.1 Data Producer
A Python producer collects earthquake events from the USGS GeoJSON feed and publishes new events to Kafka.

Data source:
https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_day.geojson

The producer periodically checks for new events, avoids sending previously processed event IDs, and controls the sending rate.

### 4.2 Apache Kafka
Kafka receives earthquake events through the `earthquake-events` topic.

- Number of partitions: 3
- Message key: `event_id`

Using the event ID as the partition key ensures that events with the same key are directed to the same partition.

### 4.3 Apache Spark
Spark Structured Streaming consumes events from Kafka and performs:
- Data validation and parsing.
- Local and Global geographic classification.
- Duplicate event detection using event IDs and watermarks.
- Event-time window aggregations.
- Earthquake severity classification.
- Alert generation for earthquakes with magnitude >= 5.0.
- Storing processed events and statistics in MongoDB.

Spark SQL and DataFrames are also used for historical batch analysis.

### 4.4 MongoDB
MongoDB stores processed data in the `EarthquakeWatch` database.

Main collections:
- `earthquakes`
- `alerts`
- `regional_statistics`

Indexes are created to support efficient queries and dashboard filtering.

### 4.5 Interactive Dashboard
The Streamlit dashboard displays:
- Total earthquake events.
- Local and Global earthquake activity.
- Magnitude statistics.
- Geographic earthquake map.
- Regional statistics.
- Earthquake alerts.
- Interactive filters for exploring the data.

### 4.6 Bloom Filter Experiment
The `BloomFilterComparison.scala` program implements a Bloom Filter and compares it with an exact HashSet approach for earthquake event ID membership testing.

The experiment evaluates:
- False positive rate.
- False negatives.
- Memory usage.
- Insertion runtime.
- Memory savings.

## 5. Requirements
- Java JDK 21
- Python 3
- Apache Kafka 3.8.0
- Apache Spark 4.2.0
- Scala 2.13.18
- MongoDB
- IntelliJ IDEA with Scala and sbt support

## 6. How to Run

### Step 1: Start MongoDB
Make sure MongoDB is running locally at:

`mongodb://localhost:27017`

### Step 2: Start Kafka
Navigate to your Kafka installation directory and run:

`bin\windows\kafka-server-start.bat config\kraft\server.properties`

### Step 3: Create the Kafka Topic
If the topic does not already exist:

`bin\windows\kafka-topics.bat --create --topic earthquake-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1`

### Step 4: Run the Python Producer
Activate the Python virtual environment and run:

`python python\earthquake_producer.py`

### Step 5: Run Spark Streaming
Open the project in IntelliJ IDEA and run the `EarthquakeStreaming` main object.

### Step 6: Run Batch Analysis
Run the `EarthquakeBatchAnalysis` main object in IntelliJ IDEA.

### Step 7: Run the Dashboard
From the project root directory, run:

`streamlit run python\dashboard.py`

### Step 8: Run the Bloom Filter Experiment
Run the `BloomFilterComparison` main object in IntelliJ IDEA.

## 7. Data Source
Earthquake data is collected from the USGS Earthquake GeoJSON Feed.

The project also uses historical earthquake data for batch analysis and the Bloom Filter experiment.

## 8. Project Goal
The main goal of EarthquakeWatch is to demonstrate an end-to-end Big Data pipeline capable of collecting, processing, storing, analyzing, and visualizing earthquake data using distributed and streaming technologies.