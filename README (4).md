# Ride Sharing Analytics Using Spark Streaming and Spark SQL

---

## Student Information

- **Name**: Vamsiaakash
- **Assignment**: Hands-on Lab 9 — Spark SQL Streaming

---

## Project Overview

This project builds a real-time analytics pipeline for a ride-sharing platform using Apache Spark Structured Streaming. It processes streaming ride data, performs real-time aggregations, and analyzes trends over time using sliding time windows.

---

## Project Structure

```
ride-sharing-analytics/
├── outputs/
│   ├── task_1/        → Console output (no CSV for Task 1)
│   ├── task_2/        → CSV files with driver-level aggregations
│   └── task_3/        → CSV files with time-windowed aggregations
├── data_generator.py  → Streams fake ride data to localhost:9999
├── task1.py           → Task 1: Ingest and parse streaming data
├── task2.py           → Task 2: Real-time driver-level aggregations
├── task3.py           → Task 3: Sliding window time-based analytics
└── README.md          → Project documentation
```

---

## Prerequisites

Make sure the following are installed before running the project.

**Python 3.x**
```bash
python3 --version
```

**PySpark**
```bash
pip3 install pyspark
```

**Faker**
```bash
pip3 install faker
```

---

## Data Schema

The `data_generator.py` file generates one ride event per second with the following structure:

| Field        | Type   | Description                        |
|--------------|--------|------------------------------------|
| trip_id      | String | Unique identifier for each ride    |
| driver_id    | Integer| Driver number between 1 and 100    |
| distance_km  | Double | Distance of the trip in kilometers |
| fare_amount  | Double | Fare charged for the trip          |
| timestamp    | String | Time the ride was recorded         |

**Example event:**
```json
{
  "trip_id": "abc-123",
  "driver_id": 42,
  "distance_km": 12.5,
  "fare_amount": 34.80,
  "timestamp": "2024-01-01 10:00:00"
}
```

---

## How to Run

You need **4 terminal windows** open at the same time. Navigate to the project folder in each terminal before running anything.

```bash
cd ride-sharing-analytics
```

### Terminal 1 — Start the Data Generator (keep this running always)
```bash
python3 data_generator.py
```
This streams ride data to localhost:9999 every second.

### Terminal 2 — Run Task 1
```bash
python3 task1.py
```
Displays parsed ride data in the console in real time.

### Terminal 3 — Run Task 2
```bash
python3 task2.py
```
Saves driver-level aggregations to CSV files in `outputs/task_2/`.

### Terminal 4 — Run Task 3
```bash
python3 task3.py
```
Saves time-windowed aggregations to CSV files in `outputs/task_3/`. Wait 6-7 minutes for first results to appear.

---

## Task Descriptions

---

### Task 1 — Basic Streaming Ingestion and Parsing

**Objective:** Connect to the socket stream, parse the incoming JSON messages, and display the data in the console.

**What it does:**
- Creates a Spark session
- Connects to localhost:9999 using `spark.readStream.format("socket")`
- Parses the raw JSON string into structured columns using `from_json()`
- Prints each incoming ride row to the console using `.writeStream.format("console")`

**Output:** Real-time console display of ride data rows.

**Sample Output:**
```
+------------------------------------+---------+-----------+-----------+-------------------+
|trip_id                             |driver_id|distance_km|fare_amount|timestamp          |
+------------------------------------+---------+-----------+-----------+-------------------+
|abc-123-xyz                         |42       |12.5       |34.8       |2024-01-01 10:00:00|
+------------------------------------+---------+-----------+-----------+-------------------+
```

---

### Task 2 — Real-Time Driver-Level Aggregations

**Objective:** Aggregate data in real time to calculate total earnings and average trip distance for each driver. Save results to CSV.

**What it does:**
- Reuses the parsed DataFrame from Task 1
- Groups data by `driver_id`
- Computes `SUM(fare_amount)` as `total_fare`
- Computes `AVG(distance_km)` as `avg_distance`
- Uses `foreachBatch` to save each micro-batch result as a CSV file
- Uses `outputMode("complete")` to re-emit the full updated table every trigger

**Output:** CSV files saved to `outputs/task_2/batch_N/`

**Sample CSV Output:**
```
driver_id,total_fare,avg_distance
12,75.07,44.02
52,69.18,4.41
96,100.88,14.32
42,287.40,21.30
```

---

### Task 3 — Windowed Time-Based Analytics

**Objective:** Analyze total fares over sliding 5-minute time windows. Save results to CSV.

**What it does:**
- Converts the string timestamp column to a proper `TimestampType` using `to_timestamp()`
- Applies a 1-minute watermark to handle late-arriving data
- Groups data using a 5-minute sliding window that moves every 1 minute
- Computes `SUM(fare_amount)` as `total_fare` for each window
- Extracts `window_start` and `window_end` as separate columns
- Uses `foreachBatch` to save each completed window to CSV
- Uses `outputMode("append")` to only emit fully closed windows

**Output:** CSV files saved to `outputs/task_3/batch_N/`

**Note:** Results appear after approximately 6-7 minutes because Spark waits for the 5-minute window to fully close plus the 1-minute watermark delay.

**Sample CSV Output:**
```
total_fare,window_start,window_end
23944.75,2026-03-24T19:36:00.000-04:00,2026-03-24T19:41:00.000-04:00
```

---

## Key Concepts Explained

**Socket Streaming:** Data arrives as raw text strings through a network socket. Each line is one JSON message stored in a column called `value`.

**Schema:** A blueprint that tells Spark what columns and data types to expect when parsing the JSON.

**from_json():** A Spark function that converts a raw JSON string into proper typed columns using the defined schema.

**foreachBatch:** A method that gives you a static DataFrame for each trigger interval so you can save it using the standard write API.

**outputMode("complete"):** Used in Task 2. Re-emits the full aggregated table every trigger because any new ride can update any driver's total.

**outputMode("append"):** Used in Task 3. Only emits windows that are permanently closed past the watermark.

**Watermark:** Tells Spark how long to wait for late-arriving data before closing a time window. Set to 1 minute in Task 3.

**Sliding Window:** A time-based grouping where windows overlap. A 5-minute window sliding by 1 minute means a new window starts every minute and each covers 5 minutes of data.

---

## Verify Output Files

```bash
ls outputs/task_2/
ls outputs/task_3/
```

Check CSV contents:
```bash
cat outputs/task_2/batch_1/*.csv
cat outputs/task_3/batch_33/*.csv
```

---

## Submission Checklist

- [x] data_generator.py
- [x] task1.py
- [x] task2.py
- [x] task3.py
- [x] Output files in outputs/task_2/
- [x] Output files in outputs/task_3/
- [x] README.md
- [ ] Commit everything to GitHub Classroom
- [ ] Submit GitHub repo link on Canvas
