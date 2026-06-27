# Bytewax Data Streaming POC

This repository contains a Proof of Concept (POC) for a pure-Python data streaming pipeline using **Bytewax**. It simulates a real-time stream of sensor temperature data, processes it using stateful windowing, and outputs high-temperature alerts to the console.

## How to Run the Pipeline

To run this pipeline on your machine indefinitely, you can activate the virtual environment and start the dataflow:

```bash
# Ensure you are in your workspace directory
source .venv/bin/activate

# Run the Bytewax flow
python -m bytewax.run bytewax_poc.py
```
*(Press `Ctrl+C` to stop the streaming pipeline)*

## Core Concepts of Data Stream Processing

Data stream processing is a programming paradigm that allows you to process data continuously as it is generated, rather than waiting to collect it into large batches. This is essential for real-time analytics, alerting systems, and live dashboards.

Here is a visual overview of a typical streaming architecture:

```mermaid
%%{init: {'theme': 'dark', 'themeVariables': { 'lineColor': '#a9b7c6', 'textColor': '#a9b7c6' }}}%%
flowchart LR
    %% Darcula-inspired Styles
    classDef sourceSink fill:#3c3f41,stroke:#cc7832,stroke-width:2px,color:#a9b7c6;
    classDef engine fill:#2b2b2b,stroke:#6897bb,stroke-width:2px,stroke-dasharray: 5 5,color:#a9b7c6;
    classDef processing fill:#4e5254,stroke:#9876aa,stroke-width:1px,color:#a9b7c6;

    %% Nodes
    A["Data Sources (Sensors, Logs, Web)"]:::sourceSink -->|"Continuous Data"| B
    
    subgraph spe ["Stream Processing Engine (e.g. Bytewax, Flink)"]
        B(["Input / Source"]):::processing --> C{"Operators (Map, Filter)"}:::processing
        C --> D(["Stateful Ops (Aggregations, Windowing)"]):::processing
        C --> E(["Stateless Ops (Parsing, Formatting)"]):::processing
    end

    D --> F
    E --> F
    
    F(["Output / Sink"]):::processing -->|"Real-time Insights"| G["Downstream (Dashboards, DBs, Alerts)"]:::sourceSink
    
    class spe engine;
```

### Key Concepts

1. **Unbounded Data (Continuous Streams)**: Unlike traditional batch processing, stream processing deals with an infinite flow of events that never truly "ends."
2. **Sources (Ingestion)**: The entry point into your streaming pipeline. It connects to the outside world to read the continuous data (e.g., Apache Kafka, WebSockets, or polling APIs).
3. **The Dataflow (DAG)**: Stream processing frameworks model the pipeline as a Directed Acyclic Graph (DAG) where data flows in one direction from Source to Sink.
4. **Operators (Transformations)**:
   - **Stateless Operators**: Maintain no internal memory. They process a single event in complete isolation based solely on the data within that exact event (e.g., parsing, mapping).
   - **Stateful Operators**: Actively maintain an internal memory of information accumulated from past events. When a new event arrives, the operator processes it using both the new data and the saved state (e.g., moving averages, tracking sums).
5. **Windowing**: Bounding continuous data by time to perform aggregations (e.g., "give me the average temperature over the last 5 minutes").
6. **Sinks (Outputs)**: The exit point of the dataflow (e.g., databases, alerts, standard output).

## The Pipeline Steps (`bytewax_poc.py`)

If you look at the `bytewax_poc.py` script, it executes the following 9 steps to form a complete stream processing engine:

```mermaid
%%{init: {'theme': 'dark', 'themeVariables': { 'lineColor': '#a9b7c6', 'textColor': '#a9b7c6' }}}%%
flowchart TD
    classDef sourceSink fill:#3c3f41,stroke:#cc7832,stroke-width:2px,color:#a9b7c6;
    classDef processing fill:#4e5254,stroke:#9876aa,stroke-width:1px,color:#a9b7c6;
    classDef stateful fill:#2b2b2b,stroke:#6897bb,stroke-width:2px,color:#a9b7c6;

    S1["1 Data Ingestion"]:::sourceSink
    S2["2 Batch Logging"]:::processing
    S3["3 Flattening"]:::processing
    S4["4 Keying"]:::processing
    S5["5 Stateful Windowing"]:::stateful
    S6["6 Averaging"]:::processing
    S7["7 Threshold Filtering"]:::processing
    S8["8 Formatting"]:::processing
    S9["9 Output Sink"]:::sourceSink

    S1 -->|"List: id: sensor-1, t: 30.5 ... id: sensor-2, t: 25.1"| S2
    S2 -->|"List: id: sensor-1, t: 30.5 ... id: sensor-2, t: 25.1"| S3
    S3 -->|"id: sensor-1, t: 30.5"| S4
    S4 -->|"Key: sensor-1, Value: id: sensor-1, t: 30.5"| S5
    S5 -->|"Key: sensor-1, Value: Temps 30.5, 29.8, 31.2"| S6
    S6 -->|"id: sensor-1, avg: 30.5"| S7
    S7 -->|"id: sensor-1, avg: 30.5"| S8
    S8 -->|"ALERT: sensor-1, Avg Temp: 30.5C"| S9
```

1. **Data Ingestion (`SensorSource`)**: The custom `SimplePollingSource` wakes up every second and generates an array containing 3 random sensor readings.
2. **Batch Logging (`op.inspect`)**: The pipeline pauses to look at the raw incoming array, applying red/blue ANSI color logic and printing the batch to the terminal.
3. **Flattening (`op.flat_map`)**: The array of 3 readings is "flattened" so each reading continues down the pipeline as its own individual event.
4. **Keying (`op.key_on`)**: Every event is tagged with its `device_id` (e.g., `sensor-1`). This is crucial because stateful operators need to know how to group the data.
5. **Stateful Windowing (`win.fold_window`)**: The pipeline groups the events using a 3-second sliding window (`SlidingWindower`). For each `device_id`, it accumulates all temperatures that arrived within those 3 seconds into a stateful list.
6. **Averaging (`op.map`)**: The pipeline takes that accumulated list of temperatures and mathematically calculates the mean average for that 3-second window.
7. **Threshold Filtering (`op.filter`)**: The stateless filter evaluates the newly calculated average. If it is `<= 30.0°C`, the event is dropped.
8. **Formatting (`op.map`)**: The surviving high-temperature events are transformed into a readable `🚨 STATEFUL ALERT 🚨` string.
9. **Output Sink (`op.output`)**: The pipeline reaches the end of the DAG and pushes the final alert string to the terminal (`StdOutSink`).

## Pandas vs Bytewax Comparison

If you are coming from the data science world, mapping Bytewax operators (`op`) to Pandas functions is a great way to build an intuition for stream processing! 

The fundamental difference to keep in mind is that **Pandas is bounded and eager** (it loads a static chunk of data into memory and operates on it all at once), whereas **Bytewax is unbounded and lazy** (it builds a pipeline graph and processes data piece-by-piece as it arrives infinitely over time).

| Bytewax Concept | Pandas Equivalent | Explanation |
| :--- | :--- | :--- |
| **`Dataflow` & `Stream`** | `pd.DataFrame` or `pd.Series` | The core data structure. In Pandas, it holds static data. In Bytewax, it represents a flowing pipe of data. |
| **`op.input`** | `pd.read_csv()`, `pd.read_json()` | Ingestion. Connecting to a data source to pull data into your environment. |
| **`op.map`** | `df.apply()`, `df.map()` | **1-to-1 transformation**. Applying a function to every single item to transform it (e.g., formatting our string). |
| **`op.filter`** | `df[df['temp'] > 30]`, `df.query()` | **Dropping data**. Keeping only the events that evaluate to `True`. |
| **`op.flat_map`** | `df.explode()` | **1-to-N transformation**. Taking a single event that contains a list and expanding it so each item becomes its own standalone event/row. |
| **`op.key_on`** | `df.set_index('device_id')` or `df.groupby('device_id')` | Prepares data for aggregation. You must route data by a specific "key" so that the stateful operators know how to group events. |
| **`win.fold_window`** | `df.groupby('device_id').rolling('3s').apply(...)` | **Stateful Aggregation**. Maintaining a stateful memory bucket that closes and calculates after the clock ticks past the window length. |
| **`op.inspect`** | `print(df.head())`, `df.info()` | **Debugging**. Peeking at the data currently flowing through a specific part of the pipeline without modifying it. |
| **`op.output`** | `df.to_csv()`, `df.to_sql()` | **Sinks**. Pushing the final processed data out of the pipeline. |
