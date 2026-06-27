# Mermaid Parser Test 2

Let's try one more experiment. You mentioned the *first* diagram in the README worked (the one going left-to-right). Let's test if your editor only supports `LR` (Left-to-Right) and completely fails on `TD` (Top-Down).

## Test 1: Basic flowchart LR (Left-to-Right)
```mermaid
flowchart LR
    A --> B
```

## Test 2: Basic flowchart TD (Top-Down)
```mermaid
flowchart TD
    A --> B
```

## Test 3: The exact first diagram from README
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
