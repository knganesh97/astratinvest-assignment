---

# 📌 **Market Data Platform — Full Design Document**

---

## 1. **Problem Overview**

We must design a **low-latency market data platform** for Indian equities and options with capabilities to:

* Ingest **DMA + 2 snapshot feeds**
* Publish **real-time ticks over WebSockets**
* Persist **tick-level history efficiently**
* Support **historical queries**
* Provide **replay functionality** (1×, 2×, 10×, 100×, burst)
* Handle **failover, ordering, deduplication, scaling, and backpressure**

This is a **distributed streaming system** with elements of **time-series storage, messaging, replay engineering, and real-time delivery.**

---

## 2. **High-Level Architecture**

```
          ┌──────────────────────────────┐
          │ Market Feeds                 │
          │ DMA | Snapshot A | Snapshot B│
          └──────────────────────────────┘
                          │
                          ▼
          ┌──────────────────────────────┐
          │ Feed Handlers (Parsing +     │
          │ Normalization + Validation)  │
          └──────────────────────────────┘
                          │
                          ▼
    ┌──────────────────────────────────────────────────────┐
    │ Deduplication | Sequencing | Ordering | Failover     │
    └──────────────────────────────────────────────────────┘
                          │
                          ▼
          ┌──────────────────────────────┐
          │ Distributed Event Bus        │
          │ (Kafka/NATS/Redpanda)        │
          └──────────────────────────────┘
                     │             │
                     ▼             ▼
     ┌─────────────────────┐   ┌─────────────────────┐
     │ Storage Writers     │   │ Real-Time Publisher │
     │ (TSDB + Object)     │   │ (WebSockets + RB)  │
     └─────────────────────┘   └─────────────────────┘
                     │             │
                     ▼             ▼
     ┌───────────────────────┐ ┌──────────────────────┐
     │ Historical Query API  │ │ Replay Service       │
     └───────────────────────┘ └──────────────────────┘
```

---

# 3. **Component-Level Design with Decisions, Pros/Cons, Alternatives**

---

### **3.1 Feed Handler Layer**

**Design Choice:**
Use **separate feed handlers per source**, each normalizing to a unified schema.

#### Why?

* Different feeds use different encodings (binary/FAST/protobuf).
* DMA is incremental; snapshots are full L2 book replacements.

#### Pros

| Pro                            | Why it matters                                 |
| ------------------------------ | ---------------------------------------------- |
| Decouples feed formats         | Easier maintenance and onboarding new feeds    |
| Independent scaling            | DMA may need higher processing throughput      |
| Simpler normalization pipeline | All downstream consumers see consistent format |

#### Cons

| Con                                  | Impact                   |
| ------------------------------------ | ------------------------ |
| More components to manage            | Complexity in deployment |
| Needs cross-feed consistency testing | QA overhead              |

#### Alternatives

| Approach                                         | Trade-off                            |
| ------------------------------------------------ | ------------------------------------ |
| **Unified parser service** using plugin protocol | Simpler ops but less fault isolation |

---

### **3.2 Deduplication + Ordering + Failover Logic**

**Design Choice:**
Use a **per-symbol ordered processing queue** backed by:

* A **sequence-aware dedup hash (LRU)**
* A **small timestamp/sequence reorder buffer**
* Feed selection priority: DMA → Snapshot-A → Snapshot-B

#### Pros

| Pro                                       | Benefit                           |
| ----------------------------------------- | --------------------------------- |
| Guarantees strict tick ordering           | Required for replay consistency   |
| Handles exchange disorder/non-determinism | Real exchanges do send late ticks |
| Smooth failover without gaps              | Consistent UX for live clients    |

#### Cons

| Con                                         | Risk                                       |
| ------------------------------------------- | ------------------------------------------ |
| Buffer introduces bounded latency (1-10 ms) | Matters for ultra-low latency trading      |
| Sequence resets require heuristics          | Exchanges sometimes restart numbers midday |

#### Alternatives

| Alternative                                          | When it's better                               |
| ---------------------------------------------------- | ---------------------------------------------- |
| **Lamport clock or vector clocks**                   | If multiple exchanges/tape sources merge       |
| **Watermark-based streaming semantics (like Flink)** | If system favors high throughput > low latency |

---

### **3.3 Event Bus Choice: Kafka (or Redpanda)**

#### Decision Justification

Kafka provides:

* Write-ahead durability
* Replayable streams
* Backpressure handling
* Partitioned scaling

#### Pros

| Pro                                     | Why useful            |
| --------------------------------------- | --------------------- |
| Enables replay and backfill             | Matches requirement   |
| Separation of ingestion vs distribution | Fault isolation       |
| Supports millions of messages/sec       | Good for market feeds |

#### Cons

| Con                                   | Impact                         |
| ------------------------------------- | ------------------------------ |
| Operational overhead                  | Requires monitoring and tuning |
| Cold start or topic expansion latency | Scaling not instantaneous      |

#### Alternatives

| Option             | When better                                |
| ------------------ | ------------------------------------------ |
| **NATS JetStream** | If latency priority > retention durability |
| **Redis Streams**  | If simpler ops and moderate scale          |

---

### **3.4 Storage Design**

#### Decision: **ClickHouse as Primary TSDB**

##### Why:

* Columnar, compressed, fast aggregation
* Native ORDER BY index improves range filtering
* Supports huge volumes (billions/day)

#### Pros

| Pro                                  | Benefit                           |
| ------------------------------------ | --------------------------------- |
| Fast tick lookup by symbol+timestamp | Required for replay and analytics |
| Efficient compression                | Cuts cost by 5-20×                |
| Scales horizontally                  | Commodity hardware friendly       |

#### Cons

| Con                                | Impact                         |
| ---------------------------------- | ------------------------------ |
| Not optimal for row-level mutation | Late corrections may be costly |
| Writes require batching            | Adds write buffering logic     |

#### Alternative Choices

| Storage                         | When preferable                                          |
| ------------------------------- | -------------------------------------------------------- |
| TimescaleDB                     | If workloads require SQL joins + transactional semantics |
| Apache Pinot/Druid              | If mostly analytics, not tick-level replay               |
| S3 Parquet + DuckDB / Snowflake | For archival deep history                                |

---

### **3.5 Replay Service**

#### Design Choice:

Multi-symbol replay using a **min-heap priority queue** ordered by timestamp.

#### Pros

| Pro                                            | Effect                                |
| ---------------------------------------------- | ------------------------------------- |
| Guarantees ordering during multi-symbol replay | Matches "replay must follow DMA path" |
| Efficient memory footprint                     | Only holds next tick per symbol       |

#### Cons

| Con                               | Impact                              |
| --------------------------------- | ----------------------------------- |
| Heap comparisons add CPU overhead | Slight delay at 10M ticks/sec scale |
| Requires per-symbol iterators     | Higher software complexity          |

#### Alternative

| Approach                                      | Trade-off                                                           |
| --------------------------------------------- | ------------------------------------------------------------------- |
| Pre-sorted event stream (single file per day) | Faster replay but slower ingestion + storage compaction step needed |

---

### **3.6 WebSocket Real-Time Delivery with Ring Buffer**

#### Decision Justification

Use **ring buffer** per symbol to provide:

* Immediate backfill
* Lossy eviction (old ticks drop)
* O(1) operations

#### Pros

| Pro                                      | Why                             |
| ---------------------------------------- | ------------------------------- |
| Avoids unbounded memory growth           | Handles slow consumers          |
| Ideal for burst backfill                 | WebSocket clients catch up fast |
| Minimal contention with lock-free queues | Works well under load           |

#### Cons

| Con                               | Impact                             |
| --------------------------------- | ---------------------------------- |
| Backfill size limited             | Some clients may miss long history |
| Loses strict durability semantics | Cached backfill ≠ stored history   |

#### Alternative

| Approach                         | When better                          |
| -------------------------------- | ------------------------------------ |
| Kafka consumer groups per client | If delivery guarantee > latency/perf |

---

### **3.7 Historical API Server**

#### Design Choice:

RESTful API with **three primary endpoint categories**: raw ticks, aggregates, and search.

#### API Specification

##### 1. Tick Query Endpoint
```
GET /api/v1/ticks/{symbol}
Query Parameters:
  - from: ISO8601 timestamp (required)
  - to: ISO8601 timestamp (required)
  - limit: int (default: 10000, max: 100000)
  - offset: int (for pagination)

Response:
{
  "symbol": "RELIANCE",
  "ticks": [
    {
      "ts": "2025-11-22T09:15:00.123456Z",
      "seq": 12345,
      "bid": 2450.50,
      "ask": 2450.75,
      "last": 2450.60,
      "volume": 1000,
      "src": "DMA"
    }
  ],
  "count": 9543,
  "has_more": true
}
```

##### 2. Aggregates Endpoint
```
GET /api/v1/aggregates/{symbol}/{interval}
Path Parameters:
  - interval: 1s|5s|1m|5m|15m|1h|1d
  
Query Parameters:
  - from: ISO8601 timestamp (required)
  - to: ISO8601 timestamp (required)

Response:
{
  "symbol": "NIFTY50",
  "interval": "1m",
  "bars": [
    {
      "ts": "2025-11-22T09:15:00Z",
      "open": 19500.25,
      "high": 19505.50,
      "low": 19498.75,
      "close": 19502.00,
      "volume": 45000,
      "vwap": 19501.35,
      "trades": 1250
    }
  ]
}
```

##### 3. Search Endpoint
```
GET /api/v1/search
Query Parameters:
  - query: string (symbol pattern, e.g., "REL*" or "NIFTY")
  - type: equity|option|future (optional filter)
  - limit: int (default: 50)

Response:
{
  "results": [
    {
      "symbol": "RELIANCE",
      "name": "Reliance Industries Ltd",
      "type": "equity",
      "exchange": "NSE"
    },
    {
      "symbol": "RELIANCE-CE-2500-DEC",
      "name": "Reliance Call Option",
      "type": "option",
      "exchange": "NFO"
    }
  ]
}
```

#### Implementation Details

**Query Optimization Strategy:**

| Technique                      | Purpose                               |
| ------------------------------ | ------------------------------------- |
| Pre-aggregated materialized views | Fast OHLCV without full scan      |
| Symbol-based table partitioning   | Reduce query scope                |
| Read replicas                     | Distribute query load             |
| Response caching (Redis)          | Recently accessed ranges cached   |

**Aggregation Query (ClickHouse):**

```sql
SELECT 
  toStartOfInterval(ts, INTERVAL 1 MINUTE) as bar_time,
  first_value(last) as open,
  max(last) as high,
  min(last) as low,
  last_value(last) as close,
  sum(volume) as volume,
  sum(last * volume) / sum(volume) as vwap,
  count(*) as trades
FROM ticks
WHERE symbol = ? AND ts BETWEEN ? AND ?
GROUP BY bar_time
ORDER BY bar_time
```

#### Pros

| Pro                                 | Benefit                             |
| ----------------------------------- | ----------------------------------- |
| Standard RESTful interface          | Easy client integration             |
| Pagination prevents memory overflow | Handles large result sets           |
| Multiple aggregation intervals      | Serves different analysis needs     |
| Search enables symbol discovery     | Improves user experience            |

#### Cons

| Con                              | Mitigation                          |
| -------------------------------- | ----------------------------------- |
| REST not ideal for streaming     | Use WebSocket for real-time         |
| Large range queries can timeout  | Enforce max time range limits       |
| Aggregation compute intensive    | Pre-compute popular intervals       |

#### Alternatives

| Approach       | When better                                  |
| -------------- | -------------------------------------------- |
| GraphQL API    | If clients need flexible field selection     |
| gRPC           | If prioritizing performance over flexibility |
| SQL interface  | If users are data analysts with SQL skills   |

---

### **3.8 WebSocket Protocol Specification**

#### Design Choice:

**JSON-based message protocol** with explicit state markers for backfill vs live data.

#### Protocol Flow

##### 1. Connection & Authentication
```json
Client → Server (on connect):
{
  "type": "auth",
  "token": "Bearer <JWT_TOKEN>"
}

Server → Client:
{
  "type": "auth_ack",
  "status": "success",
  "client_id": "abc123",
  "server_time": "2025-11-22T09:15:00.000000Z"
}
```

##### 2. Subscription
```json
Client → Server:
{
  "type": "subscribe",
  "symbols": ["RELIANCE", "TCS", "INFY"],
  "backfill": true,
  "backfill_duration_ms": 60000  // Request last 60s of data
}

Server → Client (acknowledgment):
{
  "type": "subscribe_ack",
  "symbols": ["RELIANCE", "TCS", "INFY"],
  "backfill_start_ts": "2025-11-22T09:14:00.000000Z",
  "live_cutoff_ts": "2025-11-22T09:15:00.000000Z"
}
```

##### 3. Tick Messages

**Stale (Backfill) Tick:**
```json
{
  "type": "tick",
  "symbol": "RELIANCE",
  "ts": "2025-11-22T09:14:30.123456Z",
  "seq": 12340,
  "bid": 2450.50,
  "ask": 2450.75,
  "last": 2450.60,
  "volume": 1000,
  "src": "DMA",
  "state": "stale",
  "backfill": true
}
```

**Live Tick:**
```json
{
  "type": "tick",
  "symbol": "RELIANCE",
  "ts": "2025-11-22T09:15:02.456789Z",
  "seq": 12350,
  "bid": 2451.00,
  "ask": 2451.25,
  "last": 2451.10,
  "volume": 500,
  "src": "DMA",
  "state": "live",
  "backfill": false
}
```

**Backfill Complete Marker:**
```json
{
  "type": "backfill_complete",
  "symbol": "RELIANCE",
  "ticks_sent": 2543,
  "cutoff_ts": "2025-11-22T09:15:00.000000Z"
}
```

##### 4. Unsubscribe
```json
Client → Server:
{
  "type": "unsubscribe",
  "symbols": ["INFY"]
}

Server → Client:
{
  "type": "unsubscribe_ack",
  "symbols": ["INFY"]
}
```

##### 5. Error Messages
```json
{
  "type": "error",
  "code": "SYMBOL_NOT_FOUND",
  "message": "Symbol 'INVALID' does not exist",
  "symbols": ["INVALID"]
}
```

##### 6. Heartbeat (Keep-Alive)
```json
Server → Client (every 30s):
{
  "type": "heartbeat",
  "ts": "2025-11-22T09:15:30.000000Z"
}

Client → Server:
{
  "type": "pong",
  "ts": "2025-11-22T09:15:30.100000Z"
}
```

#### State Transition Logic

```
┌─────────────┐
│ Subscribe   │
└──────┬──────┘
       │
       ▼
┌─────────────────────┐
│ Backfill Phase      │ ← state="stale", backfill=true
│ (T₀ → T)            │
└──────┬──────────────┘
       │
       ▼
┌─────────────────────┐
│ backfill_complete   │
└──────┬──────────────┘
       │
       ▼
┌─────────────────────┐
│ Live Phase          │ ← state="live", backfill=false
│ (T → present)       │
└─────────────────────┘
```

#### Ring Buffer Integration

**Pseudocode:**
```python
class SymbolRingBuffer:
    def __init__(self, size=10000):
        self.buffer = [None] * size
        self.write_idx = 0
        self.live_cutoff_ts = None
        
    def append(self, tick):
        self.buffer[self.write_idx % len(self.buffer)] = tick
        self.write_idx += 1
        
    def get_backfill(self, from_ts):
        # Return all ticks >= from_ts, marked as stale
        start_idx = max(0, self.write_idx - len(self.buffer))
        for i in range(start_idx, self.write_idx):
            tick = self.buffer[i % len(self.buffer)]
            if tick and tick.ts >= from_ts:
                yield {**tick, "state": "stale", "backfill": True}
                
    def mark_live_cutoff(self):
        self.live_cutoff_ts = now()
        
    def is_live(self, tick):
        return tick.ts >= self.live_cutoff_ts
```

#### Pros

| Pro                                  | Benefit                                |
| ------------------------------------ | -------------------------------------- |
| Explicit state markers               | Clients know data freshness            |
| JSON is human-readable               | Easy debugging and client development  |
| Backfill integrated in subscription  | No separate API call needed            |
| Heartbeat prevents phantom disconnects | Robust connection management         |

#### Cons

| Con                          | Mitigation                              |
| ---------------------------- | --------------------------------------- |
| JSON overhead vs binary      | Use MessagePack/Protobuf for HFT clients |
| State tracking complexity    | Clear cutoff timestamp protocol         |
| Large backfills block socket | Stream backfill with rate limiting      |

#### Alternatives

| Protocol           | When better                                |
| ------------------ | ------------------------------------------ |
| Binary (Protobuf)  | Ultra-low latency requirements             |
| FIX protocol       | Compatibility with existing trading systems |
| Server-Sent Events | If only server→client push needed          |

---

---

## 4. **Data Model**

### Tick Table (Final Schema)

```
symbol String,
ts DateTime64(6),
seq UInt64,
bid Float64,
ask Float64,
last Float64,
volume UInt64,
src LowCardinality(String)
```

Index: `(symbol, ts)`
Partitioning: `toDate(ts)`
Compression: ZSTD(3)

---

## 5. **Replay Engine Pseudocode**

```python
def replay(symbols, speed):
    streams = {sym: load_stream(sym) for sym in symbols}
    heap = PriorityQueue()

    # preload
    for sym, stream in streams.items():
        tick = next(stream, None)
        if tick: heap.push((tick.ts, sym, tick))

    last_ts = None

    while heap:
        ts, sym, tick = heap.pop()

        if last_ts:
            sleep((ts-last_ts)/speed)
        last_ts = ts

        publish_to_pipeline(tick)

        next_tick = next(streams[sym], None)
        if next_tick: heap.push((next_tick.ts, sym, next_tick))
```

---

## 6. **Backpressure Strategy**

* Drop messages for slow clients (not blocking publisher)
* Apply adaptive throttling
* Buffer to disk when Kafka consumer lag > threshold

---

## 7. **Failure Handling**

| Failure              | Strategy                                             |
| -------------------- | ---------------------------------------------------- |
| Feed outage          | Auto-switch source priority                          |
| Replay inconsistency | CRC validation per batch                             |
| DB slow writes       | Local WAL buffer + async flush                       |
| WebSocket overload   | Disconnect slow clients + push snapshot resume token |

---

## 8. **Final Trade-off Summary**

| Axis                  | Chosen               | Optimized For                   |
| --------------------- | -------------------- | ------------------------------- |
| Latency vs Durability | Low latency          | Real-time trading               |
| Volume vs Query Speed | Columnar TSDB        | Historical usage                |
| Client Backfill Model | Ring Buffer          | Low-friction UX                 |
| Replay Approach       | On-demand heap merge | Correctness + reuse of pipeline |

---

# Conclusion

This design satisfies all functional and non-functional requirements:

* Ultra-low latency ingestion
* Fault-tolerant distribution via Kafka
* Durable, compressible time-series storage
* Real-time + replay consumption paths
* Scalable WebSockets with smart buffering
* Historical analytics support

---