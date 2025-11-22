Take-Home Assignment — Market Data Platform Design

Duration: 1–2 days
Deliverables: Architecture document + data model + design decisions + pseudocode

Introduction
Design a Market Data Platform for Indian equities and options that ingests market data, publishes
real-time events, stores history, and replays historical days.

Requirements

1. Market Data Ingestion
- DMA feed + 2 snapshot feeds
- Normalize, deduplicate, order, failover
2. Data Persistence
- Store all ticks
- DB schema for time range queries
3. Historical API Server
- Endpoints for ticks, aggregates, search
4. Real-Time WebSocket Publisher
- Client subscriptions
- Backfill from T0 → T at higher rate
- Mark stale/live events
5. Replay Service
- Replay any past day
- Speeds: 1×, 2×, 10×, 100×, burst
- Correct ordering
- Same path as DMA
6. Scale & Reliability
- Throughput, partitioning, backpressure
7. Data Structures & Algorithms
- Buffers, sequence tracking
- Ring buffers for backfill
- Multi-symbol replay using heap
- Pseudocode required
8. Deliverables
- Architecture diagram
- Component descriptions
- Data model
- WebSocket protocol
- Replay design
- Failure handling
- Trade-offs

Evaluation Criteria

- Architecture clarity
- Data structure design
- Correctness
- Handling edge cases
- Scalability
- Replay engine quality
