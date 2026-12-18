# Wind farm monitoring

A turbine goes quiet on the dashboard. Did it stop transmitting, send a malformed reading or hit a storage backlog? This project tracks those stages separately for **T101, T102 and T103**.

## Architecture

```mermaid
flowchart LR
    A[Three simulated turbines] --> B[Mosquitto MQTT]
    B --> C[Python validator]
    C -->|Valid| D[In-memory retry queue]
    D --> E[Redis Streams]
    E --> F[MongoDB archive]
    F --> G[CSV for Power BI]
    C --> H[Prometheus metrics]
    D --> H
    H --> I[Grafana]
```

[consumer.py](consumer.py) adapts my original OFPPT consumer with configurable hosts. The simulator, archive worker and Compose setup provide a portable demo. The repository includes the CSV export path for Power BI and manual Grafana setup. The original dashboard files are not included.

## Run offline first

From the repository root, use a Python 3.11 virtual environment.

```sh
python -m pip install -r requirements.txt
python simulate.py --rounds 1
python -m unittest -v
```

Expect three validated records. Each contains a turbine ID, row, UTC timestamp and the original JSON payload. The simulator uses fictional one-second intervals. Null measurements are retained. Missing keys, invalid timestamps, mismatched topic IDs and non-finite values fail validation.

## Run the local stack

Docker Compose starts seven services. The broker accepts anonymous traffic for this loopback-only demo. Keep it on a trusted development machine.

```sh
docker compose up -d --build
docker compose logs consumer
```

Wait for the consumer to subscribe to the three topics before sending data. Run the following from the host virtual environment.

```sh
python simulate.py --publish --rounds 60
docker compose exec redis XLEN windfarm:stream
docker compose exec -T archive python archive.py --export > readings.csv
```

A clean run sends 180 messages. Allow the archive to catch up before exporting. Import the CSV in Power BI, group by turbine and plot power against time. Stop the services with `docker compose down`. Named volumes retain data between runs.

## Follow a reading

1. Inspect [the metrics endpoint](http://localhost:8000/metrics) or [Prometheus](http://localhost:9090).
2. In [Grafana](http://localhost:3000), add Prometheus at `http://prometheus:9090` as the data source.
3. Compare these queries in Explore.

| PromQL | What to check |
| --- | --- |
| `sum by (turbine_id) (rate(windfarm_messages_received_total[1m]))` | Which turbines are transmitting? |
| `increase(windfarm_messages_rejected_total[5m])` | Did any payload fail validation? |
| `windfarm_pending_messages` | Are valid messages waiting for Redis? |
| `windfarm_messages_stored_total` | How many writes succeeded since startup? |

## Failure modes

The consumer buffers up to 10,000 pending writes in memory. A crash can lose pending data. After an uncertain Redis write, it checks the last ten entries before retrying. MQTT QoS 1 can still deliver duplicates. The archive replays the stream on restart and upserts by Redis entry ID. This makes replay idempotent for a given entry but distinct entries may carry identical readings. For longer runs, plan retention and durable checkpoints.

**Mohammed Yassine BELARBI** · [GitHub profile](https://github.com/Yassine-022)
