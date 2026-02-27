<img src="https://r2cdn.perplexity.ai/pplx-full-logo-primary-dark%402x.png" style="height:64px;margin-right:32px"/>


```markdown
# INVISTIS Crypto Pipeline 🚀

Real-time Data Engineering platform for crypto portfolio management built for INVISTIS by DATA NEXT.

## Architecture
- **Sources**: Binance WebSocket, NewsAPI, FRED API
- **Streaming**: Kafka (Confluent Cloud) + Spark Structured Streaming
- **Batch**: Airflow DAG (daily FRED ingestion)
- **Sinks**: Parquet Data Lake + Supabase + Kafka alerts_topic

## Kafka Topics
| Topic | Description |
|---|---|
| trades_topic | Real-time Binance trades (BTC, ETH, BNB, SOL, ADA) |
| news_topic | Crypto news from NewsAPI |
| enriched_market_topic | Joined trades + news stream |
| alerts_topic | Enriched alerts fan-out output |

## Project Structure
```

crypto_pipeline/
├── binance_producer.py     \# Binance WebSocket → trades_topic
├── news_producer.py        \# NewsAPI → news_topic
├── local_engine.py         \# Spark Structured Streaming engine
├── fred_dag.py             \# Airflow DAG for daily FRED ingestion
├── fred_test.py            \# FRED API test script
├── data_lake/
│   ├── enriched_market_data/   \# Parquet files (Spark output)
│   └── fred/                   \# FRED CSV files (Airflow output)

```

## How to Run

```bash
# Terminal 1 - Binance stream
python binance_producer.py

# Terminal 2 - News stream  
python news_producer.py

# Terminal 3 - Spark engine (join + multi-sink)
python local_engine.py

# Terminal 4 - Airflow batch pipeline
airflow standalone
# Then open http://localhost:8080 and trigger fred_daily_ingestion DAG
```


## Technical Requirements Satisfied

- ✅ Kafka topics correctly designed (4 topics)
- ✅ Stream-to-stream join with watermark (10 min) on Spark
- ✅ Multi-sink fan-out from single Spark job (Parquet + Kafka + Supabase)
- ✅ Hybrid Batch + Streaming architecture (Airflow + Spark)
- ✅ Schemas formalized (StructType definitions)
- ✅ Scripts tested and validated end-to-end


## Stack

- Python 3.10
- Apache Spark 3.5 (Structured Streaming)
- Confluent Kafka (Cloud)
- Apache Airflow 3.x
- Supabase (PostgreSQL)
- FRED API (macroeconomic indicators)
- NewsAPI (crypto news)
- Binance WebSocket (real-time trades)

```
```
