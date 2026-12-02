# CryptoStream
## Real-Time Cryptocurrency Monitoring Dashboard

**Author:** Natoli ,Khadija,aditiya 
**Course:** CSCI 312  
**Instructor:** Dr. Adriano Cavalcanti  
**Semester:** Fall 2026  
**Assignment:** Final Task - Apache Kafka

## 1. Project Overview

CryptoStream is a real-time cryptocurrency monitoring application
that collects live Bitcoin (BTC) and Ethereum (ETH) prices from
the Coinbase public API.

The application uses Apache Kafka for real-time message streaming,
Apache Spark for stream processing, and Dash and Plotly for
interactive data visualization.

The application uses real market data rather than simulated data.

## 2. Project Objectives

- Integrate Apache Kafka with a big data processing framework.
- Retrieve real-time cryptocurrency prices from an online API.
- Publish live market data to a Kafka topic.
- Consume and process streaming data using Apache Spark.
- Display live cryptocurrency prices through interactive plots.
- Provide a user-friendly monitoring dashboard.

## 3. System Architecture

                          Coinbase API
                               |
                        Python Producer
                               |
                         Apache Kafka
                       Topic: crypto-prices
                          /          \
                         /            \
              Apache Spark        Kafka Consumer
            Structured Streaming        |
                  |               Dash / Plotly
            Console Output         Dashboard

Apache Spark and the dashboard independently consume data
from the same Kafka topic.

## 4. Technologies Used

| Technology | Purpose |
|------------|---------|
| Python 3.12 | Application development |
| Java 21 | Kafka and Spark runtime |
| Apache Kafka 4.4.0 | Real-time message streaming |
| Apache Spark 4.0.1 | Big data stream processing |
| Coinbase API | Live cryptocurrency data |
| Kafka-Python | Producer and consumer implementation |
| Dash | Web dashboard |
| Plotly | Interactive data visualization |

## 5. Project Files

- producer.py: Retrieves and publishes live cryptocurrency prices.
- spark_processor.py: Processes Kafka messages using Spark.
- dashboard.py: Consumes Kafka data and displays interactive plots.
- requirements.txt: Required Python libraries.
- README.md: Project documentation.
- evidence/: Terminal outputs and demonstration screenshots.

## 6. Data Source

Bitcoin:
https://api.coinbase.com/v2/prices/BTC-USD/spot

Ethereum:
https://api.coinbase.com/v2/prices/ETH-USD/spot

The producer retrieves prices approximately every 10 seconds.

Each Kafka message contains:

- timestamp: Collection time in UTC
- symbol: BTC or ETH
- price: Cryptocurrency spot price
- currency: USD

Example message collected during testing:

{
    "timestamp": "2026-12-01T23:23:47.541398+00:00",
    "symbol": "BTC",
    "price": 59516.795,
    "currency": "USD"
}

## 7. Installation

The project was developed and tested on macOS with Apple Silicon.

Prerequisites:

- Python 3.12
- Java 21
- Homebrew
- Internet connection

Install Kafka:

    brew install kafka

Configure Java:

    export JAVA_HOME=$(/usr/libexec/java_home -v 21)
    export PATH="$JAVA_HOME/bin:$PATH"

Create a Python virtual environment:

    python3 -m venv .venv
    source .venv/bin/activate

Install Python dependencies:

    pip install -r requirements.txt

## 8. Running the Application

Start the Kafka broker:

    brew services start kafka

Create the Kafka topic if it does not already exist:

    kafka-topics --create \
      --topic crypto-prices \
      --bootstrap-server localhost:9092 \
      --partitions 1 \
      --replication-factor 1

Open three terminals in the project directory.
Activate the Python virtual environment in each terminal:

    source .venv/bin/activate

Terminal 1 - Start the producer:

    python -u producer.py

Terminal 2 - Start Apache Spark:

    export JAVA_HOME=$(/usr/libexec/java_home -v 21)
    export PATH="$JAVA_HOME/bin:$PATH"
    export SPARK_LOCAL_IP=127.0.0.1

    spark-submit \
      --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 \
      spark_processor.py

Terminal 3 - Start the dashboard:

    python -u dashboard.py

Open the dashboard in a web browser:

    http://127.0.0.1:8050

The Spark Kafka connector is downloaded during the first execution.

Press Ctrl+C in each terminal to stop the application components.

## 9. Dashboard Features

- Live Bitcoin and Ethereum prices in USD.
- Separate interactive cryptocurrency price history charts.
- Percentage price change over the displayed period.
- Automatic refresh every five seconds.
- Kafka record count for displayed data.
- Interactive zooming and hover information.
- Dark-themed user interface.
- Storage of up to 300 recent records per cryptocurrency.

## 10. Testing and Results

| Test | Result |
|------|--------|
| Kafka broker startup | Passed |
| Kafka topic creation | Passed |
| Coinbase Bitcoin API | Passed |
| Coinbase Ethereum API | Passed |
| Real-time Kafka producer | Passed |
| Kafka console consumer | Passed |
| Apache Spark execution | Passed |
| Spark and Kafka streaming integration | Passed |
| Dashboard consumer | Passed |
| Live price visualization | Passed |

The Kafka console consumer successfully processed 10 messages
during independent verification.

Apache Spark successfully processed continuous streaming batches,
with successful output observed through Batch 37.

During dashboard testing, 559 cryptocurrency records were
displayed, including live prices and percentage changes.

Example observed dashboard values:

- Bitcoin: $59,666.33
- Ethereum: $1,660.99
- Bitcoin price change: +0.251%
- Ethereum price change: +0.109%

These values represent an observed testing snapshot.
Prices change continuously as new market data becomes available.

## 11. Evidence

The evidence directory contains terminal outputs collected
during implementation and testing:

- 01_kafka_topic.txt
- 02_python_libraries.txt
- 03_producer.txt
- 04_kafka_consumer.txt
- 05_spark_streaming.txt
- 06_dashboard.txt

## 12. Limitations and Future Improvements

- The application currently monitors Bitcoin and Ethereum only.
- Market data is collected through periodic API requests.
- The dashboard stores recent records in memory.
- The system runs locally using a single Kafka broker.
- Spark and the dashboard consume Kafka messages independently.

Future improvements could include additional cryptocurrencies,
persistent database storage, Spark-generated analytics,
price alerts, and distributed cloud deployment.

## 13. Conclusion

CryptoStream demonstrates the integration of Apache Kafka,
Apache Spark, real-time online data, and interactive visualization.

The project successfully collects live cryptocurrency prices,
publishes them through Kafka, processes streaming messages
using Apache Spark, and presents market data through a
user-friendly web dashboard.
