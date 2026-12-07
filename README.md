# ⚽ Live Football Scores Analysis

A Big Data project that collects football match data using API-Football, processes incoming match events through a real-time data pipeline, and analyzes football statistics.

## 📌 Project Overview

The project aims to collect and analyze football match data, including:

- Goals and assists
- Yellow and red cards
- Player substitutions
- Team scores over time
- Goal-scoring patterns across match intervals
- Home vs. away team performance

The system uses **Apache Kafka** for data streaming, **Apache NiFi** for ETL, **Apache Spark Structured Streaming** for real-time processing, and **PostgreSQL** for data storage.

## 🏗️ System Architecture

```text
              API-Football
                    |
                    v
             Python Collector
                    |
                    v
           Kafka: Raw Events
                    |
                    v
               Apache NiFi
             (ETL / Cleaning)
                    |
                    v
         Kafka: Clean Events
                    |
                    v
        Apache Spark Streaming
             (Analytics)
                    |
                    v
               PostgreSQL
                    |
                    v
                Streamlit
             (Visualization)
```

### Pipeline Stages

| Stage             | Technology   | Responsibility                                 |
| ----------------- | ------------ | ---------------------------------------------- |
| Data Source       | API-Football | Provides football match data and events        |
| Data Collection   | Python       | Fetches and prepares incoming data             |
| Message Streaming | Apache Kafka | Transfers events between pipeline stages       |
| Data Cleaning     | Apache NiFi  | Validates, cleans, and transforms events       |
| Data Processing   | Apache Spark | Processes streams and calculates analytics     |
| Data Storage      | PostgreSQL   | Stores processed events and analytical results |
| Visualization     | Streamlit    | Displays statistics and insights               |

## 🛠️ Technologies

- **Python** – Data collection and integration.
- **API-Football** – Football data provider.
- **Apache Kafka** – Distributed event streaming.
- **Apache NiFi** – Data ingestion and ETL.
- **Apache Spark Structured Streaming** – Stream processing and analytics.
- **PostgreSQL** – Relational database.
- **Streamlit** – Interactive dashboard.
- **Docker** – Containerized environment for infrastructure services.

## 📡 Kafka Topics

The project uses two main Kafka topics:

| Topic                       | Description                                 |
| --------------------------- | ------------------------------------------- |
| `football.raw.events`       | Receives events collected from API-Football |
| `football.processed.events` | Receives cleaned events from NiFi           |

## 📊 Planned Analytics

The processed data will be used to generate insights such as:

- Goals scored in different match intervals.
- First-half vs. second-half goal comparisons.
- Home team vs. away team scoring performance.
- Player goal and assist statistics.
- Yellow and red card statistics.
- Match event timelines.

## 👥 Team Responsibilities

| Team Member    | Responsibility                                     |
| -------------- | -------------------------------------------------- |
| Momen          | API-Football integration and Python data collector |
| Nour Zekry     | Kafka and NiFi integration                         |
| Ziad Shrief    | Kafka and NiFi integration                         |
| Mohammed Tarek | Spark Streaming and analytics                      |
| Youssef Sedky  | PostgreSQL database support                        |
| Amr Ahmed      | Streamlit dashboard and visualization              |

## 📁 Project Structure

```text
football-big-data/
│
├── collector/          # Python data collection
│
├── nifi/               # NiFi ETL configuration
│
├── spark/              # Spark streaming and analytics
│
├── database/           # PostgreSQL schema and scripts
│
├── dashboard/          # Streamlit application
│
├── docs/               # Project documentation
│
├── docker-compose.yml  # Infrastructure configuration
│
├── requirements.txt    # Python dependencies
│
├── .env.example        # Environment variable template
│
└── README.md
```

## 🚀 Getting Started

### Prerequisites

- Python 3.13+
- Docker Desktop and Docker Compose
- Git
- API-Football API key

### 1. Clone the repository

```bash
git clone <repository-url>
cd football-big-data
```

### 2. Create a virtual environment

```bash
python -m venv .venv
```

Activate it on Windows:

```powershell
.venv\Scripts\Activate.ps1
```

### 3. Install dependencies

```bash
pip install -r requirements.txt
```

### 4. Configure environment variables

Create a `.env` file in the project root:

```env
API_FOOTBALL_KEY=your_api_key
```

> **Never commit your `.env` file or expose your API key.**

### 5. Start infrastructure

```bash
docker compose up -d
```

Additional instructions for running NiFi, Spark, PostgreSQL, and the dashboard will be added as their components are integrated.

## 🔐 Data Source

This project uses **API-Football** to retrieve football fixtures, match information, and events.

API access and available live data depend on the subscription plan and its request limits.
