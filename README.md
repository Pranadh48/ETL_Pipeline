# Weather ETL Pipeline Using Apache Airflow

## Overview

This project implements an automated ETL (Extract, Transform, Load) pipeline using **Apache Airflow** to retrieve weather data from the **Open-Meteo API**, transform the extracted information, and store it in a **PostgreSQL database**.

The pipeline is orchestrated using Apache Airflow and follows a modular task-based architecture using the TaskFlow API. It automatically executes on a daily schedule, reducing manual intervention and demonstrating how API-driven data pipelines can be automated and managed.

The project also uses **Docker and Docker Compose** to containerize and manage the Airflow execution environment.

## Architecture

The pipeline follows three main stages:

```text
        Open-Meteo API
               |
               v
         EXTRACT TASK
          (HttpHook)
               |
               v
          XCom Transfer
               |
               v
        TRANSFORM TASK
         (Python Logic)
               |
               v
          XCom Transfer
               |
               v
           LOAD TASK
        (PostgresHook)
               |
               v
          PostgreSQL
          weather_data
```

Apache Airflow manages the execution order, scheduling, and monitoring of all three tasks.

## Project Workflow

### 1. Extract

- Connects to the Open-Meteo API using Airflow's HTTP Hook.
- Sends a GET request to retrieve current weather information.
- Fetches weather attributes including:
  - Temperature
  - Wind Speed
  - Wind Direction
  - Weather Code
- Converts the API response into a Python dictionary using JSON parsing.

### 2. Transform

- Receives extracted data through Airflow XCom.
- Selects the required weather attributes from the API response.
- Structures the extracted information into a simplified Python dictionary.
- Prepares the transformed data for database insertion.

### 3. Load

- Connects to PostgreSQL using Airflow's PostgresHook.
- Creates the destination table if it does not already exist.
- Inserts the transformed weather information into the database.
- Commits the transaction to persist the records.

## Technologies Used

| Technology | Purpose |
|---|---|
| Python | ETL implementation and data transformation |
| Apache Airflow | Workflow orchestration and scheduling |
| Open-Meteo API | External weather data source |
| HttpHook | HTTP API communication |
| TaskFlow API | Defining and managing Airflow tasks |
| XCom | Inter-task data exchange |
| PostgreSQL | Storing transformed weather data |
| PostgresHook | PostgreSQL database connectivity |
| Docker | Containerizing the execution environment |
| Docker Compose | Managing Airflow containers |

## Project Structure

```text
ETL_Pipeline/
│
├── dags/
│   └── weather_etl_pipeline.py
│
├── tests/
│   └── dags/
│
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── packages.txt
├── airflow_settings.yaml
└── README.md
```

## Airflow DAG Configuration

**DAG ID:** `weather_etl_pipeline`

**Schedule:** `@daily`

**Catchup:** `False`

**Location:** London

**Coordinates:**
- Latitude: 51.5074
- Longitude: -0.1278

The workflow consists of three sequential tasks:

1. `extract_weather_data`
2. `transform_weather_data`
3. `load_weather_data`

Task dependencies are managed using the Airflow TaskFlow API. Task return values are automatically exchanged through XCom.

## Database Schema

The pipeline stores the processed weather information in a PostgreSQL table named `weather_data`.

| Column | Data Type | Description |
|---|---|---|
| id | SERIAL PRIMARY KEY | Unique record identifier |
| latitude | VARCHAR(50) | Location latitude |
| longitude | VARCHAR(50) | Location longitude |
| temperature | FLOAT | Current temperature |
| windspeed | FLOAT | Wind speed |
| winddirection | FLOAT | Wind direction |
| weathercode | INT | Weather condition code |
| timestamp | TIMESTAMP | Database insertion timestamp |

The table is automatically created if it does not exist.

Each successful pipeline execution inserts a new weather record.

## Prerequisites

Make sure the following tools are installed:

- Python
- Docker
- Docker Compose
- Apache Airflow environment
- Git

## Configuration

Before running the pipeline, configure the following Airflow Connections.

### 1. Open-Meteo API Connection

| Field | Value |
|---|---|
| Connection ID | `open_meteo_api` |
| Connection Type | HTTP |
| Host | `https://api.open-meteo.com` |

The API does not require authentication for this project.

### 2. PostgreSQL Connection

| Field | Value |
|---|---|
| Connection ID | `postgres_default` |
| Connection Type | Postgres |
| Host | Your PostgreSQL service hostname |
| Database | Your target database |
| Port | 5432 |
| Username | Your PostgreSQL username |
| Password | Your PostgreSQL password |

Ensure that the PostgreSQL connection points to the database where you want to store the weather records.

## Running the Project

### Step 1: Clone the Repository

```bash
git clone https://github.com/Pranadh48/ETL_Pipeline.git
```

### Step 2: Navigate to the Project Directory

```bash
cd ETL_Pipeline
```

### Step 3: Start the Airflow Environment

```bash
astro dev start
```

This starts the local Airflow environment using Docker containers.

### Step 4: Access the Airflow UI

Open the following address in your browser:

```text
http://localhost:8080
```

Log in using the credentials configured for your local Airflow environment.

### Step 5: Configure Airflow Connections

Create the following connections through the Airflow UI:

- `open_meteo_api`
- `postgres_default`

Use the connection details described in the Configuration section.

### Step 6: Execute the DAG

Locate `weather_etl_pipeline` in the Airflow interface.

Enable the DAG and trigger it manually to execute the ETL workflow.

### Step 7: Verify the Database Records

Connect to PostgreSQL and execute:

```sql
SELECT *
FROM weather_data
ORDER BY timestamp DESC;
```

This displays the weather records inserted by the pipeline.

## Key Features

- Automated API-based weather data extraction.
- Modular ETL architecture using Apache Airflow.
- Task dependency management using the TaskFlow API.
- Automatic inter-task communication through XCom.
- PostgreSQL integration for structured data storage.
- Automated destination table creation.
- Containerized Airflow environment using Docker.
- Daily scheduled pipeline execution.

## Learning Outcomes

Through this project, I gained practical experience in:

- Building API-driven ETL pipelines.
- Working with Apache Airflow DAGs and TaskFlow API.
- Understanding XCom and inter-task communication.
- Integrating external APIs with relational databases.
- Using Airflow Hooks for HTTP and PostgreSQL connections.
- Managing workflow execution through Docker.
- Scheduling and monitoring automated data pipelines.

## Future Improvements

Potential enhancements for the pipeline include:

- Implementing automatic task retries and advanced error handling.
- Adding data quality validation checks.
- Preventing duplicate records through idempotent loading.
- Implementing failure notifications and monitoring.
- Supporting multiple geographical locations.
- Integrating cloud storage and cloud-based data processing services.

## Author

**Patnam Bal Pranadh**

- GitHub: https://github.com/Pranadh48
- Project: https://github.com/Pranadh48/ETL_Pipeline
