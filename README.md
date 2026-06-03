# Amazon Books ETL Pipeline

This project implements an automated Extract, Transform, Load (ETL) pipeline that scrapes book details from Amazon, cleans and processes the data, and loads it into a PostgreSQL database, orchestrated by Apache Airflow.

## Project Structure

*   [dags/app.py](file:///c:/Developer/Codebase/ETL/books-ETL/dags/app.py) - Defines the Apache Airflow DAG (`fetch_and_store_amazon_books`) and task logic.
*   [docker-compose.yaml](file:///c:/Developer/Codebase/ETL/books-ETL/docker-compose.yaml) - Multi-container environment definition (Airflow 3, PostgreSQL, Redis, Celery, pgAdmin).

## Technical Architecture

```mermaid
graph TD
    A[Amazon Scraper] -->|get_amazon_data_books| B(Pandas DataFrame)
    B -->|XCom Push/Pull| C[insert_book_data_into_postgres]
    C -->|PostgresHook| D[(PostgreSQL Table: books)]
```

The pipeline consists of three sequential tasks:
1.  **`fetch_book_data`**: Invokes the [get_amazon_data_books](file:///c:/Developer/Codebase/ETL/books-ETL/dags/app.py#L29) function to scrape search results for "Data Engineering" books on Amazon. A built-in fallback automatically loads mock book data if the scraper gets rate-limited or blocked by bot detection.
2.  **`create_table`**: Executes a SQL query via the [SQLExecuteQueryOperator](file:///c:/Developer/Codebase/ETL/books-ETL/dags/app.py#L15) to ensure the target `books` table exists in PostgreSQL.
3.  **`insert_book_data`**: Runs the [insert_book_data_into_postgres](file:///c:/Developer/Codebase/ETL/books-ETL/dags/app.py#L161) function which reads XCom payload and loads the record batch into the database using a `PostgresHook`.

## Setup & Execution

### 1. Prerequisites
- Docker & Docker Compose
- `uv` (recommended for local Python dependency management)

### 2. Environment Initialization
Run the initialization hook to prepare volumes, set permissions, and migrate the Airflow metadata database:
```bash
docker compose up airflow-init
```

### 3. Start the Orchestrator & Services
Start all containers in detached mode:
```bash
docker compose up -d
```
Accessible service endpoints:
- **Airflow Web UI**: `http://localhost:8080` (Credentials: `username: airflow`, `password: airflow`)
- **pgAdmin**: `http://localhost:5050` (Credentials: `email: admin@admin.com`, `password: root`)

### 4. Database Setup & Connection Configuration
1.  Access **pgAdmin** and create a server connection to PostgreSQL (`host: postgres`, `port: 5432`, `user: airflow`, `password: airflow`). Create a new database named `amazon_books`.
2.  Access the **Airflow Web UI** and navigate to **Admin > Connections**.
3.  Add a Postgres connection with the Connection ID `books_connection`:
    - **Connection Type**: `Postgres`
    - **Host**: `postgres`
    - **Database**: `amazon_books`
    - **Login**: `airflow`
    - **Password**: `airflow`
    - **Port**: `5432`

### 5. Running the Pipeline
Enable the `fetch_and_store_amazon_books` DAG toggle in the Airflow dashboard and trigger the pipeline.

## Pipeline Verification

### Airflow DAG Execution
Once triggered, the tasks in the DAG should execute successfully. The task dependency order is: `fetch_book_data` ➔ `create_table` ➔ `insert_book_data`.

![Airflow DAG Execution Status](static/DAG-airflow.png)

### Database Verification
You can verify the successfully loaded book records via pgAdmin by querying the `books` table:

![PostgreSQL books Table in pgAdmin](static/book-table-pgadmin.png)
