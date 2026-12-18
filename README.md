# Chicago Crimes Data Engineering Pipeline

An end-to-end data engineering project that migrates approximately 8.7 million Chicago crime records from Microsoft SQL Server running on a Windows laptop to PostgreSQL running on a MacBook, using Apache SeaTunnel for data integration and Apache Airflow for workflow orchestration.

## About Apache SeaTunnel

[Apache SeaTunnel](https://seatunnel.apache.org/) is an open-source data integration tool designed to move and synchronize data between different systems. It supports multiple data sources and destinations, making it suitable for building efficient and scalable data integration pipelines.

In this project, SeaTunnel handles data transfer between SQL Server and PostgreSQL, while Airflow orchestrates and manages the migration workflow.

## Project Architecture

```text
Microsoft SQL Server
        |
        | JDBC
        v
  Apache SeaTunnel
        |
        | JDBC
        v
PostgreSQL Staging
        |
        | Data Validation
        v
PostgreSQL Final Table
        |
        v
    Power BI
    (Next Phase)
```

Apache Airflow orchestrates the entire workflow and communicates with SeaTunnel through its REST API.

## Technology Stack

- **Apache Airflow 3.0.0** – Workflow orchestration.
- **Apache SeaTunnel 3.1.0** – Data integration and migration.
- **Microsoft SQL Server** – Source database.
- **PostgreSQL 16** – Target database.
- **Docker Compose** – Container orchestration.
- **Python** – Pipeline logic and REST API integration.
- **SQL** – Data extraction, validation, and publishing.


## Project Structure

```text
chicago-crimes/
├── dags/
├── sql/
├── seatunnel/
│   └── jobs/
├── config/
├── plugins/
├── scripts/
├── data/
├── docker-compose.yaml
├── requirements.txt
├── .env.example
├── .gitignore
└── README.md
```

## Migration Results

The initial migration was successfully completed and validated.

| Metric | Result |
|---|---:|
| Total records migrated | 8,699,953 |
| SQL Server records | 8,699,953 |
| PostgreSQL records | 8,699,953 |
| Minimum ID | 634 |
| Maximum ID | 14,419,413 |
# flowbridge
