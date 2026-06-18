# Customer360

A data engineering project built on Databricks implementing the Medallion Architecture (Bronze → Silver → Gold) for a unified customer view.

## Architecture

```
Bronze  →  Silver  →  Gold
(Raw)      (Cleansed)   (Aggregated/Business)
```

## Project Structure

```
Customer360/
├── notebooks/              # Databricks notebooks by layer
│   ├── bronze/             # Raw ingestion notebooks
│   ├── silver/             # Cleansing & standardization notebooks
│   └── gold/               # Aggregation & business logic notebooks
├── src/                    # Reusable Python source modules
│   ├── ingestion/          # Data ingestion utilities
│   ├── transformation/     # Transformation logic
│   └── utils/              # Shared helpers (logging, config, schema)
├── config/                 # Environment & pipeline configs
├── data/
│   ├── schemas/            # JSON/DDL schema definitions
│   └── sample/             # Sample data for local testing
├── tests/
│   ├── unit/               # Unit tests
│   └── integration/        # Integration tests
├── docs/                   # Project documentation
└── .github/workflows/      # CI/CD pipelines
```

## Setup

1. Configure your Databricks workspace credentials in `config/databricks.yml`
2. Install dependencies: `pip install -r requirements.txt`
3. Run tests: `pytest tests/`

## Layers

| Layer  | Description | Format |
|--------|-------------|--------|
| Bronze | Raw data as-is from source systems | Delta (append-only) |
| Silver | Cleansed, deduplicated, typed | Delta |
| Gold   | Business-level aggregations, Customer360 view | Delta |
