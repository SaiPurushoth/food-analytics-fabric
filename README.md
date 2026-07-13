# Food Analytics Platform in Microsoft Fabric

A hands-on Microsoft Fabric data engineering project that demonstrates how to build, validate, version, and promote a Lakehouse pipeline from **DEV to PROD** using **Fabric Lakehouse, Notebooks, Data Pipelines, Git integration, Deployment Pipelines, and Data Quality checks**.

---

## Project Overview

This project uses a simple food-order analytics use case to demonstrate a production-style data engineering workflow in Microsoft Fabric.

The goal is not only to build a Bronze → Silver → Gold pipeline, but also to understand how Fabric projects can be managed using proper engineering practices such as:

- Workspace separation
- Git-based version control
- Feature branch development
- DEV to PROD deployment
- Data quality validation
- Release checklist before production deployment

---

## Architecture

```text
01-FOOD-SOURCE
└── LH_FOOD_SOURCE
    └── Files/incoming
        ├── customers
        ├── restaurants
        ├── food_items
        └── orders

        ↓ OneLake Shortcut

02-FOOD-DEV
├── LH_FOOD_DEV
├── Notebooks
├── PL_FOOD_DAILY
└── Git Integration with main branch

        ↓ Fabric Deployment Pipeline

03-FOOD-PROD
├── LH_FOOD_PROD
├── Notebooks
└── PL_FOOD_DAILY
```

---

## Workspace Design

### `01-FOOD-SOURCE`

This workspace stores the original source files.

It acts as the landing/source layer and is intentionally kept separate from the development and production workspaces.

### `02-FOOD-DEV`

This is the main development workspace.

It contains:

- Lakehouse
- Notebooks
- Data Pipeline
- Git integration
- Development tables

### `03-FOOD-PROD`

This is the production workspace.

It receives promoted Fabric items from the DEV workspace using a Fabric Deployment Pipeline.

---

## Data Flow

The pipeline follows a medallion-style architecture:

```text
Source Files → Bronze → Silver → Gold → Data Quality
```

---

## Source Data

The project uses four source files:

```text
customers.csv
restaurants.csv
food_items.csv
orders.csv
```

These files are stored in:

```text
LH_FOOD_SOURCE/Files/incoming
```

DEV and PROD access the source files through OneLake shortcuts.

---

## Bronze Layer

The Bronze layer stores raw data with ingestion metadata.

### Tables

```text
bronze_customers
bronze_restaurants
bronze_food_items
bronze_orders
```

### Metadata Columns

```text
_ingested_at
_source_file
_load_date
```

The Bronze layer keeps the data close to the source while adding traceability.

---

## Silver Layer

The Silver layer applies data cleaning, validation, deduplication, and referential integrity checks.

### Tables

```text
silver_customers
silver_restaurants
silver_food_items
silver_orders
rejected_orders
```

### Validation Examples

The `silver_orders` notebook validates rules such as:

```text
order_id should not be null
customer_id should be valid
restaurant_id should be valid
food_item_id should be valid
quantity should be greater than zero
order_amount should not be negative
order_status should be valid
```

Invalid records are written to:

```text
rejected_orders
```

This makes data issues visible and traceable instead of silently dropping bad records.

---

## Gold Layer

The Gold layer contains business-ready analytical tables.

### Tables

```text
gold_daily_sales
gold_restaurant_performance
gold_customer_summary
gold_discount_analysis
gold_city_sales
```

### Business Questions Answered

The Gold layer helps answer questions such as:

- What is the daily sales trend?
- Which restaurants are performing well?
- Which customers are high value?
- How much discount is being applied?
- How do sales vary by customer city and restaurant city?

---

## Notebooks

| Notebook | Purpose |
|---|---|
| `NB_01_BRONZE_LOAD` | Loads CSV files into Bronze Delta tables |
| `NB_02_SILVER_CUSTOMERS` | Cleans and deduplicates customer data |
| `NB_03_SILVER_RESTAURANTS` | Cleans and validates restaurant data |
| `NB_04_SILVER_FOOD_ITEMS` | Cleans food item data and validates restaurant references |
| `NB_05_SILVER_ORDERS` | Validates orders and separates rejected records |
| `NB_06_GOLD_DAILY_SALES` | Creates daily sales summary |
| `NB_07_GOLD_RESTAURANT_PERFORMANCE` | Creates restaurant performance metrics |
| `NB_08_GOLD_CUSTOMER_SUMMARY` | Creates customer-level summary |
| `NB_09_GOLD_DISCOUNT_ANALYSIS` | Creates discount analysis metrics |
| `NB_10_GOLD_CITY_SALES` | Creates city-level sales analysis |
| `NB_90_DATA_QUALITY` | Runs final data quality and reconciliation checks |

---

## Pipeline

The main Fabric Data Pipeline is:

```text
PL_FOOD_DAILY
```

### Pipeline Flow

```text
NB_01_BRONZE_LOAD
        ↓
NB_02_SILVER_CUSTOMERS
NB_03_SILVER_RESTAURANTS
        ↓
NB_04_SILVER_FOOD_ITEMS
        ↓
NB_05_SILVER_ORDERS
        ↓
Gold Notebooks
        ↓
NB_90_DATA_QUALITY
```

The Gold notebooks run after `silver_orders` is created.

The Data Quality notebook runs at the end after all Gold tables are created.

---

## Data Quality Checks

The project includes a dedicated Data Quality notebook:

```text
NB_90_DATA_QUALITY
```

### Checks Included

- Duplicate order check
- Null customer check
- Bronze, Silver, and rejected record reconciliation
- Negative sales validation
- Silver to Gold sales reconciliation
- City sales reconciliation

The pipeline should be considered successful only if the Data Quality notebook passes.

---

## Git Integration

The DEV workspace is connected to the Git `main` branch.

```text
Git main
   ↕
02-FOOD-DEV
```

Git is used to version supported Fabric item definitions such as:

- Notebooks
- Pipelines
- Lakehouse metadata
- Supported Fabric workspace items

---

## Deployment Pipeline

A Fabric Deployment Pipeline is used to promote changes from DEV to PROD.

```text
02-FOOD-DEV
     ↓
03-FOOD-PROD
```

### Deployment Pipeline

```text
FOOD-DEPLOYMENT-PIPELINE
```

### Stages

```text
Development → Production
```

### Workspace Mapping

```text
Development → 02-FOOD-DEV
Production  → 03-FOOD-PROD
```

---

## Important Learning

Git and Deployment Pipelines manage Fabric item definitions.

They do not automatically move or version Lakehouse data.

The right mental model is:

```text
Code and Fabric items → Git + Deployment Pipeline

Data                  → Lakehouse ingestion and processing
```

In this project, DEV and PROD use the same logical source through OneLake shortcuts, but each environment writes its own Lakehouse tables.

---

## Recommended Development Workflow

```text
Create feature branch
        ↓
Develop notebook or pipeline changes
        ↓
Test changes
        ↓
Commit changes
        ↓
Raise Pull Request
        ↓
Merge to main
        ↓
Sync DEV workspace from main
        ↓
Run DEV pipeline
        ↓
Validate Data Quality checks
        ↓
Deploy DEV to PROD
        ↓
Run PROD pipeline
        ↓
Validate PROD tables
```

---

## Release Checklist Before PROD Deployment

Before deploying to PROD, use this checklist:

```text
1. Pull Request is merged to main
2. DEV workspace is connected to main
3. DEV Source control status is Synced
4. No uncommitted workspace changes
5. PL_FOOD_DAILY succeeded in DEV
6. Data Quality notebook passed in DEV
7. Deployment comparison is reviewed
8. Deploy DEV → PROD
9. Run PL_FOOD_DAILY in PROD
10. Validate PROD Gold tables
```

Key rule:

```text
Deploy to PROD only when DEV is synced with main and the DEV pipeline has succeeded.
```

---

## Repository Structure

Suggested repository structure:

```text
food-analytics-fabric/
│
├── notebooks/
│   ├── NB_01_BRONZE_LOAD.ipynb
│   ├── NB_02_SILVER_CUSTOMERS.ipynb
│   ├── NB_03_SILVER_RESTAURANTS.ipynb
│   ├── NB_04_SILVER_FOOD_ITEMS.ipynb
│   ├── NB_05_SILVER_ORDERS.ipynb
│   ├── NB_06_GOLD_DAILY_SALES.ipynb
│   ├── NB_07_GOLD_RESTAURANT_PERFORMANCE.ipynb
│   ├── NB_08_GOLD_CUSTOMER_SUMMARY.ipynb
│   ├── NB_09_GOLD_DISCOUNT_ANALYSIS.ipynb
│   ├── NB_10_GOLD_CITY_SALES.ipynb
│   └── NB_90_DATA_QUALITY.ipynb
│
├── pipelines/
│   └── PL_FOOD_DAILY
│
├── sample-data/
│   ├── customers.csv
│   ├── restaurants.csv
│   ├── food_items.csv
│   └── orders.csv
│
├── docs/
│   └── images/
│
└── README.md
```

---

## Tech Stack

- Microsoft Fabric
- Fabric Lakehouse
- OneLake Shortcuts
- Fabric Notebooks
- PySpark
- Delta Tables
- Fabric Data Pipelines
- Git Integration
- Fabric Deployment Pipelines

---

## Key Takeaways

This project helped me understand how Microsoft Fabric can support a production-style data engineering workflow.

Main learnings:

- Fabric notebooks and pipelines can be versioned using Git integration.
- Deployment Pipelines help promote Fabric items from DEV to PROD.
- Lakehouse data should be managed separately from code.
- Data Quality checks should act as a release gate.
- DEV should be synced with `main` before production deployment.
- A deployment pipeline is not a replacement for release discipline.

---

## Blog

A detailed write-up for this project is available here:

```text
https://medium.com/@gsaipurushoth7/a-data-engineers-guide-to-dev-to-prod-in-microsoft-fabric-01d073287adc
```

---

## Author

**Sai Purushoth**

GitHub: [SaiPurushoth](https://github.com/SaiPurushoth)

---

## Project Status

This is a learning-focused project built to understand Microsoft Fabric CI/CD, Lakehouse engineering, and DEV-to-PROD deployment workflows.
