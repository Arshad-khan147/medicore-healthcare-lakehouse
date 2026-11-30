# medicore-healthcare-lakehouse
# MediCore Healthcare Claims & Revenue Lakehouse

### An Enterprise-Style Healthcare Data Engineering Project Using Databricks, PySpark, Delta Lake and Lakehouse Architecture


## 1. Project Overview

MediCore Healthcare Claims & Revenue Lakehouse is an end-to-end data engineering portfolio project designed to demonstrate how healthcare organizations can centralize, process, validate and analyze healthcare claims data using a modern Lakehouse architecture.

Healthcare organizations typically manage information across multiple operational systems, including:

- Hospital Management Systems
- Patient Registration Systems
- Insurance Management Systems
- Claims Processing Systems
- Payment Processing Systems

When this information remains distributed across different systems, organizations face challenges with data consistency, reporting accuracy, operational visibility and business decision-making.

MediCore addresses this problem by implementing a centralized analytical data platform using the Medallion Architecture.

The solution processes synthetic healthcare datasets through Bronze, Silver and Gold layers and produces business-ready analytical datasets for healthcare performance reporting.

**Primary objective:** Build a scalable, maintainable and analytics-ready healthcare Lakehouse that demonstrates modern data engineering practices.

## 2. Business Problem

Consider a healthcare organization operating multiple hospitals and working with several insurance providers.

Management wants answers to important business questions:

1. How many healthcare claims are submitted across all hospitals?
2. What is the total value of submitted claims?
3. How many claims are approved, rejected or pending?
4. Which hospitals process the highest number of claims?
5. Which insurance providers have higher rejection percentages?
6. How does claim processing performance change month by month?
7. How can the organization maintain historical patient information?
8. How can newly arriving claims be processed without reprocessing the entire dataset?

Without a centralized data platform, these questions can require complex manual reporting and data reconciliation.

MediCore demonstrates how these challenges can be addressed through an automated Lakehouse processing architecture.

## 3. Solution Architecture

The project follows the Medallion Architecture.

```mermaid
flowchart TD
    A[Healthcare Source Systems] --> B[Source Data Generation]
    B --> C[Databricks Unity Catalog Volume]
    C --> D[Bronze Layer]
    D --> E[Silver Layer]
    E --> F[Gold Layer]
    F --> G[Databricks SQL Analytics]
    G --> H[Executive Dashboard]

    D --> I[Incremental Ingestion]
    I --> D

    D --> J[CDC Processing]
    J --> K[Delta MERGE and SCD]

    E --> L[Data Quality Framework]
    L --> M[Quarantine Records]

    N[Lakeflow Jobs] --> D
    N --> E
    N --> F
    N --> O[Pipeline Audit and Monitoring]
```

### Architecture Layers

| Layer | Responsibility | Implementation |
|---|---|---|
| Source | Generate healthcare operational datasets | Synthetic Python datasets |
| Bronze | Preserve ingested source records | Delta Lake tables |
| Silver | Validate, standardize and clean data | PySpark and Delta Lake |
| Gold | Create analytical models and business KPIs | Star schema and SQL |
| Analytics | Business reporting and visualization | Databricks AI/BI Dashboards |

## 4. Technology Stack

| Technology | Purpose |
|---|---|
| Python | Data generation and pipeline development |
| PySpark | Distributed data processing |
| Apache Spark | Large-scale data transformation |
| Databricks | Lakehouse development platform |
| Delta Lake | ACID transactions and reliable data storage |
| Unity Catalog | Data organization and governance |
| Auto Loader | Incremental file ingestion |
| Delta MERGE | Insert and update processing |
| SCD Type 1 | Maintain latest dimension values |
| SCD Type 2 | Preserve historical dimension versions |
| Spark SQL | Data transformations and analytics |
| Lakeflow Jobs | Pipeline orchestration |
| Databricks SQL | Analytical queries |
| AI/BI Dashboards | Business performance visualization |
| Git and GitHub | Source control and project management |

## 5. Source Datasets

The project uses synthetic healthcare datasets generated through Python.

| Dataset | Description | Initial Records |
|---|---|---:|
| Patients | Patient demographic information | 500 |
| Hospitals | Hospital master information | 10 |
| Insurance Providers | Insurance company master information | 5 |
| Claims | Healthcare claim transactions | 3,033 |
| Payments | Healthcare payment transactions | 1,900 |
| **Total** | | **5,448** |

The claims dataset deliberately contains duplicate and invalid records to demonstrate data quality validation and quarantine processing.

An additional 500 claims were generated to demonstrate incremental ingestion.

**Data privacy:** All project records are synthetic and do not contain actual patient information.

## 6. Bronze Layer – Raw Data Ingestion

The Bronze layer stores source data in Delta format while preserving the original source attributes.

### Implementation

- Read CSV source datasets from Unity Catalog Volumes.
- Defined explicit PySpark schemas.
- Implemented reusable ingestion functions.
- Added ingestion metadata.
- Stored source datasets as Bronze Delta tables.
- Created ingestion audit records.
- Validated source and target record counts.

### Bronze Tables

```text
bronze_patients
bronze_hospitals
bronze_insurance_providers
bronze_claims
bronze_payments
bronze_ingestion_audit
```

### Metadata Columns

- ingestion_timestamp
- source_file_name
- source_system
- batch_id

### Incremental Ingestion with Auto Loader

Implemented Databricks Auto Loader using the `cloudFiles` format.

Key concepts demonstrated:

- Schema tracking
- Checkpoint management
- Incremental file discovery
- AvailableNow trigger
- Append-based ingestion
- Retry and replay testing

The pipeline processes newly arriving claim files without requiring a complete initial Bronze reload.

## 7. Silver Layer – Data Transformation and Quality

The Silver layer transforms raw Bronze records into validated and standardized datasets.

### Data Quality Framework

Implemented validation rules for:

- Null claim identifiers
- Missing patient identifiers
- Invalid claim amounts
- Missing hospital references
- Missing insurance provider references
- Invalid patient references
- Unsupported claim statuses
- Missing claim dates
- Invalid service and claim date relationships
- Duplicate claim identifiers

### Data Quality Processing

```text
Bronze Claims
      |
      v
Data Validation
      |
      +-------------------+
      |                   |
      v                   v
Valid Records       Invalid Records
      |                   |
      v                   v
Silver Claims       Quarantine Claims
```

### Expected Initial Results

| Metric | Records |
|---|---:|
| Bronze claims | 3,533 |
| Valid Silver claims | 3,500 |
| Quarantined records | 33 |
| Duplicate claim records | 30 |
| Deliberately invalid records | 3 |

The processing framework also maintains data quality metrics and performs source-to-target reconciliation.

### Slowly Changing Dimensions

Implemented both SCD approaches using Delta Lake MERGE operations.

**SCD Type 1**

- Updates existing records.
- Maintains the latest available information.
- Demonstrates insert, update and delete processing.

**SCD Type 2**

- Maintains historical versions of records.
- Uses effective start and end timestamps.
- Maintains current-record indicators.
- Preserves previous dimension versions.

The project also includes a separate CDC lab demonstrating sequence-based event processing and replay-safe MERGE operations.

## 8. Gold Layer – Dimensional Modelling

The Gold layer provides business-ready analytical datasets.

Implemented a Star Schema consisting of fact and dimension tables.

### Dimension Tables

```text
dim_patient
dim_hospital
dim_insurance_provider
dim_date
```

### Fact Table

```text
fact_claims
```

The fact table represents healthcare claim transactions and connects them to the corresponding dimension records.

### Fact Table Measures

- Claim amount
- Claim count
- Approved claim indicator
- Rejected claim indicator
- Pending claim indicator

### Gold Business Aggregations

```text
gold_hospital_performance
gold_insurer_performance
gold_monthly_claims
gold_claims_kpi
```

These datasets provide business-level metrics for healthcare management reporting.

## 9. Incremental Processing and Delta MERGE

The project includes isolated labs demonstrating incremental processing techniques.

### Incremental Silver MERGE

- Identifies a specific incoming Bronze batch.
- Deduplicates records.
- Performs data quality checks.
- Applies Delta MERGE operations.
- Inserts new claims and updates existing claims.
- Validates duplicate prevention and replay behavior.

### Advanced CDC Processing

Demonstrates:

- Insert events
- Update events
- Delete events
- Event sequence numbers
- Event deduplication
- Sequence-aware Delta MERGE
- Replay validation

### Incremental Gold Processing

Demonstrates how affected hospital-level aggregates can be recalculated and merged into a Gold analytical table rather than rebuilding every aggregate.

The incremental labs use isolated demonstration tables to protect the main project tables.

## 10. Pipeline Orchestration – Lakeflow Jobs

Implemented a multi-task Lakeflow Job to orchestrate the data processing workflow.

### Pipeline Workflow

```mermaid
flowchart TD
    A[Pipeline Start] --> B[Bronze Initial Load]
    B --> C[Incremental Ingestion]
    C --> D[CDC Processing]
    D --> E[Silver Quality Runner]
    E --> F[Gold Dimensional Modelling]
    F --> G[Gold Business Analytics]
    G --> H[Pipeline Completion]
```

### Orchestration Features

- Sequential task dependencies
- Notebook-based execution
- Pipeline run identifiers
- Task execution audit events
- Success and failure logging
- Execution monitoring

The project includes dedicated pipeline control and Silver quality runner notebooks to demonstrate reusable orchestration and audit patterns.

## 11. Pipeline Monitoring and Audit

The project demonstrates centralized pipeline execution tracking.

### Pipeline Run Audit

Tracks:

- Pipeline run ID
- Pipeline name
- Pipeline status
- Start time
- End time

### Task Audit

Tracks:

- Pipeline run ID
- Task key
- Notebook name
- Task status
- Event timestamp
- Records processed
- Error message

This approach helps identify which pipeline tasks executed successfully and which tasks require investigation.

## 12. Healthcare Analytics Dashboard

Created a Databricks AI/BI Dashboard named:

**Healthcare Claims Performance**

The dashboard provides management-level visibility into healthcare claims performance.

### Executive KPI Cards

| KPI | Description |
|---|---|
| Total Claims | Total processed claims |
| Total Claim Value | Aggregate claim amount |
| Approved Claims | Number of approved claims |
| Rejected Claims | Number of rejected claims |
| Pending Claims | Number of pending claims |
| Submitted Claims | Number of submitted claims |

### Hospital Performance

A horizontal bar chart compares claim volumes across the ten hospitals.

### Insurance Provider Performance

A comparison chart displays insurance provider claim performance and rejection percentages.

### Monthly Claims Trend

A line chart compares:

- Total claims
- Approved claims
- Rejected claims

This provides visibility into monthly claim volume and outcomes.

## 13. Repository Structure

```text
medicore-healthcare-lakehouse/
│
├── README.md
├── LICENSE
├── .gitignore
│
└── notebooks/
    └── medicore-healthcare-lakehouse/
        │
        ├── 00_environment_setup
        ├── 01_source_data_generation
        ├── 02_bronze_ingestion
        ├── 03_incremental_ingestion
        ├── 04_cdc_merge_scd
        ├── 05_silver_data_quality
        ├── 05_silver_quality_runner
        ├── 06_gold_dimensional_modelling
        ├── 07_gold_business_analytics
        ├── 08_pipeline_control
        ├── 09_incremental_silver_merge
        ├── 10_advanced_cdc_merge
        ├── 11_incremental_silver_gold
        ├── 12_centralized_pipeline_monitoring
        └── 13_scd2_historical_dimension_lookup
```

*Notebook names reflect the project workspace organization. Additional SQL scripts, diagrams and screenshots can be added as the repository documentation evolves.*

## 14. Engineering Concepts Demonstrated

This project demonstrates practical understanding of:

- Medallion Lakehouse Architecture
- Distributed data processing with PySpark
- Explicit schema definition
- Delta Lake ACID transactions
- Unity Catalog organization
- Batch and incremental ingestion
- Auto Loader checkpoints and schema tracking
- Change Data Capture concepts
- Delta MERGE operations
- SCD Type 1 and Type 2
- Data quality validation
- Data quarantine and reconciliation
- Star Schema dimensional modelling
- Surrogate keys and fact tables
- Business KPI aggregation
- Lakeflow Jobs orchestration
- Pipeline auditing and monitoring
- Git-based version control

## 15. Execution Environment and Project Scope

This project was developed using **Databricks Free Edition**.

The implementation uses synthetic data and demonstrates enterprise-inspired engineering patterns in a learning and portfolio environment.

Important scope considerations:

- The project is not a live healthcare production deployment.
- Azure Data Factory, ADLS Gen2 and Azure Databricks integrations have not been implemented as part of this Free Edition project.
- Enterprise CDC connectors and production-grade security integrations are outside the current implementation.
- Some incremental processing and CDC workflows are isolated demonstration notebooks rather than production-connected source-system integrations.
- The primary Gold processing workflow uses full-refresh patterns, while incremental MERGE techniques are demonstrated separately.

These distinctions are important when evaluating the implementation and its production-readiness.

## 16. Future Enhancements

Potential future improvements include:

- Integrating Azure Data Lake Storage Gen2.
- Implementing Azure Data Factory orchestration.
- Deploying the solution on Azure Databricks.
- Implementing production-grade CDC from relational databases.
- Adding automated data quality monitoring and alerting.
- Implementing persistent surrogate key management.
- Adding effective-date joins for historical SCD Type 2 reporting.
- Implementing automated CI/CD using GitHub Actions or Azure DevOps.
- Adding automated unit and integration testing.
- Implementing secure, role-based data access.

## 17. Business Value

MediCore demonstrates how a centralized Lakehouse can help healthcare organizations:

- Consolidate distributed operational datasets.
- Improve data quality and consistency.
- Track healthcare claim performance.
- Monitor hospital and insurer performance.
- Analyze claim trends over time.
- Preserve historical changes.
- Reduce repeated full-data processing through incremental patterns.
- Deliver analytics-ready datasets for business reporting.

## 18. Author

**Arshad Khan**

Data Engineering | Python | SQL | PySpark | Databricks | Delta Lake

Interested in building scalable data pipelines, Lakehouse architectures and modern cloud data engineering solutions.

---

### Project Disclaimer

MediCore Healthcare Claims & Revenue Lakehouse is an educational portfolio project built with synthetic data. It is intended to demonstrate data engineering architecture, processing patterns and analytical capabilities. It is not a certified healthcare platform or a production healthcare data system.

