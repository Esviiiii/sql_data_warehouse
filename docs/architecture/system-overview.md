# Airline Data Warehouse – System Overview

## 1. Project Overview

### 1.1 Project Purpose

The Airline Data Warehouse project aims to develop a centralized data warehouse that consolidates airline-related operational and sales data from multiple data sources.

The system uses a Medallion Architecture consisting of Bronze, Silver, and Gold layers to organize the ingestion, cleaning, validation, transformation, and preparation of data for business intelligence and analytical reporting.

The project also incorporates Kafka-based airport status messages to support the integration of incoming event data.

### 1.2 Business Problem

Airline-related information is distributed across multiple datasets and data sources. Without a centralized data management approach, consolidating, validating, and analyzing these records can become difficult.

Differences in data formats, inconsistent values, duplicate records, and data quality issues may affect the reliability of reports and analytical results.

The project addresses these challenges by establishing a structured data warehouse with defined data processing, validation, and auditing procedures.

### 1.3 Project Objectives

The project aims to:

1. Consolidate airline-related operational and sales datasets into a centralized data warehouse.
2. Implement a Medallion Architecture using Bronze, Silver, and Gold layers.
3. Establish consistent data cleaning, validation, and transformation procedures.
4. Integrate Kafka airport status messages into the data warehouse.
5. Implement audit logging and administrative change management.
6. Develop dimensional models that support business intelligence and analytical reporting.
7. Provide reliable, structured data for visualization and decision-making.

### 1.4 Intended Users

The intended users of the Airline Data Warehouse include:

- **Data Engineers:** Manage data ingestion, transformation, validation, and pipeline execution.
- **Database Administrators:** Manage database structures, access permissions, and data integrity.
- **Business Analysts:** Analyze operational and sales information and develop business insights.
- **Management and Decision-Makers:** Use dashboards and reports to monitor performance and support decisions.

## 2. System Architecture

### 2.1 Overall Architecture

The Airline Data Warehouse follows a centralized data warehouse architecture based on the Medallion Architecture. It uses PostgreSQL through Supabase as its primary database platform.

The system receives data from CSV datasets and Kafka airport status messages. Data is organized into Bronze, Silver, and Gold layers to support structured data processing and analytical reporting.

The architecture also incorporates an audit and change management mechanism to monitor pipeline executions and maintain traceability of administrative changes.

The overall data flow is:

1. Source datasets provide the initial airline-related information.
2. Data is ingested into the Bronze layer.
3. Data is cleaned, validated, and standardized in the Silver layer.
4. Processed data is prepared for dimensional modeling in the Gold layer.
5. Gold-layer data is intended to support Power BI dashboards and analytical reporting.

### 2.2 Technology Stack

| Technology | Purpose |
|---|---|
| Supabase | Hosted database platform |
| PostgreSQL | Relational database engine |
| SQL and PL/pgSQL | Data transformation, validation, functions, and procedures |
| Apache Kafka / Confluent | Event streaming and airport status message delivery |
| GitHub | Source control, SQL script management, and technical documentation |
| Power BI | Planned business intelligence and data visualization platform |

### 2.3 Component Responsibilities

**Supabase and PostgreSQL**

Serve as the primary database environment for storing source data, transformed records, audit logs, and analytical datasets.

**Bronze Layer**

Stores the original source records and incoming raw data.

**Silver Layer**

Handles data cleaning, validation, standardization, duplicate detection, and controlled record updates.

**Gold Layer**

Will contain business-ready dimensional models designed to support reporting and analytical queries.

**Kafka / Confluent**

Provides the event-streaming mechanism for airport status messages. Its integration with the database ingestion process is subject to implementation and testing.

**Audit and Change Management**

Maintains pipeline execution records and supports administrative airline change requests, including approval and rejection procedures.

**GitHub**

Maintains project documentation, SQL scripts, test resources, and version history.

**Power BI**

Will connect to prepared analytical datasets to provide dashboards, visualizations, and business insights.

### 2.4 Data Flow Between Components

The system follows this general processing flow:

1. **Data Sources:** CSV datasets and Kafka airport status messages serve as the system's data inputs.
2. **Data Ingestion:** Source records are loaded into the database's Bronze layer.
3. **Data Processing:** SQL and PL/pgSQL processes clean, validate, and standardize records.
4. **Data Storage:** Validated records are maintained in the Silver layer, with audit records tracking relevant operations.
5. **Analytical Preparation:** Processed data will be organized into dimensional models in the Gold layer.
6. **Reporting:** Power BI will use the prepared datasets for reporting and visualization.

### 2.5 Architecture Implementation Status

| Component | Status |
|---|---|
| Supabase PostgreSQL environment | Implemented |
| Bronze, Silver, and Gold schemas | Created |
| Bronze source tables | Implemented |
| Silver Airlines cleaning | Implemented and validated |
| Audit schema and pipeline logs | Implemented |
| Airline change approval workflow | Implemented and tested |
| Automated Airlines UPSERT pipeline | Under development |
| Approved override mechanism | Planned |
| Kafka-to-database integration | Planned |
| Gold dimensional models | Pending |
| Power BI integration | Pending |

## 3. Data Sources
- Airlines
- Airports
- Flights
- Passengers
- Corporate Sales
- Travel Agency Sales
- Kafka airport status messages

## 4. Medallion Architecture

### Bronze Layer
Original source data and raw incoming records.

### Silver Layer
Cleaned, validated, standardized, and integrated records.

### Gold Layer
Dimensional models and business-ready data for reporting and analytics.

## 5. Data Ingestion
- CSV ingestion
- Kafka message ingestion
- Batch and incremental loading strategies

## 6. Data Transformation
- Data cleaning rules
- Validation rules
- Duplicate handling
- UPSERT strategy
- Rejected-record handling
- Approved manual changes

## 7. Audit and Change Management
- Pipeline execution logs
- Administrative change requests
- Approval and rejection workflow
- Approved override management
- Data traceability

## 8. Reporting and Analytics
- Dimensional model
- Business KPIs
- Power BI integration
- Intended dashboards

## 9. Security and Access Control
- Database roles
- Permissions
- Administrative responsibilities
- Data protection

## 10. Testing and Data Quality
- Validation procedures
- Reconciliation
- Pipeline testing
- Error handling

## 11. Deployment and Maintenance
- SQL script organization
- GitHub version control
- Pipeline execution procedures
- Backup and recovery

## 12. Current Implementation Status
- Completed components
- Components under development
- Pending components
