# Airline Data Warehouse – System Overview

## 1. Project Overview

### 1.1 Project Purpose

The Airline Data Warehouse project aims to develop a centralized data warehouse that consolidates airline-related data from multiple sources into a structured and reliable environment for reporting, analysis, and decision-making.

The system uses a Medallion Architecture consisting of Bronze, Silver, and Gold layers to organize raw, cleaned, and business-ready data.

### 1.2 Business Problem

Airline data is collected from different sources and formats, including CSV files and airport status messages. Without a centralized data management process, it can be difficult to maintain consistent data, validate records, track changes, and prepare reliable information for analysis.

The project addresses this by establishing a structured data pipeline for data ingestion, cleaning, validation, integration, and reporting.

### 1.3 Project Objectives

The project aims to:

- Consolidate airline-related data from multiple sources.
- Implement Bronze, Silver, and Gold data layers.
- Establish repeatable data ingestion and transformation processes.
- Apply data cleaning and validation rules to improve data quality.
- Implement UPSERT operations to handle new and updated records.
- Maintain audit logs and administrative change records for traceability.
- Prepare structured, business-ready data for analytical reporting.
- Support data visualization and reporting through Power BI.

### 1.4 Intended Users

The intended users include:

- **Data Warehouse Administrators** – manage database structures, access permissions, pipeline execution, and approved data changes.
- **Data Engineers** – maintain ingestion processes, transformations, validation rules, and data quality procedures.
- **Business Analysts** – use prepared warehouse data to analyze airline operations and business performance.
- **Management and Decision-Makers** – use reports and dashboards to support operational and strategic decisions.

## 2. System Architecture

### 2.1 Technology Stack

The Airline Data Warehouse uses the following technologies:

| Technology | Purpose | Implementation Status |
|---|---|---|
| Supabase | Hosted database platform | Implemented |
| PostgreSQL | Central relational database | Implemented |
| SQL | Database queries and data transformations | Implemented |
| PL/pgSQL | Stored functions and procedures for pipeline automation | Partially implemented |
| Apache Kafka / Confluent | Event streaming for airport status messages | Implemented |
| GitHub | Source control, SQL scripts, and technical documentation | Implemented |
| Power BI | Business intelligence and data visualization | Planned integration |

### 2.2 Central Database Platform

Supabase PostgreSQL serves as the central database environment for the Airline Data Warehouse.

It hosts the project's database schemas, source records, transformed datasets, audit logs, and future analytical models.

The database is organized using the following schemas:

- `bronze` – stores original source records.
- `silver` – stores cleaned, validated, and standardized records.
- `gold` – will store business-ready dimensional models.
- `audit` – stores pipeline execution logs and administrative change records.

### 2.3 Component Responsibilities

**Supabase and PostgreSQL**

Provide the central database environment for storing and processing airline-related data.

**Apache Kafka / Confluent**

Carries the flight-status messages on the Confluent Cloud topic `flight-status`. A consumer in the upload app writes them to `bronze.flight_status_events`; the refresh cleans them into Silver and builds `gold.fact_flight_status`. See [kafka-flight-status.md](kafka-flight-status.md).

**GitHub**

Maintains SQL scripts, project documentation, test resources, and version history.

**Power BI**

Will connect to prepared Gold-layer datasets to provide dashboards, visualizations, and analytical reports.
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
