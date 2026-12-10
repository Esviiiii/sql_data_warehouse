# Airline Data Warehouse – System Overview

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
- Overall architecture diagram
- Technology stack
- Component responsibilities
- Data flow between components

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
