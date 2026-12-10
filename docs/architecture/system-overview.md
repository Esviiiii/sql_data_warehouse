# Airline Data Warehouse – System Overview

## 1. Project Overview
- Project purpose
- Business problem
- Project objectives
- Intended users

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
