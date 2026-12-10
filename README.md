# sql_data_warehouse

Airline Data Warehouse

An integrated data warehouse for Airline Business and Operations Analytics.

1. Project Overview

The Airline Data Warehouse project aims to consolidate airline-related data from multiple sources into a centralized analytical database. It will integrate information about airlines, airports, flights, passengers, corporate sales, travel agency transactions, and flight-status messages.

The project will apply data integration, data cleansing, dimensional modeling, and ETL processes to transform raw data into structured and reliable information.

The resulting data warehouse will support business and operational analysis through SQL queries and an interactive dashboard.

2. Project Objectives

The project aims to:

* Integrate airline-related data from multiple source files and data streams.
* Identify and resolve data quality issues, including missing values, duplicates, and inconsistent formats.
* Organize data using a Bronze, Silver, and Gold architecture.
* Design a dimensional data model for business and operational analysis.
* Develop ETL processes using Python and SQL.
* Integrate flight-status messages using Apache Kafka.
* Develop an interactive dashboard to present analytical results.
* Validate the accuracy, consistency, and reliability of the transformed data.

3. Project Scope

The project focuses on two major areas:

Business Analytics

* Airline sales and revenue performance
* Corporate sales analysis
* Travel agency sales analysis
* Passenger characteristics
* Airline and route performance

Operations Analytics

* Flight activity
* Airport activity and utilization
* Flight status monitoring
* Flight delays and punctuality

4. Data Sources

The project uses datasets provided through the professor’s Google Drive repository.

Data Source	Description
Airlines	Airline information and alliance membership
Airports	Airport names, cities, and countries
Flights	Flight information, origin, destination, and aircraft type
Passengers	Passenger profiles and loyalty status
Corporate Sales	Corporate sales transactions
Travel Agency Sales	Transactions from travel agencies
Kafka Messages	Flight-status and delay-related messages
DimDate	Date dimension data

The original source files will be preserved. Data profiling, cleaning, and transformation will be documented separately.

5. Technology Stack

Technology	Purpose
PostgreSQL / Supabase	Centralized database and data warehouse
Python	Data ingestion, transformation, and validation
SQL	Database development and analytical queries
Apache Kafka / Confluent	Flight-status message integration
React	Interactive analytical dashboard
GitHub	Version control and project documentation

6. Data Warehouse Architecture

The project will follow a Medallion Architecture composed of three layers:

Layer	Purpose
Bronze	Stores raw data as received from the original sources
Silver	Stores cleaned, standardized, and validated data
Gold	Stores business-ready data models for reporting and analysis

Proposed Data Flow

SOURCE DATA
    |
    |-- CSV Files
    |-- SQL Files
    |-- Kafka Messages
    |
    v
BRONZE LAYER
(Raw Data)
    |
    v
SILVER LAYER
(Cleaned and Transformed Data)
    |
    v
GOLD LAYER
(Analytical Data Models)
    |
    v
REACT DASHBOARD
(Business and Operations Analytics)

7. Repository Structure

sql_data_warehouse/
│
├── datasets/
│   ├── raw/
│   └── processed/
│
├── docs/
│   ├── requirements/
│   ├── architecture/
│   ├── data-profiling/
│   ├── data-dictionary/
│   └── testing/
│
├── scripts/
│   ├── ingestion/
│   ├── transformation/
│   └── validation/
│
├── tests/
│
└── README.md

Folder Descriptions

* datasets/ – Contains the original source datasets and processed data.
* docs/ – Contains project documentation, requirements, architecture, data profiling, and data dictionaries.
* scripts/ – Contains Python and SQL scripts for data ingestion, transformation, and validation.
* tests/ – Contains test scripts and validation procedures.
* README.md – Provides an overview and documentation of the project.

8. Project Development Phases

The project will be developed through the following phases:

1. Requirement Analysis
2. Source Data Understanding and Profiling
3. Data Cleaning and Preparation
4. Data Warehouse Architecture and Dimensional Modeling
5. ETL Development
6. Kafka Integration
7. Analytical Query Development
8. Dashboard Development
9. Testing and Validation
10. Documentation and Final Presentation

9. Project Status

Current Status: Initial Repository Setup and Requirement Analysis

The repository has been initialized, and the initial project folders have been created. The next activities will focus on documenting business requirements, understanding the available datasets, and establishing the data warehouse design.

10. Development Notes

* Preserve original datasets before performing any cleaning or transformation.
* Document data quality issues and the corresponding cleaning rules.
* Record row counts before and after data processing.
* Maintain consistency across the Bronze, Silver, and Gold layers.
* Validate data before loading it into analytical tables.
* Never commit database passwords, API keys, or other sensitive credentials to GitHub.

⸻

Project: Airline Data Warehouse
Purpose: Airline Business and Operations Analytics
Repository: sql_data_warehouse
Status: Under Development

Deployment test after making repository public.
