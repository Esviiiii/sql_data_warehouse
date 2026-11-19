/* Initial Database and Schema Setup

This script initializes the database environment for the Airline Data Warehouse project using PostgreSQL (Supabase).

It performs the following operations:

1. Displays the current PostgreSQL version.
2. Identifies the currently connected database.
3. Creates the bronze schema for storing raw data.
4. Creates the silver schema for storing cleaned and transformed data.
5. Creates the gold schema for storing business-ready analytical data.

These schemas establish the foundation of the project’s Medallion Architecture, providing an organized structure for subsequent data ingestion, transformation, and analytical processes.

Technology: PostgreSQL (Supabase)

Script: init_database.sql
*/

-- Create Database 'Data Warehouse'

-- Show current version
Select version();

-- Select current database
Select current_database();

-- Create bronze schema
create schema bronze;

-- Create silver schema
create schema silver;

-- Create gold schema
create schema gold;
