# BigHub DataProc Tools - Microsoft Fabric Lakehouse Solution

A comprehensive data processing framework designed for Microsoft Fabric lakehouse environments. Originally developed for Databricks, this framework has been fully adapted to work with Microsoft Fabric's dual-warehouse architecture.

## Table of Contents

- [Overview](#overview)
- [Architecture](#architecture)
- [Installation](#installation)
- [Quick Start](#quick-start)
- [Framework Structure](#framework-structure)
- [Core Classes](#core-classes)
- [Database Schema](#database-schema)
- [Configuration](#configuration)
- [Migration Guide](#migration-guide)
- [Examples](#examples)
- [Troubleshooting](#troubleshooting)

## Overview

BH DataProc Tools provides metadata-driven approach to data processing in Microsoft Fabric from Raw to Bronze. The framework handles LT pipeline from data ingestion through validation to validated, currated and historizied output, with audit logs and flexible metadata configuration options.

### Key Features

- **🔄 Multiple Data Sources**: CSV, JSON, Parquet, Delta, Excel, streaming data (only parquet in  MVP scope, others can be utilised after minor changes fo Framework)
- **📊 Flexible Upload Modes**: SCD2, incremental, full overwrite, partitioned uploads
- **✅ Data Validation**: Built-in validators for null checks, duplicates, primary key uniqueness
- **🏗️ Delta Lake Integration**: Package tailored for Fabric Lakehouse
- **📝 Simple Output**: Clean print() statements for easy monitoring and debugging in notebooks
- **🔧 Metadata-Driven**: Configuration stored in database tables for easy metadata-driven management

## Architecture

The framework uses Microsoft Fabric's dual-warehouse architecture:

```
┌─────────────────┐    ┌─────────────────┐
│   Config        │    │   Audit         │
│   Warehouse     │    │   Warehouse     │
│                 │    │                 │
│ • Source Defs   │    │ • Validation    │
│ • Table Defs    │    │   Failures      │
│ • Column Defs   │    │ • Execution     │
│ • Read Options  │    │   Logs          │
│ • Write Options │    │ • Metrics       │
│ • Validations   │    │                 │
└─────────────────┘    └─────────────────┘
         │                       │
         └───────────┬───────────┘
                     │
            ┌─────────────────┐
            │   BH DataProc   │
            │     Tools       │
            │                 │
            │ • Transformer   │
            │ • Readers       │
            │ • Uploaders     │
            │ • Validators    │
            └─────────────────┘
```

## Installation

### Prerequisites

- Microsoft Fabric workspace with Lakehouse and Warehouse capabilities
- Two warehouses created: "DW_Config" and "DW_Audit"
- Required database tables created (see Database Schema section)
- Required installation of python packages mention in requirements

## Quick Start

```python
# Microsoft Fabric notebook source
from bh_dataproc_tools import Transformer

# Initialize the framework
transformer = Transformer(
    config_jdbc_url="jdbc:sqlserver://your-fabric-server;databaseName=DW_Config",
    audit_jdbc_url="jdbc:sqlserver://your-fabric-server;databaseName=DW_Audit",
    config_schema="R2B",
    audit_schema="dbo"
)

# Process all configured tables
transformer.transform_tables()

# Process specific tables
transformer.transform_tables(table_filters={'table_name': 'customers'})
```

## Framework Structure

### Core Files

| File | Purpose | Key Components |
|------|---------|----------------|
| `__init__.py` | Package initialization and exports | Main class exports |
| `transformations.py` | Main orchestration engine | `Transformer` class |
| `tables_reader.py` | Data source reading logic | `TablesReader`, `DataSourceEmptyException` |
| `table_uploader.py` | Data destination writing logic | `TableUploader` |
| `table_validator.py` | Data quality validation | `TableValidator` |
| `dynamic_modules.py` | Base classes for extensibility | `FormatReader`, `UploadMode`, `Validator` |

### Reader Files

| File | Purpose | Supported Formats |
|------|---------|-------------------|
| `basic_readers.py` | Data source readers | CSV, JSON, Parquet, Delta, Excel, Streaming |

### Uploader Files

| File | Purpose | Upload Modes |
|------|---------|--------------|
| `basic_uploaders.py` | Data destination writers | SCD2, Incremental, Full, Partitioned |

### Validator Files

| File | Purpose | Validation Types |
|------|---------|------------------|
| `basic_validators.py` | Data quality checks | Null checks, Duplicates, Primary Key uniqueness |

### Utility Files

| File | Purpose | Functionality |
|------|---------|---------------|
| `metrics.py` | Metrics and monitoring | Application Insights integration |
| `feedback_utils.py` | Audit logging utilities | Execution tracking |
| `utils.py` | Common utilities | Helper functions |

## Core Classes

### Main Orchestration

#### `Transformer` (transformations.py)
The main entry point for the framework. Orchestrates the entire data processing pipeline.

**Key Methods:**
- `transform_tables()`: Process all configured tables
- `add_reader_options()`: Configure reader-specific options
- `add_uploader_options()`: Configure uploader-specific options
- `with_write_logger()`: Enable audit logging
- `with_metrics()`: Enable Application Insights metrics

**Usage:**
```python
transformer = Transformer(config_jdbc_url, audit_jdbc_url)
transformer.transform_tables()
```

### Data Reading

#### `TablesReader` (tables_reader.py)
Manages reading data from various sources based on configuration.

**Key Methods:**
- `read_table()`: Read data from configured source
- `add_reader_options()`: Set reader-specific options
- `add_transformation_options()`: Set transformation-specific options

**Supported Readers:**
- `ParquetReader`: Read Parquet files
- `CSVReader`: Read CSV files (commented out)
- `JSONReader`: Read JSON files (commented out)

#### `DataSourceEmptyException` (tables_reader.py)
Custom exception raised when a data source contains no data.

### Data Writing

#### `TableUploader` (table_uploader.py)
Manages writing data to various destinations based on configuration.

**Key Methods:**
- `upload_df()`: Upload DataFrame to configured destination
- `add_uploader_options()`: Set uploader-specific options

**Supported Uploaders:**
- `SCD2Uploader`: Slowly Changing Dimension Type 2 (write_mode: `merge`)
- `UpsertUploader`: Generic upsert using configurable merge key columns (no historization) (write_mode: `upsert`)
- `IncrementUploader`: Append new data (write_mode: `increment`)
- `FullUploader`: Complete table replacement (write_mode: `full`)
- `DebugUploader`: Display data without writing (write_mode: `debug`)
- `StreamPartitionUploader`: Time-partitioned streaming uploads (write_mode: `stream-date-partition`)
- `PartitionRewriteUploader`: Partitioned uploads with overwrite (write_mode: `PartitionRewrite`)
- `BrandDatePartitionUploader`: Brand and date partitioned uploads (write_mode: `brand-date-partition`)

### Data Validation

#### `TableValidator` (table_validator.py)
Manages data quality validation based on configured rules.

**Key Methods:**
- `validate_table()`: Validate DataFrame against configured rules
- `process_validation()`: Process individual validation rules

**Supported Validators:**
- `ValueNotNullValidator`: Check for null values
- `DuplicateRowsValidator`: Detect duplicate rows
- `PrimaryKeyUniqueValidator`: Ensure primary key uniqueness

### Base Classes

#### `FormatReader` (dynamic_modules.py)
Abstract base class for all data readers.

**Key Methods:**
- `accepts()`: Check if reader supports format
- `read()`: Read data from source

#### `UploadMode` (dynamic_modules.py)
Abstract base class for all data uploaders.

**Key Methods:**
- `accepts()`: Check if uploader supports mode
- `upload()`: Upload batch data
- `upload_streaming()`: Upload streaming data

#### `Validator` (dynamic_modules.py)
Abstract base class for all data validators.

**Key Methods:**
- `accepts()`: Check if validator supports validation type
- `validate()`: Validate DataFrame
- `process_failures()`: Handle validation failures

## Database Schema

### Config Warehouse (R2B Schema)

#### `SourceDefinitions`
Defines data sources and their formats.

| Column | Type | Description |
|--------|------|-------------|
| `id` | int | Primary key |
| `source_name` | varchar(50) | Source path/name |
| `short_name` | varchar(50) | Short identifier |
| `format_type` | varchar(50) | Format: csv, json, parquet, delta, excel, stream, time-partitioned |

#### `ReadOptions`
Configuration options for data readers.

| Column | Type | Description |
|--------|------|-------------|
| `id` | int | Primary key |
| `source_id` | int | Foreign key to SourceDefinitions |
| `option_name` | varchar(50) | Option name |
| `option_value` | varchar(50) | Option value |

#### `TableDefinitions`
Defines target tables and processing modes.

| Column | Type | Description |
|--------|------|-------------|
| `id` | int | Primary key |
| `source_id` | int | Foreign key to SourceDefinitions |
| `table_name` | varchar(50) | Source table name |
| `table_format` | varchar(50) | Target format |
| `write_mode` | varchar(50) | Write mode: increment, full, merge, upsert, debug, stream-date-partition, PartitionRewrite, brand-date-partition |
| `target_name` | varchar(50) | Target table name |

#### `ColumnDefinitions`
Defines column transformations and mappings.

| Column | Type | Description |
|--------|------|-------------|
| `id` | int | Primary key |
| `table_id` | int | Foreign key to TableDefinitions |
| `col_name` | varchar(50) | Source column name |
| `col_type` | varchar(50) | Target column type |
| `col_transform` | varchar(MAX) | Transformation expression |
| `new_col_name` | varchar(50) | Target column name |

#### `WriteOptions`
Configuration options for data uploaders.

| Column | Type | Description |
|--------|------|-------------|
| `table_id` | int | Foreign key to TableDefinitions |
| `option_name` | varchar(50) | Option name |
| `option_value` | varchar(50) | Option value |

#### `Validations`
Defines data quality validation rules.

| Column | Type | Description |
|--------|------|-------------|
| `id` | int | Primary key |
| `table_id` | int | Foreign key to TableDefinitions |
| `validation` | varchar(50) | Validation type: ValueNotNull, DuplicateRows, PrimaryKeyUnique. |
| `option_name` | varchar(50) | Validation option name |
| `option_value` | varchar(50) | Validation option value |

### Audit Warehouse (dbo Schema)

#### `ValidationFailures`
Logs data quality validation failures.

| Column | Type | Description |
|--------|------|-------------|
| `entry_id` | varchar(50) | Unique identifier |
| `table_id` | int | Table that failed validation |
| `validation_id` | int | Validation rule that failed |
| `timestamp` | timestamp | When failure occurred |
| `validator` | varchar(50) | Validator that detected failure |

#### `LogLoad`
Comprehensive execution metrics and performance data.

| Column | Type | Description |
|--------|------|-------------|
| `table_name` | varchar(50) | Processed table name |
| `processing_type` | varchar(50) | Type of processing |
| `exec_details_status` | varchar(50) | Execution status |
| `exec_details_start_time` | timestamp | Start time |
| `exec_details_end_time` | timestamp | End time |
| `exec_details_duration` | int | Duration in seconds |
| `exec_details_rows_processed` | bigint | Number of rows processed |
| `exec_details_rows_failed` | bigint | Number of rows that failed |

### Schema Relationships

#### Required Relationships
```
SourceDefinitions (1:N) TableDefinitions
TableDefinitions (1:N) ColumnDefinitions
```

#### Optional Relationships
```
SourceDefinitions (0..1:N) ReadOptions
TableDefinitions (0..1:N) WriteOptions
TableDefinitions (0..1:N) Validations
```

## Configuration

### Reader Configuration

Configure data readers through `ReadOptions` table:

```sql
-- Example: Configure Parquet reader
INSERT INTO [DW_Config].[R2B].[ReadOptions] 
VALUES (1, 1, 'mergeSchema', 'true');
```

**Common Options:**
- `mergeSchema`: Enable schema merging
- `recursiveFileLookup`: Enable recursive file discovery
- `header`: Include header row (CSV)
- `delimiter`: Field delimiter (CSV)


**Common Options:**
- `checkpointLocation`: Checkpoint directory for streaming
- `partitionBy`: Partition columns
- `mergeKey`: Key columns for merge operations

### Write Mode Configuration

Configure write modes through `write_mode` column in `TableDefinitions`:

**Write Modes:**
- `increment`: Append new rows to existing table. Creates table if it doesn't exist.
- `full`: Complete table replacement (overwrite). Replaces entire table with new data.
- `merge`: SCD2 (Slowly Changing Dimension Type 2) merge. Maintains historical records with start/end dates.
- `upsert`: Generic upsert operation. Updates existing records and inserts new ones based on merge key columns (no historization).
- `debug`: Display data without writing to table. Useful for testing and debugging.
- `stream-date-partition`: Time-partitioned streaming uploads. Partitions data by year/month/date/time for streaming scenarios.
- `PartitionRewrite`: Partitioned uploads with dynamic partition overwrite. Overwrites only affected partitions.
- `brand-date-partition`: Brand and date partitioned uploads. Partitions by brand and time dimensions.

### Validation Configuration

Configure validations through `Validations` table. The `validation` column value must exactly match the validator's module name (case-sensitive).

**Validation Types:**
- `ValueNotNull`: Check for null values in specified column. Requires `option_name='column'` and `option_value='<column_name>'`.
- `DuplicateRows`: Detect duplicate rows across all columns. No options required.
- `PrimaryKeyUnique`: Ensure primary key uniqueness. Optional `option_name='pk_col_names'` and `option_value='<comma-separated-columns>'` (defaults to "id" if not provided).

**How It Works:**
1. The framework reads validation rules from the `Validations` table
2. For each rule, it finds the matching validator class by comparing `validation` column value with the validator's `_module_name()` return value
3. The validator class is instantiated and `validate()` is called on the DataFrame
4. Validation failures are logged to `ValidationFailures` table in the Audit warehouse

**Example SQL Configuration:**

```sql
-- Example 1: Check that 'customer_id' column has no null values
INSERT INTO [DW_Config].[R2B].[Validations] (table_id, validation, option_name, option_value)
VALUES (1, 'ValueNotNull', 'column', 'customer_id');

-- Example 2: Check for duplicate rows (no options needed)
INSERT INTO [DW_Config].[R2B].[Validations] (table_id, validation, option_name, option_value)
VALUES (1, 'DuplicateRows', NULL, NULL);

-- Example 3: Check primary key uniqueness with custom PK columns
INSERT INTO [DW_Config].[R2B].[Validations] (table_id, validation, option_name, option_value)
VALUES (1, 'PrimaryKeyUnique', 'pk_col_names', 'customer_id,order_date');

-- Example 4: Primary key uniqueness using default 'id' column
INSERT INTO [DW_Config].[R2B].[Validations] (table_id, validation, option_name, option_value)
VALUES (2, 'PrimaryKeyUnique', NULL, NULL);
```

**Validator Class Mapping:**
- Database value `ValueNotNull` → `ValueNotNullValidator` class
- Database value `DuplicateRows` → `DuplicateRowsValidator` class  
- Database value `PrimaryKeyUnique` → `PrimaryKeyUniqueValidator` class

## Examples

### Basic Table Processing

```python
from bh_dataproc_tools import Transformer

# Initialize framework
transformer = Transformer(
    config_jdbc_url="jdbc:sqlserver://server;databaseName=DW_Config",
    audit_jdbc_url="jdbc:sqlserver://server;databaseName=DW_Audit"
)

# Process all tables
transformer.transform_tables()
```

### Filtered Processing

```python
# Process only specific tables
transformer.transform_tables(
    table_filters={'table_name': 'customers'}
)

# Process tables with specific write mode
transformer.transform_tables(
    table_filters={'write_mode': 'increment'}
)
```

### Custom Options

```python
# Override read options
transformer.transform_tables(
    read_options={'mergeSchema': 'true', 'recursiveFileLookup': 'true'}
)

# Override upload options
transformer.transform_tables(
    upload_options={'checkpointLocation': '/custom/checkpoint'}
)
```

### Error Handling

```python
from bh_dataproc_tools import DataSourceEmptyException

try:
    transformer.transform_tables()
except DataSourceEmptyException as e:
    print(f"Source {e.table_name} is empty, skipping...")
except Exception as e:
    print(f"Processing failed: {str(e)}")
```
