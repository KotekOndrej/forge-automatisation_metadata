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

BigHub DataProc Tools provides a robust, metadata-driven approach to data processing in Microsoft Fabric. The framework handles the complete ETL/ELT pipeline from data ingestion through validation to final output, with comprehensive audit trails and flexible configuration options.

### Key Features

- **🔄 Multiple Data Sources**: CSV, JSON, Parquet, Delta, Excel, streaming data
- **📊 Flexible Upload Modes**: SCD2, incremental, full overwrite, partitioned uploads
- **✅ Data Validation**: Built-in validators for null checks, duplicates, primary key uniqueness
- **🏗️ Delta Lake Integration**: Full support for Delta Lake operations in Microsoft Fabric
- **📝 Simple Output**: Clean print() statements for easy monitoring
- **🔧 Metadata-Driven**: Configuration stored in database tables for easy management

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

### Setup Steps

1. **Upload Framework Files**: Copy all Python files to your Fabric workspace
2. **Create Database Schema**: Run the SQL scripts to create required tables
3. **Configure Connections**: Set up JDBC connection strings for both warehouses
4. **Test Installation**: Run a simple transformation to verify setup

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

# Process with custom options
transformer.transform_tables(
    read_options={'mergeSchema': 'true'},
    upload_options={'checkpointLocation': '/lakehouse/default/_checkpoint'}
)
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
- `SCD2Uploader`: Slowly Changing Dimension Type 2
- `UpsertUploader`: Generic upsert using configurable merge key columns (no historization)
- `IncrementUploader`: Append new data
- `FullUploader`: Complete table replacement
- `PartitionedUploader`: Partitioned data uploads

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
| `write_mode` | varchar(50) | Write mode: increment, full, merge |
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
| `validation` | varchar(50) | Validation type: ValueNotNull, DuplicateRows, PrimaryKeyUnique |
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

### Validation Configuration


**Validation Types:**
- `ValueNotNull`: Check for null values
- `DuplicateRows`: Detect duplicate rows
- `PrimaryKeyUnique`: Ensure primary key uniqueness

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

## Troubleshooting

### Common Issues

#### Database Connection Issues
```
java.sql.SQLException: Login failed
```
**Solution:** Verify JDBC connection strings and ensure warehouses are accessible.

#### Empty Data Sources
```
DataSourceEmptyException: Source table is empty
```
**Solution:** Check source data paths and ensure data exists at specified locations. Can be handled by defining only objects with some content.

#### Validation Failures
```
ValueError: Transformed data failed validation
```
**Solution:** Review validation rules and check data quality in source tables.

### Debugging Tips

1. **Enable Verbose Output:** Use print statements to trace execution flow
2. **Check Configuration:** Verify all required tables exist in Config warehouse
3. **Test Connections:** Validate JDBC URLs independently
4. **Review Logs:** Check Audit warehouse for detailed execution information

### Performance Optimization

1. **Partitioning:** Use appropriate partition strategies for large datasets
2. **Checkpointing:** Configure checkpoint locations for streaming data
3. **Schema Evolution:** Enable schema merging for evolving data structures
4. **Batch Processing:** Use appropriate batch sizes for memory management

---

**Framework Version:** 2.0  
**Compatibility:** Microsoft Fabric Lakehouse  
**Last Updated:** 2024