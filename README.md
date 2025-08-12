
# IBIS - Workflow Creation Engine

IBIS is a workflow creation engine that automates the complexities of ingesting RDBMS data into Hadoop ecosystems, eliminating the manual effort of creating complex Oozie XML workflows.

![Ibis Logo](/docs/ibis_wo_logo.png)

[![License](https://img.shields.io/badge/License-Apache%202.0-blue.svg)](LICENSE-APACHE.txt)
[![Python](https://img.shields.io/badge/Python-2.7-blue.svg)](https://python.org)

## Table of Contents

- [Overview](#overview)
- [Quick Start](#quick-start)
- [Project Structure](#project-structure)
- [Installation](#installation)
- [Usage](#usage)
- [Request File Format](#request-file-format)
- [CLI Commands](#cli-commands)
- [Architecture](#architecture)
- [Testing](#testing)
- [Contributing](#contributing)
- [License](#license)

## Overview

IBIS serves data engineers and ETL developers who need to create and manage data ingestion pipelines from various source databases (Oracle, Teradata, DB2, SQL Server, MySQL) into Hadoop Distributed File System (HDFS).

### Key Benefits

- **Automated Workflow Generation**: Creates Oozie XML workflows from simple configuration files
- **Multi-Database Support**: Works with Oracle, Teradata, DB2, SQL Server, MySQL, and PostgreSQL
- **Performance Optimization**: Automatic split-by column detection and parallel data extraction
- **Data Quality Assurance**: Built-in validation, row count verification, and sampling
- **Format Conversion**: Seamless Avro to Parquet conversion for efficient storage
- **Incremental Loading**: Supports delta ingestion based on check columns
- **Environment Management**: Separate configurations for dev, staging, and production

### What IBIS Eliminates

Creating Oozie XML workflows manually is complex and error-prone, especially when including:
- Avro to Parquet conversion
- Data validation and quality checks
- Audit table updates for checks & balances
- View creation for user access
- Backup management for rollback scenarios

IBIS automates all of this with a single configuration file called a "Request file".

## Quick Start

### Prerequisites

- Unix-like environment (Linux, macOS, AIX)
- Hadoop ecosystem installed and configured
- Python 2.7.x
- Kerberos authentication (if required by your environment)

### Installation

1. **Clone the repository**:
   ```bash
   git clone https://github.com/Cigna/ibis.git
   cd ibis
   ```

2. **Run the setup script**:
   ```bash
   ./setup.sh
   ```
   
   The setup script will:
   - Validate prerequisites
   - Install Python dependencies
   - Create required directories
   - Execute DDL statements for audit tables

3. **Verify installation**:
   ```bash
   ./ibis-shell --help
   ```

### Basic Usage

1. **Create a request file** (`my_table.txt`):
   ```ini
   [Request]
   source_database_name:my_database
   source_table_name:my_table
   jdbcurl:jdbc:oracle:thin:@//hostname:1521/service
   db_username:my_user
   password_file:jceks://hdfs/user/dev/passwords.jceks#password.alias
   split_by:ID
   mappers:5
   ```

2. **Generate workflow**:
   ```bash
   ./ibis-shell --submit-request my_table.txt --env prod
   ```

3. **Run the workflow**:
   ```bash
   ./ibis-shell --run-job my_table_workflow --env prod
   ```

## Project Structure

```
ibis/
├── ibis/                          # Core application code
│   ├── driver/                    # Main orchestration layer
│   │   ├── main.py               # CLI entry point and argument parsing
│   │   └── driver.py             # Core Driver class - main orchestrator
│   ├── inventory/                # Metadata management system
│   │   ├── it_inventory.py       # IT table CRUD operations
│   │   ├── automation_ids_inventory.py  # Workflow grouping management
│   │   └── perf_inventory.py     # Performance environment management
│   ├── model/                    # Data models and ORM
│   │   └── table.py              # ItTable class - core table representation
│   ├── utilities/                # Core utility functions
│   │   ├── config_manager.py     # Environment configuration management
│   │   └── utilities.py          # Workflow execution and helper functions
│   └── inventor/                 # Workflow generation engine
│       └── workflow_generator.py # Oozie XML generation
├── lib/ingest/                   # Data ingestion utilities and scripts
├── resources/                    # Configuration files and templates
│   ├── templates/                # Mako templates for workflows
│   ├── *.properties             # Environment-specific configurations
│   └── ibis.hql                  # Database schema definitions
├── setup.sh                     # Installation and setup script
├── ibis-shell                    # Main CLI executable
└── requirements.pip              # Python dependencies
```

### Key Components

- **Driver**: Main orchestration class that coordinates workflow generation and execution
- **ConfigManager**: Environment-aware configuration handler for dev/staging/prod environments
- **WorkflowGenerator**: Core engine that creates Oozie XML workflows from table metadata
- **IT Inventory**: Metadata repository storing table properties and ingestion configurations
- **Request Parser**: Processes configuration files with `[Request]` sections
## Usage

### Request File Format

Request files use INI-style configuration with `[Request]` sections. Each section defines a table to ingest:

```ini
[Request]
# Required fields
source_database_name:my_database
source_table_name:customer_data

# Connection details
jdbcurl:jdbc:teradata://hostname/DATABASE=my_database
db_username:service_account
password_file:jceks://hdfs/user/dev/passwords.jceks#db.password

# Performance tuning
split_by:CUSTOMER_ID
mappers:8
fetch_size:50000

# Optional configuration
weight:medium
refresh_frequency:daily
check_column:LAST_UPDATED
views:analytics_db|reporting_db
db_env:prod
```

### Request File Parameters

| Parameter | Required | Description |
|-----------|----------|-------------|
| `source_database_name` | ✅ | Source database/schema name |
| `source_table_name` | ✅ | Source table name |
| `jdbcurl` | ⚠️ | JDBC connection string (auto-detected if not provided) |
| `db_username` | ⚠️ | Database username (uses default if not provided) |
| `password_file` | ⚠️ | JCEKS password file path in HDFS |
| `split_by` | ⚠️ | Column for parallel processing (auto-detected if possible) |
| `mappers` | ⚠️ | Number of parallel connections (default: database-specific) |
| `fetch_size` | ❌ | Batch size for data retrieval (default: 50,000) |
| `weight` | ❌ | Table size: `light`, `medium`, `heavy` (affects parallelism) |
| `refresh_frequency` | ❌ | Schedule: `none`, `daily`, `weekly`, `monthly`, `quarterly` |
| `check_column` | ❌ | Column for incremental loading (timestamp/sequence) |
| `views` | ❌ | Target databases for view creation (pipe-separated) |
| `db_env` | ❌ | Environment identifier (default: from config) |
| `source_schema_name` | ❌ | Schema name (SQL Server specific) |
| `sql_query` | ❌ | Custom WHERE clause for filtering |

### Database-Specific Examples

#### Oracle
```ini
[Request]
source_database_name:PROD_DB
source_table_name:ORDERS
jdbcurl:jdbc:oracle:thin:@//hostname:1521/service_name
split_by:ORDER_ID
mappers:6
```

#### Teradata
```ini
[Request]
source_database_name:EDW
source_table_name:CUSTOMER
jdbcurl:jdbc:teradata://hostname/DATABASE=EDW
split_by:CUSTOMER_KEY
mappers:10
```

#### SQL Server
```ini
[Request]
source_database_name:Sales
source_table_name:Transactions
source_schema_name:dbo
jdbcurl:jdbc:sqlserver://hostname:1433;databaseName=Sales
split_by:TRANSACTION_ID
mappers:4
```



| What | Function  | How is this useful?  |
| :---:   | :-: | :-: |
Split by | Provides an automated split by for Teradata, SQL Server, and DB2 | Without the automated split by, on a per table basis, you need to find a column that enables parallel execution of an ingestion
Auto generating Oozie workflows |	Automatically creates XML workflows |	No manual XML creation
Generate non ingestion workflows through "building blocks" |	Given hive and shell scripts, IBIS generates oozie workflow	| Automate running any type of script in the Data Lake
Group tables based on schedule	| Group workflows into subworkflows based on schedule |	Tables with similar schedule can be kicked off using Automation by triggering one workflow.
Use Parquet |	Store data in Parquet |	Efficient storage + fast queries!
Follows Lambda Architecture	| Storing data in the base layer, as immutable data
Allows for data export to any RDBMS	|   Allows to export data from hive to oracle, db2, sqlserver, mysql, Teradata | For generating reports based on exported data to RDBMS
Creates automated incremental workflows |	Allows you to incrementally ingest data	| Based on a column, generate a where clause data ingestion that will ingest into partitions automatically
Data validation |	Validate the data was ingested correctly|	Row counts, DDL match, data sampling and stores info in a QA log table
Map data types to valid Hadoop types|	Match, as close as possible, external data types to Hadoop data types|	Oracle has specific data types like NUMBER which don't exist in Hadoop. Map to a valid Hadoop type as best as possible (eg to DECIMAL) by grabbing from metadata tables. Other tools map everything directly as string - doesn't work for SAS!
Isolated Env - custom ENV |Every different team is having separate team space for all source tables. Workflows can be generated and scheduled without affecting any team.

## Functionalities available in IBIS
Command --help would list the IBIS Functionalities
 [./ibis-shell --help](/docs/help.md)

## Installation

### System Requirements

- **Operating System**: Linux, macOS, AIX, or other Unix-like systems
- **Python**: Version 2.7.x (legacy requirement)
- **Hadoop**: Fully configured Hadoop ecosystem
- **Memory**: Minimum 4GB RAM recommended
- **Storage**: 1GB free space for workflows and logs

### Dependencies

IBIS requires the following Python packages (automatically installed via `setup.sh`):

```
voluptuous==0.8.10    # Configuration validation
Mako==1.0.1          # Template engine for workflow generation
graphviz==0.4.5      # Workflow visualization
requests==2.7.0      # HTTP client for API calls
prettytable==0.7.2   # CLI table formatting
kazoo==2.2.1         # Zookeeper client
```

### Manual Installation

If you prefer manual installation:

```bash
# Install system dependencies (RHEL/CentOS)
sudo yum groupinstall -y "development tools"
sudo yum install -y krb5-devel gcc python-devel cyrus-sasl-devel

# Install Python dependencies
pip install -r requirements.pip

# Create required directories
python config_parser.py dev.properties Directories

# Execute database DDL
beeline -u "${hive2_jdbc_url}" -f resources/ibis.hql
```

### Environment Configuration

1. **Copy and customize properties file**:
   ```bash
   cp resources/dev.properties resources/myenv.properties
   ```

2. **Update configuration values**:
   - Database connection details
   - HDFS paths
   - Oozie URLs
   - Kerberos settings

3. **Test configuration**:
   ```bash
   ./ibis-shell --env myenv --help
   ```

## Architecture

![IBIS Architecture](/resources/ibis-arc.png?raw=true)

### Core Architecture Components

1. **Request Processing Layer**
   - Parses configuration files with `[Request]` sections
   - Validates table metadata and connection parameters
   - Updates IT inventory with table information

2. **Workflow Generation Engine**
   - Creates Oozie XML workflows using Mako templates
   - Generates job properties and shell scripts
   - Handles incremental and full load scenarios

3. **Metadata Management**
   - IT Table: Central repository for table configurations
   - Automation IDs: Groups tables for batch processing
   - Performance Environment: Isolated testing spaces

4. **Execution Layer**
   - Oozie workflow submission and monitoring
   - Parallel execution with configurable mappers
   - Data validation and quality assurance

### Data Flow

1. **Configuration** → Request file defines table ingestion parameters
2. **Metadata** → IT inventory stores and manages table information
3. **Generation** → Workflow generator creates Oozie XML and scripts
4. **Execution** → Workflows run via Oozie with monitoring and validation
5. **Storage** → Data lands in HDFS with Parquet format optimization

## Usage

### Request File Format

Request files use INI-style configuration with `[Request]` sections. Each section defines a table to ingest:

```ini
[Request]
# Required fields
source_database_name:my_database
source_table_name:customer_data

# Connection details
jdbcurl:jdbc:teradata://hostname/DATABASE=my_database
db_username:service_account
password_file:jceks://hdfs/user/dev/passwords.jceks#db.password

# Performance tuning
split_by:CUSTOMER_ID
mappers:8
fetch_size:50000

# Optional configuration
weight:medium
refresh_frequency:daily
check_column:LAST_UPDATED
views:analytics_db|reporting_db
db_env:prod
```

### Request File Parameters

| Parameter | Required | Description |
|-----------|----------|-------------|
| `source_database_name` | ✅ | Source database/schema name |
| `source_table_name` | ✅ | Source table name |
| `jdbcurl` | ⚠️ | JDBC connection string (auto-detected if not provided) |
| `db_username` | ⚠️ | Database username (uses default if not provided) |
| `password_file` | ⚠️ | JCEKS password file path in HDFS |
| `split_by` | ⚠️ | Column for parallel processing (auto-detected if possible) |
| `mappers` | ⚠️ | Number of parallel connections (default: database-specific) |
| `fetch_size` | ❌ | Batch size for data retrieval (default: 50,000) |
| `weight` | ❌ | Table size: `light`, `medium`, `heavy` (affects parallelism) |
| `refresh_frequency` | ❌ | Schedule: `none`, `daily`, `weekly`, `monthly`, `quarterly` |
| `check_column` | ❌ | Column for incremental loading (timestamp/sequence) |
| `views` | ❌ | Target databases for view creation (pipe-separated) |
| `db_env` | ❌ | Environment identifier (default: from config) |
| `source_schema_name` | ❌ | Schema name (SQL Server specific) |
| `sql_query` | ❌ | Custom WHERE clause for filtering |

### Database-Specific Examples

#### Oracle
```ini
[Request]
source_database_name:PROD_DB
source_table_name:ORDERS
jdbcurl:jdbc:oracle:thin:@//hostname:1521/service_name
split_by:ORDER_ID
mappers:6
```

#### Teradata
```ini
[Request]
source_database_name:EDW
source_table_name:CUSTOMER
jdbcurl:jdbc:teradata://hostname/DATABASE=EDW
split_by:CUSTOMER_KEY
mappers:10
```

#### SQL Server
```ini
[Request]
source_database_name:Sales
source_table_name:Transactions
source_schema_name:dbo
jdbcurl:jdbc:sqlserver://hostname:1433;databaseName=Sales
split_by:TRANSACTION_ID
mappers:4
```


## CLI Commands

### Core Workflow Operations

#### Generate Ingestion Workflow
```bash
# Generate workflow from request file
./ibis-shell --submit-request my_tables.txt --env prod

# Generate workflow without git integration
./ibis-shell --submit-request my_tables.txt --env prod --no-git
```

#### Run Workflow
```bash
# Execute generated workflow
./ibis-shell --run-job my_table_workflow --env prod
```

#### Test Database Connection
```bash
# Verify Sqoop authentication
./ibis-shell --auth-test --env prod \
  --source-db my_database \
  --source-table my_table \
  --user-name service_account \
  --password-file /user/dev/passwords.jceks \
  --jdbc-url jdbc:oracle:thin:@//hostname:1521/service
```

### Data Export Operations

#### Export to RDBMS
```bash
# Export Hadoop data back to source database
./ibis-shell --export-request export_config.txt --env prod
```

Example export request file:
```ini
[Request]
source_database_name:analytics_db
source_table_name:aggregated_data
source_dir:/user/data/analytics/aggregated_data
jdbcurl:jdbc:oracle:thin:@//hostname:1521/service
target_schema:reporting
target_table:daily_summary
db_username:export_user
password_file:/user/dev/export_passwords.jceks
```

### Metadata Management

#### Update IT Table
```bash
# Add or update table metadata
./ibis-shell --update-it-table table_configs.txt --env prod
```

#### Save IT Table Contents
```bash
# Export all table configurations
./ibis-shell --save-it-table --source-type oracle

# Export specific database type
./ibis-shell --save-it-table --source-type teradata
```

### View Management

#### Create Hive Views
```bash
# Basic view creation
./ibis-shell --view --view-name customer_summary \
  --db analytics --table customers

# View with custom columns and filtering
./ibis-shell --view --view-name active_customers \
  --db analytics --table customers \
  --select customer_id name email status \
  --where "status='ACTIVE'"
```

### Automation and Scheduling

#### Generate Automation Workflows
```bash
# Create workflows by frequency
./ibis-shell --gen-automation-workflows weekly

# Create workflows by automation ID
./ibis-shell --gen-automation-workflow AUTO_001 AUTO_002

# Create workflows with filters
./ibis-shell --gen-automation-workflow \
  schedule=daily database=sales jdbc_source=oracle
```

### Advanced Operations

#### Performance Environment Management
```bash
# Wipe performance environment
./ibis-shell --wipe-perf-env team_analytics --env dev

# Wipe and reingest all tables
./ibis-shell --wipe-perf-env team_analytics --reingest-all --env dev
```

#### Configuration Workflows
```bash
# Generate custom Hive/Shell workflows
./ibis-shell --gen-config-workflow custom_script.hql \
  --config-workflow-properties analytics \
  --queue-name high_priority
```

### Utility Commands

#### Get Help
```bash
# Show all available commands
./ibis-shell --help

# Get IBIS version information
./ibis-shell --ingest-version --env prod
```

#### Parse Request Files
```bash
# Validate and display request file contents
./ibis-shell --parse-request-file my_tables.txt --env dev
```

## Testing

IBIS follows Test-Driven Development (TDD) practices to ensure reliability and consistency for automated deployment.

### Running Tests

```bash
# Run the complete test suite
python ibis_test_suite.py

# Run specific test modules
python -m unittest ibis.model.tests.test_table
python -m unittest ibis.utilities.tests.test_config_manager
python -m unittest ibis.driver.tests.test_driver
```

### Test Coverage

The test suite covers:
- **Model Classes**: Table metadata, workflow actions, and data structures
- **Utilities**: Configuration management, file parsing, and helper functions
- **Driver Logic**: Workflow generation, request processing, and inventory management
- **Inventory Systems**: IT table operations, automation IDs, and performance environments
- **Integration Tests**: End-to-end workflow generation and validation

### Test Environment Setup

```bash
# Set up test environment
export IBIS_ENV=test
./setup.sh

# Run tests with coverage
pip install coverage
coverage run ibis_test_suite.py
coverage report -m
```

## Compatibility and Requirements

### Supported Databases

| Database | Version | JDBC Driver | Notes |
|----------|---------|-------------|-------|
| Oracle | 11g+ | ojdbc6/ojdbc7 | Full support including NUMBER type mapping |
| Teradata | 14.0+ | terajdbc4 | Requires DATABASE= in JDBC URL |
| SQL Server | 2012+ | mssql-jdbc | Schema name support required |
| DB2 | 9.7+ | db2jcc4 | LUW and z/OS supported |
| MySQL | 5.6+ | mysql-connector-java | Basic support |
| PostgreSQL | 9.4+ | postgresql | Basic support |

### Environment Compatibility

- **Python**: 2.7.x (legacy requirement - Python 3 migration in progress)
- **Hadoop**: CDH 5.x, HDP 2.x, Apache Hadoop 2.7+
- **Oozie**: 4.2+
- **Hive**: 1.2+
- **Operating Systems**: RHEL/CentOS 6+, Ubuntu 14+, macOS 10.10+

### Known Limitations

- Python 2.7 dependency (modernization planned)
- Requires Kerberos authentication in secure clusters
- Some incremental loading features database-specific
- Large table ingestion may require DBA coordination for mapper limits

## Contributing

We welcome contributions to IBIS! Please follow these guidelines:

### Development Setup

1. **Fork and clone the repository**
2. **Set up development environment**:
   ```bash
   ./setup.sh
   export IBIS_ENV=dev
   ```
3. **Run tests to ensure everything works**:
   ```bash
   python ibis_test_suite.py
   ```

### Contribution Process

1. **Create a feature branch**: `git checkout -b feature/your-feature-name`
2. **Write tests** for new functionality
3. **Implement your changes** following existing code patterns
4. **Run the test suite** and ensure all tests pass
5. **Submit a pull request** with a clear description

### Code Standards

- Follow PEP 8 style guidelines
- Write comprehensive docstrings
- Include unit tests for new features
- Update documentation as needed
- Maintain backward compatibility when possible

### Reporting Issues

- **Bug Reports**: Use the [issue tracker](https://github.com/Cigna/ibis/issues)
- **Feature Requests**: Describe the use case and expected behavior
- **Security Issues**: Contact the maintainers directly

## License

This project is licensed under the Apache License 2.0 - see the [LICENSE-APACHE.txt](LICENSE-APACHE.txt) file for details.

```
Copyright 2024 Cigna Corporation

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
```

## Contributors

- **Matthew Wood** - Core architecture and development
- **Bhaskar Teja Yerneni** - Workflow generation and optimization
- **Mohammad Quraishi** - Database integration and testing
- **Sam Menza** - IBIS logo artwork and design

---

```
 ▄█  ▀█████████▄   ▄█     ▄████████
███    ███    ███ ███    ███    ███
███▌   ███    ███ ███▌   ███    █▀
███▌  ▄███▄▄▄██▀  ███▌   ███
███▌ ▀▀███▀▀▀██▄  ███▌ ▀███████████
███    ███    ██▄ ███           ███
███    ███    ███ ███     ▄█    ███
█▀   ▄█████████▀  █▀    ▄████████▀
```

*Originally written and maintained by contributors and [Devin](https://app.devin.ai), with updates from the core team.*
