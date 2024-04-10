# AWS Data Pipeline for Structured Data Processing

## Introduction

This project showcases a complete, serverless data pipeline built on AWS for processing structured datasets. It ingests raw files from S3, transforms them using AWS Glue, stores the output in query-ready formats for Athena, and delivers insights through QuickSight dashboards. Workflow automation is achieved with AWS Lambda.

![Pipeline Overview](data/img0.png)

## Architecture Components

1. **Data Ingestion (S3):** Raw structured data is stored in Amazon S3.
2. **Glue Crawler:** Automatically detects schema and registers metadata in the Glue Data Catalog.
   ![Crawler](data/img1.png)
3. **Lambda Preprocessing:** Converts JSON into a format compatible with Glue for table creation and querying in Athena.
   ![Lambda Step](data/img2.png)
   ![Lambda Step 2](data/img3.png)
4. **Glue ETL Job:** Executes Spark-based transformations on raw data and writes the cleansed results back to S3 in Parquet format.
5. **Athena:** Runs SQL queries on transformed datasets using the Glue Catalog as a metadata layer.
6. **Lambda Automation:** Orchestrates Glue jobs and integrates pipeline tasks with other AWS services.
7. **QuickSight:** Provides interactive dashboards and reporting capabilities.

## Setup Guide

### Requirements
* An AWS account with access to S3, Glue, Athena, Lambda, and QuickSight.
* IAM roles with proper permissions for Glue, Lambda, and S3 operations.

### Steps to Deploy

1. **Upload to S3:** Place raw structured files in an S3 bucket.
2. **Configure Glue Crawler:** Set up a crawler to infer schema and populate the Glue Data Catalog.
3. **Develop ETL with Glue:** Build and run a Glue job (via Glue Studio or PySpark script) to process and output data in Parquet format.
4. **Query via Athena:** Create Athena tables using Glue metadata and run SQL queries for analysis.
5. **Automate with Lambda:** Deploy a Lambda function to trigger Glue jobs on schedule or S3 events; monitor execution with CloudWatch.
6. **Visualize in QuickSight:** Connect QuickSight to Athena and design dashboards for analytics and reporting.

## Highlights

* **Serverless ETL:** Glue eliminates infrastructure management.
* **Cost-Effective Analytics:** Athena’s pay-per-query model reduces costs.
* **Scalable Processing:** Seamlessly handles large data volumes.
* **Workflow Automation:** Lambda enables event-driven orchestration.
* **Business Insights:** QuickSight delivers interactive, shareable dashboards.

## Usage Scenarios

* Automated ETL workflows for structured datasets.
* SQL-based querying and analysis with Athena.
* Real-time visualization and reporting in QuickSight.
* Extensible architecture to integrate with additional AWS services.

