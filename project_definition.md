# Big Data Analytics for Road Safety and Collision Severity

## Problem Definition

Road traffic collisions represent a significant public safety
problem, resulting in injuries, fatalities, and economic losses.

Understanding the circumstances associated with road collisions
and their severity can support better road safety decisions.

This project analyzes road safety data from Great Britain between
2021 and 2025, focusing on road conditions, environmental factors,
vehicle characteristics, driver demographics, and casualty outcomes.

The project aims to identify collision patterns, examine factors
associated with collision severity, and provide data-driven
recommendations to support road safety improvement.

## Project Objectives

- Identify temporal and geographical patterns in reported road collisions.
- Examine the relationship between road and environmental conditions
  and collision severity.
- Analyze vehicle characteristics and casualty outcomes.
- Evaluate the performance of different data processing approaches.
- Develop and evaluate machine learning models for collision
  severity classification.
- Provide practical recommendations based on the analytical results.

## Analytical Questions

1. How do recorded collision frequencies vary across years,
   days of the week, and times of day?

2. Which geographical areas have the highest numbers and
   proportions of severe collisions?

3. How does collision severity vary across road types, speed
   limits, weather, lighting, and road surface conditions?

4. How are vehicle types, vehicle ages, and driver age groups
   associated with collision severity?

5. Which road user groups and age groups have the highest
   proportions of serious and fatal casualties?

## Advanced Analytics Objective

The machine learning component aims to classify collision
severity using recorded road, environmental, temporal,
and location-related characteristics.

The target variable is collision_severity, which contains
three severity classes: Fatal, Serious, and Slight.

At least two classification algorithms will be implemented
using Apache Spark MLlib and evaluated using appropriate
classification metrics.

## Five Vs of Big Data

### 1. Volume

The dataset consists of 2,103,887 records distributed across three CSV files, with a combined size of approximately 243.20 MiB. Each table contains more than 500,000 records, meeting the recommended dataset scale for the project.

### 2. Velocity

Road collision data is generated as incidents occur and are reported to the police. The Department for Transport periodically publishes updated datasets. This project uses a historical five-year dataset for batch processing rather than real-time streaming.

### 3. Variety

The dataset consists of three structured and interconnected tables containing numerical, categorical, temporal, geographical, and textual information. These different types of information support multiple analytical approaches.

### 4. Veracity

The data originates from an official government source. Initial profiling identified unique record keys and consistent collision identifiers across the three tables. However, missing geographical coordinates, special numerical codes, reporting limitations, and changes in variable definitions require consideration during preprocessing.

### 5. Value

Analyzing road collision data can help identify collision patterns, understand circumstances associated with severe outcomes, and support evidence-based road safety recommendations. The findings may assist transport authorities and road safety planners in identifying priorities for safety improvements.