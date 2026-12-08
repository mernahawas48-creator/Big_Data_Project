# Road Safety Open Data — Dataset Profile

## 1. Dataset Overview

**Source:** UK Department for Transport

**Official URL:**
https://www.gov.uk/government/statistical-data-sets/road-safety-open-data

**Dataset Groups:**
- Collisions
- Vehicles
- Casualties

**Number of Files:** 3

**Combined CSV Size:** 243.20 MiB

**Combined Table Rows:** 2,103,887

Note: Combined rows are not unique collisions.

## 2. Dataset Structure

| Dataset | Rows | Columns | Size_MB |
| --- | --- | --- | --- |
| dft-road-casualty-statistics-casualty-last-5-years | 652821 | 24 | 51.2 |
| dft-road-casualty-statistics-collision-last-5-years | 513801 | 44 | 93.14 |
| dft-road-casualty-statistics-vehicle-last-5-years | 937265 | 32 | 98.86 |

## 3. Data Quality — Initial Assessment

### Missing Values

| Dataset | Column | Missing_Count | Missing_Percentage |
| --- | --- | --- | --- |
| dft-road-casualty-statistics-collision-last-5-years | location_easting_osgr | 53 | 0.01 |
| dft-road-casualty-statistics-collision-last-5-years | latitude | 53 | 0.01 |
| dft-road-casualty-statistics-collision-last-5-years | longitude | 53 | 0.01 |
| dft-road-casualty-statistics-collision-last-5-years | location_northing_osgr | 53 | 0.01 |
| dft-road-casualty-statistics-casualty-last-5-years | vehicle_reference | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | collision_ref_no | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | collision_year | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | collision_index | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | casualty_reference | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | casualty_class | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | sex_of_casualty | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | age_of_casualty | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | car_passenger | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | bus_or_coach_passenger | 0 | 0.0 |
| dft-road-casualty-statistics-casualty-last-5-years | pedestrian_road_maintenance_worker | 0 | 0.0 |

### Key Uniqueness

| Dataset | Key_Columns | Total_Rows | Repeated_Key_Rows | Rows_With_Null_Key |
| --- | --- | --- | --- | --- |
| dft-road-casualty-statistics-casualty-last-5-years | collision_index, casualty_reference | 652821 | 0 | 0 |
| dft-road-casualty-statistics-collision-last-5-years | collision_index | 513801 | 0 | 0 |
| dft-road-casualty-statistics-vehicle-last-5-years | collision_index, vehicle_reference | 937265 | 0 | 0 |

## 4. Dataset Relationships

| Dataset | Relationship_Columns |
| --- | --- |
| dft-road-casualty-statistics-casualty-last-5-years | collision_index, vehicle_reference, casualty_reference |
| dft-road-casualty-statistics-collision-last-5-years | collision_index |
| dft-road-casualty-statistics-vehicle-last-5-years | collision_index, vehicle_reference |

## 5. Temporal Coverage

| Year | Collision_Count |
| --- | --- |
| 2021 | 101087 |
| 2022 | 106004 |
| 2023 | 104258 |
| 2024 | 100927 |
| 2025 | 101525 |

## 6. Data Dictionary

See `dataset_dictionary.csv`.

Column descriptions and coded values must be
verified against the official STATS19 data guide.

## 7. Important Notes

- The original CSV files have not been modified.
- Missing values were assessed using Pandas defaults.
- Special coded values require interpretation.
- Data types were initially inferred from samples.
- Key repetition is not identical to full-row duplication.
- This profiling is not the data cleaning phase.

## 8. To Complete Before Final Submission

- Confirm exact dataset release and download date.
- Verify geographical and temporal coverage.
- Complete column descriptions using the official guide.
- Document potential quality issues and limitations.
- Confirm the final analytical questions with the team.
