# UK Road Safety Analytics | Big Data Analytics Final Project

## 1. Project overview

This project analyses reported road traffic collisions in Great Britain during 2021–2025. It combines dataset profiling, Hadoop HDFS storage, PySpark preprocessing, exploratory data analysis, distributed processing benchmarks and PySpark MLlib classification to identify patterns associated with collision severity and support evidence-based road safety recommendations.

The problem definition, five analytical questions and Five Vs discussion are available in [project_definition.md](project_definition.md). The analytical questions cover temporal patterns, geographic patterns, road and environmental conditions, vehicle and driver characteristics, and casualty vulnerability.

## 2. Dataset

**Dataset:** Department for Transport (DfT), Road Safety Open Data – latest five-year collision, vehicle and casualty files used in this project (2021–2025).

**Official source:** [Road Safety Open Data (GOV.UK)](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).

The Collisions table records collision location, date, time, road and environmental conditions; Vehicles describes the vehicles involved; Casualties describes the people injured or killed and their recorded outcomes.

| Table | Raw rows | Raw columns | Cleaned columns | Raw size (bytes) |
|---|---:|---:|---:|---:|
| Collisions | 513,801 | 44 | 54 | 97,669,586 |
| Vehicles | 937,265 | 32 | 33 | 103,660,310 |
| Casualties | 652,821 | 24 | 25 | 53,685,509 |
| **Total** | **2,103,887** | | | **255,015,405** |

The raw CSV files total approximately **255.02 MB (243.20 MiB)**. The sum of rows includes three related tables, not 2,103,887 distinct collisions. The tables are related by `collision_index`; vehicle-level joins involving casualties also use `vehicle_reference` where needed.

The supplied submission archive includes the original CSV files, benchmark subsets and cleaned Parquet datasets under `data/`. No additional download is necessary when using that archive. The GitHub repository does not track `data/`; if cloning the repository, restore those files from the submission archive or download the original three CSVs into `data/`. If restoring missing raw files, use the same five-year snapshot; a newer release from the official website may not match the benchmark hashes. The original project download reference is [Google Drive – Raw Datasets](https://drive.google.com/drive/folders/1t70sS1lZ2XzOpe8lJcERM-wc-YxyVbFw?usp=sharing); access to this link is not needed for the supplied archive.

See [dataset_profile.md](docs/dataset_profile.md), [dataset_shapes.csv](docs/dataset_shapes.csv) and [benchmark_input_inventory.csv](results/pandas/benchmark/benchmark_input_inventory.csv) for profiling results, exact file sizes and SHA-256 hashes.

## 3. Project structure

Extract the submission archive before opening any notebook. The project directory contains:

```text
repo/
├── README.md
├── requirements.txt
├── project_definition.md
├── data/
│   ├── dft-road-casualty-statistics-collision-last-5-years.csv
│   ├── dft-road-casualty-statistics-vehicle-last-5-years.csv
│   ├── dft-road-casualty-statistics-casualty-last-5-years.csv
│   ├── benchmark/
│   │   ├── collisions_100000.csv
│   │   ├── collisions_250000.csv
│   │   └── related/                 # Related vehicle and casualty subsets
│   └── cleaned_road_safety/
│       ├── collisions/              # Parquet
│       ├── vehicles/                # Parquet
│       └── casualties/               # Parquet
├── docs/                            # Dataset profiling and HDFS evidence
│   ├── dataset_profile.md
│   ├── dataset_dictionary.csv
│   ├── dataset_shapes.csv
│   ├── missing_values_report.csv
│   ├── key_uniqueness_report.csv
│   ├── relationship_columns.csv
│   ├── relationship_integrity_report.csv
│   ├── collision_year_distribution.csv
│   ├── hdfs_final_storage.txt
│   ├── hdfs_final_sizes.txt
│   ├── hdfs_storage_structure.txt
│   ├── mapreduce_hdfs_storage.md
│   └── hdfs_storage/                # HDFS screenshots
├── notebooks/
│   ├── 01_dataset_profiling.ipynb
│   ├── 02_pandas_processing.ipynb
│   ├── 03_pandas_benchmark.ipynb
│   ├── 04_data_cleaning.ipynb
│   ├── 05_eda_and_visualization.ipynb
│   ├── 06_hadoop_mapreduce.ipynb
│   ├── 07_pyspark_rdd.ipynb
│   ├── 08_pyspark_dataframes.ipynb
│   ├── 09_benchmark_analysis.ipynb
│   └── 10_advanced_analytics_mllib.ipynb
├── scripts/
│   ├── pandas_benchmark.py           # Standalone Pandas T1 helper
│   └── hadoop/
│       ├── mapper.py
│       └── reducer.py               # Also used as combiner
├── results/
│   ├── pandas/
│   ├── hadoop/
│   ├── rdd/
│   ├── dataframe/
│   ├── benchmark/                   # Combined timing and correctness tables/charts
│   ├── mllib/                       # ML evaluation CSVs and six saved visualizations
│   └── road_safety_mappings/         # Code-to-label lookup tables
└── logs/
    ├── hadoop/
    └── spark/
```

The EDA visualizations, ML model comparisons, confusion matrices and feature importance chart are preserved in the executed notebooks. The ML comparison, tuning, class metrics, feature importance CSVs and six ML figures are also available in `results/mllib/`. The trained model artifacts and intermediate ML training datasets can be regenerated from notebook 10 and are not required to review its saved outputs.

## 4. Environment and setup

### Recorded execution environments

Different team members ran the notebooks in different environments. The following versions describe the original experiments, not a single shared benchmark machine.

| Component | Environment |
|---|---|
| Pandas benchmark (03) | Windows, Python 3.13.14, Pandas 3.1.0, local storage |
| Hadoop MapReduce (06) | Windows, Python 3.12.4, Hadoop 3.2.4, Java 8, HDFS/YARN |
| PySpark RDD (07) | Windows, Python 3.10.11, Spark 3.5.5, `local[*]` |
| PySpark DataFrame (08) | Windows, Python 3.11.9, Java 17, Spark 3.5.5, `local[*]` |
| Cleaning, EDA and MLlib (04, 05, 10) | Kaggle, Spark 4.0.4 (as shown in the saved outputs) |

Exact benchmark environments are recorded in the `*_environment.csv` files under each method's `benchmark/` directory.

### Local setup

Open a terminal in the extracted `repo/` directory. Python 3.10 or 3.11 is recommended for the Spark 3.5.5 benchmarks; Python 3.11 and Java 17 are a recommended starting point for local Spark reproduction. Spark 3.5.5 supports Java 8, 11 and 17 (use a compatible JDK release); Spark 4.0.4 requires a newer Java runtime, so use Java 17 for that environment. Hadoop 3.2.4 with Java 8 was used for the original MapReduce experiment; use the Java version appropriate for the selected Hadoop installation.

If working from GitHub instead of the supplied submission archive, clone the repository first:

```bash
git clone https://github.com/mernahawas48-creator/Big_Data_Project.git
cd Big_Data_Project
```

Create a virtual environment and install the Python dependencies:

```powershell
# Windows PowerShell, using a Python 3.11 installation
python -m venv .venv
.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
java -version
jupyter lab
```

On Linux/macOS, activate with `source .venv/bin/activate` instead. If PowerShell blocks activation, use `.venv\Scripts\python.exe -m pip install -r requirements.txt` and `.venv\Scripts\python.exe -m jupyter lab`.

The included [requirements.txt](requirements.txt) lists PySpark 3.5.5, Pandas, NumPy, Matplotlib, Seaborn, JupyterLab and IPython kernel support. PySpark provides MLlib; there is no separate MLlib package to install.

**Spark version note:** `requirements.txt` pins Spark 3.5.5 to reproduce the RDD and DataFrame benchmarks. Notebooks 04, 05 and 10 were executed on Kaggle with Spark 4.0.4. To reproduce that version locally, use a separate Python 3.11 environment with Java 17, install the requirements, then replace PySpark in that environment with:

```bash
python -m pip install pyspark==4.0.4
jupyter lab
```

Select the kernel corresponding to the chosen environment. The local Spark 4 setup is a reproduction configuration; the preserved outputs were produced on Kaggle, not in that local environment. Hadoop and Java are external installations; `pip` does not install them. On Windows, configure `JAVA_HOME`, `HADOOP_HOME`, `PATH` and a compatible `winutils.exe` if required.

**Working directory:** Start Jupyter from the project root, open notebooks inside `notebooks/` and ensure their working directory is `repo/notebooks/`. Most local paths are relative to that directory (`../data`, `../results`, `../docs`, `../logs`). Keep the supplied directory structure unchanged.

The notebooks already contain executed outputs. They can be reviewed directly without rerunning every experiment. For fresh runs, adapt the environment-specific settings below.

## 5. Run order and dependencies

| Notebook | Inputs / dependencies | Main outputs |
|---|---|---|
| [01 – Dataset profiling](notebooks/01_dataset_profiling.ipynb) | Three raw CSV files | `docs/` profile, shape, key and missing-value reports |
| [02 – Pandas processing](notebooks/02_pandas_processing.ipynb) | Three raw CSV files | `results/pandas/T1_full.csv` through `T4_full.csv` |
| [03 – Pandas benchmark](notebooks/03_pandas_benchmark.ipynb) | Raw files and notebook 02 results | Benchmark subsets, input inventory, Pandas timings and results |
| [04 – Data cleaning](notebooks/04_data_cleaning.ipynb) | Three raw CSV files | Three cleaned Parquet datasets |
| [05 – EDA and visualization](notebooks/05_eda_and_visualization.ipynb) | Cleaned Parquet from 04 | Five analytical questions, Spark SQL validation, charts and mappings |
| [06 – Hadoop MapReduce](notebooks/06_hadoop_mapreduce.ipynb) | HDFS/YARN, 03 inputs, Pandas reference results and Hadoop scripts | Hadoop T1 results, timings, counters, logs |
| [07 – PySpark RDD](notebooks/07_pyspark_rdd.ipynb) | 03 inputs and Pandas reference results | RDD T1 results, timings, logs |
| [08 – PySpark DataFrames](notebooks/08_pyspark_dataframes.ipynb) | Raw collisions, 03 inputs and Pandas reference results | DataFrame T1 results, timings, logs |
| [09 – Benchmark analysis](notebooks/09_benchmark_analysis.ipynb) | Results from 03, 06, 07 and 08 | Combined performance and correctness results, charts |
| [10 – Advanced analytics](notebooks/10_advanced_analytics_mllib.ipynb) | Cleaned collisions Parquet from 04 | Logistic Regression and Random Forest models, evaluation and comparison |

For a full reproduction, run 01–05 in order; then 06–08; then 09. Notebook 10 can run independently once the cleaned collisions data is available. The benchmark methods use equivalent raw inputs for T1, while EDA and ML use the cleaned data. The supplied raw, benchmark and cleaned files also allow the relevant notebooks to run without recreating every preceding output. If the benchmark subsets are missing, notebook 03 creates `data/benchmark/collisions_100000.csv` and `data/benchmark/collisions_250000.csv` from the first N rows of the raw collisions file. Notebooks 06, 07 and 08 verify equivalent inputs against the recorded SHA-256 inventory and metadata.

## 6. Reproducing Kaggle notebooks (04, 05 and 10)

The saved notebooks retain the original Kaggle input and output paths. They do **not** require access to private Kaggle datasets if the included files are used locally. For local execution, adjust only the path/configuration cells as follows, keeping the analytical logic unchanged.

### 04 – Data cleaning

Replace the three input path assignments with:

```python
COLLISIONS_PATH = "../data/dft-road-casualty-statistics-collision-last-5-years.csv"
VEHICLES_PATH = "../data/dft-road-casualty-statistics-vehicle-last-5-years.csv"
CASUALTIES_PATH = "../data/dft-road-casualty-statistics-casualty-last-5-years.csv"
```

In the Parquet export cell, use:

```python
OUTPUT_DIR = "../data/cleaned_road_safety"
```

The initial `os.walk("/kaggle/input")` diagnostic is optional locally; change its root to `../data` or skip it. The export uses overwrite mode, so run it only against the intended project data directory.

The cleaning notebook examines duplicates, missing data, invalid codes and ranges, converts selected special values into nulls, and constructs temporal, vehicle age and casualty role features. It retains the original row counts and saves the cleaned tables as Parquet. The final Spark shutdown is executed.

### 05 – Exploratory data analysis

Replace the `BASE_PATH` assignment with:

```python
BASE_PATH = "../data/cleaned_road_safety"
```

In the mapping export cell, set:

```python
output_dir = "../results/road_safety_mappings"
zip_path = "../results/road_safety_mappings.zip"
```

Use the same `zip_path` value in the following ZIP validation cell. The initial Kaggle input diagnostic can be skipped or pointed at `../data`.

The notebook uses PySpark DataFrames for filtering, grouping, joining and calculating severity proportions. In Q1 it registers the collisions DataFrame as a temporary view, executes a `spark.sql()` query for annual collision counts and checks that the SQL result matches the DataFrame result. It includes a visualization and interpretation for each of the five analytical questions, as well as practical recommendations.

### 10 – Advanced analytics (MLlib)

The full ML pipeline is contained in this one notebook. It does not require a separately downloaded Member 6 model or training output.

Use the cleaned data included with the submission:

```python
BASE_PATH = "../data/cleaned_road_safety"
```

Change the two later output path assignments:

```python
OUTPUT_PATH = "../results/ml_data"
SAVE_PATH = "../results/member6_outputs"
```

These directories are generated during training and model export. In the last code cell, replace the original `/kaggle/working/mllib_results` output paths with:

```python
import os

ML_RESULTS_DIR = "../results/mllib"
os.makedirs(ML_RESULTS_DIR, exist_ok=True)

final_comparison.round(4).to_csv(f"{ML_RESULTS_DIR}/model_comparison.csv")
rf_class_df.round(4).to_csv(f"{ML_RESULTS_DIR}/rf_class_metrics.csv", index=False)
rf_tuning_df.round(4).to_csv(f"{ML_RESULTS_DIR}/rf_tuning.csv", index=False)
imp_df.round(5).to_csv(f"{ML_RESULTS_DIR}/rf_feature_importances.csv", index=False)

print("Results saved.")
spark.stop()
print("Spark session stopped.")
```

The initial `!pip install pyspark -q` cell is a Kaggle installation step. In a prepared local environment, skip that cell to retain the selected Spark version. Run all analytical cells in sequence. Training and tuning may take longer than the other notebooks, especially Random Forest.

For execution on Kaggle instead, upload/attach the supplied raw or cleaned data as appropriate, point the input variables at the actual `/kaggle/input/...` directory, and retain the `/kaggle/working/...` output destinations. The original private input paths may not be accessible to another account.

## 7. Hadoop HDFS storage

The final integrated HDFS storage is documented in [hdfs_final_storage.txt](docs/hdfs_final_storage.txt) and [hdfs_final_sizes.txt](docs/hdfs_final_sizes.txt).

```text
/bda_project/
├── raw/                 # Three original CSV files
├── benchmark/           # 100k and 250k collision subsets
│   └── related/         # Associated vehicle and casualty subsets
├── processed/           # Cleaned Parquet datasets
│   ├── collisions/
│   ├── vehicles/
│   └── casualties/
└── results/
    ├── pandas/          # T1_100000.csv, T1_250000.csv, T1_full.csv
    ├── hadoop/
    ├── rdd/
    └── dataframe/
```

| HDFS directory | Recorded size |
|---|---:|
| `/bda_project/raw` | 243.2 MiB |
| `/bda_project/benchmark` | 167.0 MiB |
| `/bda_project/processed` | 73.7 MiB |
| `/bda_project/results` | 13.9 KiB |

The final listing records 36 files and 507,420,302 bytes in total (including the zero-byte Parquet `_SUCCESS` markers). The HDFS listing is evidence of the original storage layout; it does not require a new HDFS upload just to review the project.

The MapReduce experiment itself used HDFS paths `/member4/input` and `/member4/output` on its execution machine. See [mapreduce_hdfs_storage.md](docs/mapreduce_hdfs_storage.md), [hdfs_storage_structure.txt](docs/hdfs_storage_structure.txt) and `docs/hdfs_storage/` for the original MapReduce commands and screenshots. These are distinct from the final integrated `/bda_project/` storage. The Pandas, RDD and DataFrame benchmarks used local storage in their recorded runs; the Kaggle notebooks used Kaggle storage. The final HDFS folder contains copies of the integrated datasets and benchmark outputs.

### HDFS and MapReduce setup (06)

Configure Hadoop in pseudo-distributed mode with HDFS and YARN. Start its services (`start-dfs.cmd` and `start-yarn.cmd` on Windows, or `start-dfs.sh` and `start-yarn.sh` on Linux, as appropriate for the installation). Verify from a terminal:

```bash
hadoop version
jps
hdfs dfs -ls /
```

Use the same terminal/environment to launch Jupyter, so the Hadoop commands and Python executable are available to the notebook. In notebook 06, review the configuration cell:

| Setting | Original value / purpose |
|---|---|
| `STREAMING_JAR` | `C:\hadoop\share\hadoop\tools\lib\hadoop-streaming-3.2.4.jar`; adapt to the installed Hadoop Streaming JAR |
| `PYTHON_CMD` | `python`; use the command available to the Hadoop tasks |
| `HDFS_INPUT_DIR` | `/member4/input` |
| `HDFS_OUTPUT_DIR` | `/member4/output` |
| `NUM_REDUCERS` | 1 |
| `RUNS` | 3 |

The notebook can locate a Streaming JAR under `HADOOP_HOME` if its original path is absent. Section 3 tests `mapper.py` and `reducer.py` with plain Python pipes; `reducer.py` serves as both reducer and combiner. The main benchmark jobs took roughly one minute per run in the recorded Hadoop environment. The notebook tests the mapper/reducer, uploads the inputs to HDFS, submits the streaming jobs, verifies results against Pandas, records job counters and timings, and runs the combiner comparison. It deletes existing job-specific output directories before rerunning those jobs; use dedicated project HDFS paths.

To recreate the integrated storage on a new HDFS installation, upload the three raw CSVs from `data/` to `/bda_project/raw`, `data/benchmark/` (including `related/`) to `/bda_project/benchmark`, and the three Parquet directories to `/bda_project/processed`. Copy each method's `benchmark/T1_100000.csv`, `benchmark/T1_250000.csv` and `T1_full.csv` to its matching HDFS results subdirectory. Use `hdfs dfs -mkdir -p` and `hdfs dfs -put` for these uploads, followed by `hdfs dfs -ls -R /bda_project` and `hdfs dfs -du -h /bda_project` to document the restored layout. On Windows, a local `file:///D:/...` source URI from a path without spaces can be used if Hadoop cannot resolve the original local path.

## 8. Distributed processing and performance evaluation

The common benchmark task (T1) counts recorded collisions by `collision_year`, `speed_limit` and `collision_severity` after filtering the year to 2021–2025, speed limit to positive values and severity to codes 1, 2 or 3. Pandas also implements additional analytical tasks T2–T4, which are not part of the four-method T1 timing comparison.

All four methods use the same three T1 input scopes: 100,000 rows, 250,000 rows and the full collision file (513,801 rows). The samples contain the first N collision rows; related subsets used by the additional Pandas tasks contain matching collision identifiers. Input files are verified against the recorded SHA-256 inventory.

### Running the PySpark DataFrame Notebook (08)

Notebook 08 implements Task T1 using the PySpark DataFrame API.

The task analyzes road traffic collisions by grouping valid records according to:

- Collision year
- Speed limit
- Collision severity

The processing includes the following filtering conditions:

- Collision year between 2021 and 2025.
- Speed limit greater than zero.
- Collision severity equal to 1, 2 or 3.

The number of collisions is calculated for each group.

#### Execution Steps

1. Load the raw collisions dataset and prepare the benchmark subsets if they do not already exist.
2. Verify the input files using SHA-256 and file size.
3. Initialize the Spark session and perform a warm-up operation.
4. Read and process the data using the PySpark DataFrame API.
5. Execute the benchmark three times for each input size.
6. Validate every run against the corresponding Pandas reference results.
7. Calculate execution time statistics and scalability.
8. Save the results, visualization and execution summary log.
9. Stop the Spark session.

#### Execution Environment

| Component | Configuration |
|---|---|
| Python | 3.11.9 |
| Java | 17 |
| PySpark | 3.5.5 |
| Spark Master | `local[*]` |
| Shuffle Partitions | 200 |
| Adaptive Query Execution | Enabled |
| Runs per Input Size | 3 |
| Input and Output Storage | Local file system |
| Explicit Spark Caching | Not used |

Running HDFS or YARN is not required for this notebook.

The generated results are stored in `results/dataframe/`, and the execution summary is saved in `logs/spark/t1_pyspark_dataframe.log`.

### Running the Benchmark Analysis Notebook (09)

Notebook 09 combines the benchmark results of four processing methods:

- Pandas
- Hadoop MapReduce
- PySpark RDD
- PySpark DataFrame

The comparison focuses on Task T1 across three input sizes:

- 100,000 collision records
- 250,000 collision records
- Full collisions dataset (513,801 records)

The notebook performs the following steps:

1. Load and combine the benchmark performance summaries.
2. Combine the individual execution times from all methods.
3. Review output group counts and processed record counts.
4. Verify the recorded correctness and validation results.
5. Compare average execution times.
6. Analyze scalability across the input sizes.
7. Analyze the impact of the Hadoop combiner.
8. Export the comparison tables and visualizations.

The generated comparison results are saved in `results/benchmark/`.

### Correctness

| Input scope | Valid collisions | Output groups |
|---|---:|---:|
| 100,000 rows | 99,998 | 37 |
| 250,000 rows | 249,997 | 90 |
| Full collision file | 513,798 | 90 |

All 12 method/scope combinations passed the recorded correctness checks in [benchmark_correctness.csv](results/benchmark/benchmark_correctness.csv). The stored T1 result tables match across Pandas, Hadoop MapReduce, PySpark RDD and PySpark DataFrames.

### Average execution time

Each main benchmark consists of three recorded runs per input size. Times below are in seconds.

| Method | 100K | 250K | Full |
|---|---:|---:|---:|
| Pandas | 0.150 | 0.312 | 0.596 |
| Hadoop MapReduce | 52.568 | 55.235 | 58.699 |
| PySpark RDD | 7.051 | 7.161 | 11.515 |
| PySpark DataFrame | 0.705 | 0.988 | 0.862 |

Source: [benchmark_comparison.csv](results/benchmark/benchmark_comparison.csv) and [benchmark_timings.csv](results/benchmark/benchmark_timings.csv).

![Execution time comparison](results/benchmark/execution_time_comparison.png)

The line chart compares mean execution times on a logarithmic scale.

![Execution time by input size](results/benchmark/execution_time_bar_chart.png)

The grouped bar chart compares the four methods directly for each input size.

Pandas had the lowest measured execution time for the tested inputs. PySpark DataFrames had the lowest times among the tested distributed-processing implementations. The benchmarks do not establish a universal performance ranking.

### Scalability

| Method | Input growth | Execution time growth |
|---|---:|---:|
| Pandas | 5.14x | 3.98x |
| Hadoop MapReduce | 5.14x | 1.12x |
| PySpark RDD | 5.14x | 1.63x |
| PySpark DataFrame | 5.14x | 1.22x |

![Scalability comparison](results/benchmark/scalability_comparison.png)

The DataFrame full-scope time was slightly lower than its 250K time. Runtime variability or operating-system caching may have contributed, but the cause was not established. A smaller time-growth ratio does not by itself mean a method is faster overall.

### Hadoop combiner

| Metric | Without combiner | With combiner |
|---|---:|---:|
| Execution time (seconds) | 60.991 | 59.056 |
| Reducer input records | 513,798 | 180 |
| Reduce shuffle bytes | 7,193,184 | 2,952 |

![Hadoop combiner impact](results/benchmark/hadoop_combiner_impact.png)

The combiner reduced reducer input records and shuffle bytes by approximately 99.96%. The timing comparison uses one run per configuration and should not be treated as conclusive evidence of a speed improvement.

### Benchmark limitations

- Hardware, operating systems, software versions and timing boundaries differ between methods.
- Hadoop uses HDFS/YARN and includes job submission overhead; the other recorded benchmark methods use local storage.
- Spark startup/warm-up time is recorded separately from the main processing times.
- Samples are the first N rows, not random samples.
- The full collision dataset is modest in size for distributed frameworks, and the Spark benchmarks use local mode.
- The three repetitions measure variability under the tested conditions, not multi-node scaling.

The timing and validation CSVs, logs and charts are preserved in `results/` and `logs/`. Notebook 09 rebuilds the comparison from the recorded per-method results.

## 9. Exploratory findings and recommendations

Notebook 05 contains the five analytical question results and their visualizations, interpretations and recommendations. Selected recorded findings include:

- Friday has the highest recorded collision count (85,311), and 5 PM has the highest hourly count (44,792).
- Geographic areas differ in both severe-collision counts and proportions; the proportion ranking applies a minimum of 100 collisions.
- Darkness without street lighting has a severe-collision proportion of 34.95%; roads with a 60 mph limit have a severe-collision proportion of 34.49%.
- Motorcycles over 500cc have a severe proportion of 52.77% among the analysed vehicle involvements.
- Pedestrians have a severe casualty proportion of 30.82%, and casualties aged 76+ have a severe proportion of 33.63%.

Practical recommendations in the notebook include investigating peak-hour and high-severity locations, improving lighting and pedestrian safety where warranted, and targeting road safety support at vulnerable road users.

These are associations and proportions among recorded collisions, vehicle involvements or casualties, as appropriate. They are not exposure-adjusted crash risk estimates and do not establish causation.

## 10. Advanced analytics (Machine Learning Using PySpark MLlib)

### 10.1 Overview

The objective of Phase 4 is to apply distributed machine learning techniques using Apache Spark MLlib to predict road collision severity.

The prediction problem is a multi-class classification task with three possible outcomes:

- *Fatal:* Collision resulting in fatal severity.
- *Serious:* Collision resulting in serious severity.
- *Slight:* Collision resulting in slight severity.

The dataset contains *513,801 collision records*. The target distribution is highly imbalanced:

| Severity | Records | Percentage |
|---|---:|---:|
| Fatal | 7,553 | 1.47% |
| Serious | 116,813 | 22.73% |
| Slight | 389,435 | 75.79% |

Because Slight collisions represent the majority of the dataset, predicting only the majority class would produce misleadingly high accuracy. Therefore, the project focuses on evaluating minority-class detection alongside overall model performance.

### 10.2 Data Preparation and Feature Engineering

Twelve input features were selected for machine learning:

*Numerical features:*
- Speed limit
- Hour of collision

*Categorical features:*
- Road type
- First road class
- Junction detail
- Junction control
- Light conditions
- Weather conditions
- Road surface conditions
- Urban or rural area
- Month
- Day of the week

The dataset was divided using stratified sampling into approximately 80% training data and 20% testing data.

- Training records: 411,034
- Testing records: 102,767

A PySpark MLlib preprocessing pipeline was developed to prepare the features:

1. Median imputation was used to handle missing `speed_limit` values; `hour` was passed directly into the feature assembler.
2. StringIndexer converted categorical variables into numerical indices.
3. OneHotEncoder transformed categorical variables into encoded vectors.
4. VectorAssembler combined all processed variables into one feature vector.

The original 12 features were transformed into a final *95-dimensional feature vector*.

The preprocessing pipeline was fitted using the training data and then applied to the testing data.

### 10.3 Handling Class Imbalance

Since Fatal collisions represent only 1.47% of the dataset, class imbalance was addressed using inverse-frequency class weighting.

This approach assigns higher importance to minority-class records during model training without removing or duplicating observations.

Different weighting strengths (Alpha = 0, 0.25, 0.50, 0.75, and 1.00) were tested using Logistic Regression.

Alpha = 0.75 was selected because it provided a reasonable balance between weighted F1-score and the detection of Fatal and Serious collisions.

The experiments showed that increasing class weighting generally improved minority-class recall, although excessive weighting reduced overall accuracy.

### 10.4 Machine Learning Models

Two classification algorithms were implemented and compared.

#### 10.4.1 Multinomial Logistic Regression

The first model was Multinomial Logistic Regression, configured for three-class classification.

The selected configuration used:
- Maximum iterations: 100
- Regularization parameter: 0.01
- Elastic Net parameter: 0.0
- Class weighting strength: Alpha = 0.75
- Standardization: Enabled

The initial and optimized configurations were evaluated to understand the impact of class weighting.

The optimized model achieved:
- Accuracy: 68.00%
- Weighted F1-score: 0.6608
- Macro F1-score: 0.3644
- Fatal recall: 0.3150
- Serious recall: 0.1272

The confusion matrix showed that the model improved the identification of Fatal and Serious collisions compared with the majority-class baseline, although many records were still classified as Slight.

#### 10.4.2 Random Forest Classifier

The second model was Random Forest, selected because it can capture nonlinear relationships and interactions between features.

Hyperparameter tuning was performed using validation data. Three configurations were tested, each containing 40 decision trees, with maximum depths of 8, 12, and 16.

Macro F1-score was used as the main selection metric because it gives equal importance to all three severity classes.

The best configuration was:
- Number of trees: 40
- Maximum depth: 16
- Subsampling rate: 0.7
- Random seed: 42
- Class weighting strength: Alpha = 0.75

The final model achieved:
- Accuracy: 70.83%
- Weighted F1-score: 0.6707
- Macro F1-score: 0.3675
- Fatal recall: 0.2372
- Serious recall: 0.1090

Random Forest achieved slightly better overall classification balance than Logistic Regression, although its ability to identify Fatal collisions was lower.

### 10.5 Model Evaluation and Comparison

The three approaches were evaluated on the same test dataset.

| Metric | Majority Baseline | Logistic Regression | Random Forest |
|---|---:|---:|---:|
| Accuracy | 0.7586 | 0.6800 | 0.7083 |
| Weighted F1 | 0.6544 | 0.6608 | 0.6707 |
| Macro F1 | 0.2876 | 0.3644 | 0.3675 |
| Fatal Recall | 0.0000 | 0.3150 | 0.2372 |
| Serious Recall | 0.0000 | 0.1272 | 0.1090 |

The results demonstrate that accuracy alone is not a reliable evaluation measure for this dataset.

Although the majority baseline achieved the highest accuracy, it failed to identify any Fatal or Serious collisions. Both machine learning models improved minority-class detection.

Random Forest achieved the highest Weighted F1 and Macro F1 scores, while Logistic Regression achieved the highest Fatal and Serious recall among the two trained models.

### 10.6 Visualizations and Their Findings

The notebook includes several visualizations to explain model behavior and compare performance.

#### 10.6.1 Logistic Regression Performance Comparison

![Logistic Regression Performance Comparison](results/mllib/lr_comparison.png)

The comparison chart illustrates the effect of class weighting on Logistic Regression.

The optimized model improved minority-class detection compared with the initial model. However, full inverse-frequency weighting produced excessive false-positive predictions, demonstrating the importance of selecting an appropriate weighting strength.

#### 10.6.2 Impact of Class Weighting

![Impact of Class Weighting](results/mllib/class_weighting_impact_on_model_performance.png)

The class-weighting experiment shows how changing Alpha affects model performance.

As Alpha increases, Fatal and Serious recall improve considerably, while accuracy eventually decreases. Alpha = 0.75 was selected as a compromise between overall performance and minority-class detection.

#### 10.6.3 Logistic Regression Confusion Matrix

![Logistic Regression Confusion Matrix](results/mllib/lr_confusion_matrix.png)

The saved figure shows the **optimized Logistic Regression (alpha = 0.75) confusion matrix**, with counts rather than normalized percentages. The model correctly classified 474 Fatal, 2,965 Serious and 66,438 Slight collisions, corresponding to Fatal recall of 31.50%, Serious recall of 12.72% and Slight recall of approximately 85.23%.

The earlier normalized confusion matrix for the initial fully weighted Logistic Regression (alpha = 1.0) in notebook 10 recorded approximately 63.9% Fatal, 29.8% Serious and 49.5% Slight recall. Those percentages belong to that preliminary configuration, not to the optimized model displayed here. The distinction demonstrates the trade-off between class weighting, minority-class recall and overall accuracy.

#### 10.6.4 Random Forest Confusion Matrix

![Random Forest Confusion Matrix](results/mllib/rf_confusion_matrix.png)

The Random Forest confusion matrix shows the number of correct and incorrect predictions for each class.

The model correctly classified 357 Fatal collisions, 2,540 Serious collisions, and 69,892 Slight collisions.

The largest number of correct predictions belongs to the Slight category, reflecting its dominance in the dataset.

#### 10.6.5 Model Comparison

![Model Comparison](results/mllib/model_comparison.png)

The final comparison chart demonstrates that Random Forest achieved the highest Macro F1 and Weighted F1 scores.

Logistic Regression performed better in Fatal and Serious recall, making the choice between the two models dependent on the evaluation objective. It also had shorter recorded training and prediction times (7.0607 s and 0.5102 s versus 286.9030 s and 11.2952 s for Random Forest). Both models improved macro F1 over the majority baseline, but neither exceeded its accuracy.

#### 10.6.6 Random Forest Feature Importance

![Random Forest Feature Importance](results/mllib/rf_top_features.png)

Feature importance was calculated to identify the variables that contributed most to Random Forest predictions.

The leading features were:

1. Speed limit
2. Hour of collision
3. Urban or rural area categories
4. Light conditions
5. Junction control
6. Road type
7. Junction details
8. First road class

Speed limit and hour had the highest importance values, approximately 0.106 and 0.102, respectively.

These results suggest that road speed limits and collision timing are important predictive variables in the model. However, feature importance represents predictive association and does not establish causation.

### 10.7 Analytical Insights

The analysis produced several important findings:

1. *Class imbalance is a major challenge:* Slight collisions account for approximately 75.79% of the dataset, while Fatal collisions represent only 1.47%.

2. *Accuracy can be misleading:* The majority baseline achieved 75.86% accuracy but failed to identify Fatal and Serious collisions.

3. *Class weighting improves minority-class detection:* Applying class weights allowed Logistic Regression to identify collisions belonging to less frequent severity categories.

4. *Random Forest provides better overall classification balance:* It achieved the highest Macro F1-score (0.3675) and Weighted F1-score (0.6707).

5. *Speed limit and collision timing are important predictive features:* These variables ranked highest in the Random Forest feature-importance analysis.

6. *Serious collisions remain difficult to predict:* Both trained models achieved relatively low recall for this category, indicating that further improvements are necessary.

### 10.8 Recommendations

Based on the machine learning results, the following recommendations are proposed:

1. Continue experimenting with class weighting and other imbalance-handling techniques to improve the identification of Fatal and Serious collisions.

2. Include additional relevant information, such as more detailed weather, vehicle, road, and environmental characteristics, where available.

3. Use Macro F1-score and class-specific recall alongside accuracy when evaluating future models.

4. Consider further hyperparameter tuning and alternative classification algorithms to improve prediction performance.

5. Use the identified important features to guide further investigation into road safety conditions, without treating predictive associations as proof of causation.

### 10.9 Limitations

Several limitations affect the results:

- The dataset is highly imbalanced, making minority-class prediction difficult.
- Both models struggle to identify Serious collisions accurately.
- Fatal predictions have relatively low precision, meaning many predicted Fatal cases are incorrect.
- The selected features may not capture every factor influencing collision severity.
- Logistic Regression may not capture complex nonlinear relationships.
- Feature importance does not establish causal relationships.
- The test data was used in an earlier preliminary evaluation, so it is not a completely untouched final holdout. This limits the strength of generalization claims.

### 10.10 Conclusion

Phase 4 successfully implemented two machine learning classification algorithms using Apache Spark MLlib to predict road collision severity.

The preprocessing pipeline transformed the original dataset into machine-learning-ready features, while class weighting was applied to address the imbalance between severity categories.

Random Forest achieved the best overall Weighted F1 and Macro F1 scores, whereas Logistic Regression achieved better recall for Fatal and Serious collisions.

The results demonstrate the importance of evaluating multiple metrics rather than relying on accuracy alone. Although both models provide useful predictive insights, further improvements in minority-class detection, feature engineering, and independent validation are required before practical deployment.

The final notebook also saves the model comparison results, class-level evaluation metrics, tuning results, and feature importances for reproducibility and further analysis. The exported files are available in [`results/mllib/`](results/mllib/): [model comparison](results/mllib/model_comparison.csv), [Random Forest class metrics](results/mllib/rf_class_metrics.csv), [Random Forest tuning](results/mllib/rf_tuning.csv) and [Random Forest feature importances](results/mllib/rf_feature_importances.csv). These results are exploratory severity classification, not a validated operational prediction system or a causal explanation of crash severity.

## 11. Execution evidence and troubleshooting

- The supplied notebooks preserve execution counts and outputs. The five notebooks that create Spark sessions (04, 05, 07, 08 and 10) include executed `spark.stop()` cells.
- `logs/hadoop/` contains the original job logs, including the main runs, smoke test and no-combiner run. `logs/spark/` contains the RDD and DataFrame benchmark execution summaries.
- `results/benchmark/` contains the combined validation, timing and scalability tables and figures. Each method's `benchmark/` directory contains its timing, performance summary, scalability, validation and environment CSVs.
- `results/mllib/` contains the exported evaluation CSVs and all six ML figures used above.
- `docs/hdfs_final_storage.txt` and `docs/hdfs_final_sizes.txt` document the final HDFS storage.
- If a local path is missing, first check the notebook working directory and the configuration in Section 6.
- For Spark setup errors, check the active kernel, PySpark version and `JAVA_HOME`. Do not mix the Spark 3.5.5 benchmark environment with the Spark 4.0.4 reproduction environment.
- If `hadoop` or `hdfs` is not recognized, launch Jupyter from a terminal with the configured Hadoop installation on `PATH`.
- If Hadoop reports that an output directory already exists, the notebook removes its own job-specific output directory before rerunning. For manual runs, remove only the confirmed disposable output directory using `hdfs dfs -rm -r -f -skipTrash <path>`; do not delete the project input or consolidated storage.
- If a benchmark input fails SHA-256 validation, restore the supplied CSV files or recreate the subsets from the exact same raw snapshot using notebook 03. Do not use a newer dataset release.
- If a reference or comparison file is missing, restore the supplied `results/` files or run the prerequisite notebooks in the order described above.

The saved outputs document the original execution environments. Reproducing them on another machine requires the relevant dependencies and path adjustments; execution times and some ML results may vary with the environment and data partitioning.
