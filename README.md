# UK Road Safety Analytics | Big Data Analytics Final Project

## 1. Project overview

This project analyses reported road traffic collisions in Great Britain during 2021–2025. It combines dataset profiling, Hadoop HDFS storage, PySpark preprocessing, exploratory data analysis, distributed processing benchmarks and PySpark MLlib classification to identify patterns associated with collision severity and support evidence-based road safety recommendations.

The problem definition, five analytical questions and Five Vs discussion are available in [project_definition.md](project_definition.md). The analytical questions cover temporal patterns, geographic patterns, road and environmental conditions, vehicle and driver characteristics, and casualty vulnerability.

## 2. Dataset

**Dataset:** Department for Transport (DfT), Road Safety Open Data – latest five-year collision, vehicle and casualty files used in this project (2021–2025).

**Official source:** [Road Safety Open Data (GOV.UK)](https://www.gov.uk/government/statistical-data-sets/road-safety-open-data).

| Table | Raw rows | Raw columns | Cleaned columns | Raw size (bytes) |
|---|---:|---:|---:|---:|
| Collisions | 513,801 | 44 | 54 | 97,669,586 |
| Vehicles | 937,265 | 32 | 33 | 103,660,310 |
| Casualties | 652,821 | 24 | 25 | 53,685,509 |
| **Total** | **2,103,887** | | | **255,015,405** |

The raw CSV files total approximately **255.02 MB (243.20 MiB)**. The sum of rows includes three related tables, not 2,103,887 distinct collisions. The tables are related by `collision_index`; vehicle-level joins involving casualties also use `vehicle_reference` where needed.

The submission includes the original CSV files, benchmark subsets and cleaned Parquet datasets under `data/`. No additional download is necessary to use the supplied snapshot. If restoring missing raw files, use the same five-year snapshot; a newer release from the official website may not match the benchmark hashes. The original project download reference is [Google Drive – Raw Datasets](https://drive.google.com/drive/folders/1t70sS1lZ2XzOpe8lJcERM-wc-YxyVbFw?usp=sharing); access to this link is not needed for the supplied archive.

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
│   └── road_safety_mappings/         # Code-to-label lookup tables
└── logs/
    ├── hadoop/
    └── spark/
```

The EDA visualizations, ML model comparisons, confusion matrices and feature importance chart are preserved in the executed notebooks. The ML notebook also contains code to export its results and model artifacts; those generated files are not separately included in this archive.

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

Open a terminal in the extracted `repo/` directory. Python 3.11 and Java 17 are a recommended starting point for local Spark reproduction. Hadoop 3.2.4 with Java 8 was used for the original MapReduce experiment; use the Java version appropriate for the selected Hadoop installation.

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

For a full reproduction, run 01–05 in order; then 06–08; then 09. Notebook 10 can run independently once the cleaned collisions data is available. The benchmark methods use equivalent raw inputs for T1, while EDA and ML use the cleaned data. The supplied raw, benchmark and cleaned files also allow the relevant notebooks to run without recreating every preceding output.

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

The notebook can locate a Streaming JAR under `HADOOP_HOME` if its original path is absent. The notebook tests the mapper/reducer, uploads the inputs to HDFS, submits the streaming jobs, verifies results against Pandas, records job counters and timings, and runs the combiner comparison. It deletes existing job-specific output directories before rerunning those jobs; use dedicated project HDFS paths.

To recreate the integrated storage on a new HDFS installation, upload the three raw CSVs from `data/` to `/bda_project/raw`, `data/benchmark/` (including `related/`) to `/bda_project/benchmark`, and the three Parquet directories to `/bda_project/processed`. Copy each method's `benchmark/T1_100000.csv`, `benchmark/T1_250000.csv` and `T1_full.csv` to its matching HDFS results subdirectory. Use `hdfs dfs -mkdir -p` and `hdfs dfs -put` for these uploads, followed by `hdfs dfs -ls -R /bda_project` and `hdfs dfs -du -h /bda_project` to document the restored layout. On Windows, a local `file:///D:/...` source URI from a path without spaces can be used if Hadoop cannot resolve the original local path.

## 8. Distributed processing and performance evaluation

The common benchmark task (T1) counts recorded collisions by `collision_year`, `speed_limit` and `collision_severity` after filtering the year to 2021–2025, speed limit to positive values and severity to codes 1, 2 or 3. Pandas also implements additional analytical tasks T2–T4, which are not part of the four-method T1 timing comparison.

All four methods use the same three T1 input scopes: 100,000 rows, 250,000 rows and the full collision file (513,801 rows). The samples contain the first N collision rows; related subsets used by the additional Pandas tasks contain matching collision identifiers. Input files are verified against the recorded SHA-256 inventory.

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

![Execution time by input size](results/benchmark/execution_time_bar_chart.png)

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

The combiner reduced the number of records sent to the reducer and the amount of shuffled data by approximately 99.96%.

The execution time was also slightly lower with the combiner. However, the timing comparison is based on one run per configuration and should not be treated as a definitive performance improvement.

## Benchmark Limitations

Several factors should be considered when interpreting the benchmark results:

- The methods were executed on different machines and software environments.
- Hadoop uses HDFS and YARN, while the other methods use local storage.
- Spark startup and warm-up times are excluded from the measured execution times.
- Hadoop execution times include job submission and related overhead.
- Timing boundaries differ between the processing methods.
- The benchmark subsets contain the first N rows rather than randomly selected records.
- The full collisions dataset is relatively small for distributed processing frameworks.
- Each main benchmark was repeated three times per input size.
- The Hadoop combiner comparison was performed once per configuration.

Therefore, the results describe performance under the tested conditions rather than an absolute ranking of the four processing methods.

## Logs and Results

- `logs/hadoop/` - one UTF-8 execution log per Hadoop job (`T1_{combiner|nocombiner}_{scope}_run{n}.log`) and the notebook log.
- `logs/spark/` - execution logs and summaries of the PySpark RDD and DataFrame notebooks.
- `logs/spark/t1_pyspark_dataframe.log` - DataFrame execution summary, including environment information, input verification, execution times and validation results.
- `results/<method>/benchmark/` - per-method `*_timings.csv`, `*_performance_summary.csv`, `*_scalability.csv`, `*_validation.csv` and `*_environment.csv`.
- `results/dataframe/` - DataFrame processing results, benchmark tables and scalability visualization.
- `results/benchmark/` - combined benchmark tables, correctness checks, execution time charts, scalability comparison and Hadoop combiner analysis.
- `docs/hdfs_storage.md` - HDFS layout, commands and screenshots.

## Troubleshooting

- **`hadoop` is not recognized in the notebook:** Jupyter was not started from a terminal where Hadoop works. Restart Jupyter from that terminal.
- **HDFS is not reachable:** start the NameNode and DataNode first (`start-dfs`).
- **`Output directory ... already exists`:** Hadoop refuses to overwrite. Notebook 06 deletes the directory before each run; for manual runs use `hdfs dfs -rm -r -f -skipTrash <path>`.
- **`SHA-256 MISMATCH`:** the input differs from the one used in the Pandas benchmark. Re-create the subsets with notebook 03 or download the raw file again.
- **Spark cannot start on Windows:** check `JAVA_HOME`, the installed Java version and the PySpark configuration. Check `HADOOP_HOME` and `winutils.exe` if required by the environment. Use Python 3.10 or 3.11 with `pyspark==3.5.5`.
- **Benchmark reference files are missing:** run notebooks 02 and 03 or restore the required Pandas reference results.
- **Benchmark analysis files are missing:** make sure the benchmark outputs from Pandas, Hadoop MapReduce, PySpark RDD and PySpark DataFrame are available before running notebook 09.
- **Relative path errors:** make sure the notebooks remain inside the `notebooks/` directory and that the working directory is configured correctly.


## Advanced Analytics (PySpark MLlib)

This phase focuses on predicting road collision severity using PySpark MLlib.

Two machine learning classification algorithms were implemented and compared:
- Multinomial Logistic Regression
- Random Forest

The preprocessing pipeline included handling missing values, encoding categorical features, assembling feature vectors, and addressing class imbalance using class weights.

The models were evaluated using Accuracy, Precision, Recall, Weighted F1-score, Macro F1-score, and confusion matrices.

**Main Results:**
- Random Forest achieved a weighted F1-score of 0.6707.
- Logistic Regression achieved a Fatal collision recall of 0.3150.
- Random Forest achieved the highest Macro F1-score of 0.3675.
- Class weighting improved the detection of minority severity classes compared with the majority-class baseline.

The results, model comparisons, evaluation metrics, and feature importances were saved for further analysis and reporting.
