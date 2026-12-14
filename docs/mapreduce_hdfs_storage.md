# HDFS Storage Structure

This document describes how the collision data used by the Hadoop MapReduce benchmark (Task T1) is stored in HDFS. The text listing produced by the notebook is saved in [`hdfs_storage_structure.txt`](hdfs_storage_structure.txt). The screenshots are in the [`hdfs_storage/`](hdfs_storage/) folder and come from the NameNode web UI (`Utilities → Browse the file system`).

## 1. Setup

| Item | Value |
|---|---|
| Hadoop version | 3.2.4 (single-node, pseudo-distributed) |
| File system | HDFS, with YARN running the jobs |
| DataNodes | 1 (`127.0.0.1:9866`) |
| Block size | 128 MB (default) |
| Replication factor | 1 (only one DataNode is available) |
| Owner / group | `pc` / `supergroup` |

HDFS and YARN are started with `start-dfs` and `start-yarn`.

## 2. Directory layout

```
/
├── member4/
│   ├── input/
│   │   ├── collisions_100000.csv     18.23 MB
│   │   ├── collisions_250000.csv     45.6 MB
│   │   └── collisions_full.csv       93.14 MB
│   └── output/
│       ├── T1_combiner_100000_run1 ... run3  (+ runsmoke, the warm-up job)
│       ├── T1_combiner_250000_run1 ... run3
│       ├── T1_combiner_full_run1   ... run3
│       └── T1_nocombiner_full_run1
└── tmp/                              YARN staging files (/tmp/hadoop-yarn/staging)
```

- **`/member4/input`** holds the three input files of the benchmark: the first 100,000 rows, the first 250,000 rows and the full collisions file. They are the same files used by the Pandas and PySpark benchmarks, so all methods read identical data.
- **`/member4/output`** holds one output directory per job. Hadoop refuses to write into an existing directory, so the notebook deletes a run's directory before starting it. Each directory contains `_SUCCESS` and `part-00000` (one reducer, so one result file).
- **`/tmp`** is created by YARN for job staging and is not part of the project data.

Each input file is smaller than one 128 MB block, so each is stored as a single block. This means the benchmark splits come from Hadoop's input splits, not from multiple HDFS blocks.

## 3. Screenshots

### 3.1 Root directory

![HDFS root directory](hdfs_storage/directories.png)

### 3.2 `/member4`

![HDFS /member4 directory](hdfs_storage/member4.png)

### 3.3 `/member4/input`

![HDFS /member4/input directory](hdfs_storage/member4_input.png)

### 3.4 `/member4/output`

![HDFS /member4/output directory](hdfs_storage/member4_output.png)

## 4. Commands used

The notebook `06_hadoop_mapreduce.ipynb` runs these commands automatically. They can also be run by hand from PowerShell or `cmd`.

```bash
# create the directories
hdfs dfs -mkdir -p /member4/input /member4/output

# upload the three input files
hdfs dfs -put -f data/benchmark/collisions_100000.csv /member4/input/collisions_100000.csv
hdfs dfs -put -f data/benchmark/collisions_250000.csv /member4/input/collisions_250000.csv
hdfs dfs -put -f data/dft-road-casualty-statistics-collision-last-5-years.csv /member4/input/collisions_full.csv

# check the structure and the sizes
hdfs dfs -ls -R -h /member4
hdfs dfs -du -h /member4/input

# size of one file in bytes (compared with the local file)
hdfs dfs -du -s /member4/input/collisions_full.csv

# read the result of a job
hdfs dfs -cat /member4/output/T1_combiner_full_run1/part-00000

# remove an old output directory before re-running a job
hdfs dfs -rm -r -f -skipTrash /member4/output/T1_combiner_full_run1

# cluster status (capacity, live DataNodes, replication)
hdfs dfsadmin -report
```

After each upload the notebook checks that the size of the HDFS file is identical to the size of the local file.

## 5. Notes

- Replication is 1 because the cluster has a single DataNode. On a real cluster the default of 3 would be used.
- The NameNode web UI is at `http://localhost:9870`, and the YARN ResourceManager UI is at `http://localhost:8088`.
- Only the collisions table is stored in HDFS, since Task T1 uses only that table.
