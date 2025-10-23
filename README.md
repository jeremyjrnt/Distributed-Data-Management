# Distributed Data Management

This repository contains all practical work (Assignments), laboratories (Laboratories), and projects (Projects) completed as part of the Distributed Data Management course at Technion.

---

## Table of Contents

1. [Assignments](#assignments)
   - [TB1 - MapReduce and Apache Spark](#tb1---mapreduce-and-apache-spark)
   - [TB2 - K-Means Clustering with PySpark](#tb2---k-means-clustering-with-pyspark)
2. [Laboratories](#laboratories)
   - [Lab1 - JSON to TSV Conversion](#lab1---json-to-tsv-conversion)
   - [Lab2 - MapReduce for TV Data Analysis](#lab2---mapreduce-for-tv-data-analysis)
   - [Lab3 - Apache Spark RDD for Prime-Time Analysis](#lab3---apache-spark-rdd-for-prime-time-analysis)
3. [Projects](#projects)
   - [Project1 - Spam Detection and Popularity Analysis](#project1---spam-detection-and-popularity-analysis)
   - [Project2 - Clustering and Streaming with PySpark](#project2---clustering-and-streaming-with-pyspark)
4. [Technologies Summary](#technologies-summary)

---

## Assignments

### TB1 - MapReduce and Apache Spark

**Files:** `assignment1.ipynb`, `assignment1_mrA.py`, `assignment1_mrB.py`

#### Objectives

Master distributed data processing paradigms using MapReduce (via MRJob) and Apache Spark to analyze television program data.

#### Description

This assignment consists of two main parts:

**Part 1 (Questions A and B) - MapReduce with MRJob:**

- Analysis of TV program data broadcast during prime-time hours (7am-9am)
- Filtering based on complex criteria: specific genres and titles containing particular letters
- Question A: Count program broadcasts meeting the criteria
- Question B: Find the program with maximum score (sum of broadcast count and number of genres)

**Part 2 - Apache Spark:**

- Point system to rank programs based on:
  - Genre points (Sitcom: 7 points, Documentary/Action: 90 points)
  - Duration points (Duration/15)
  - Day points (3 points for Sunday, Tuesday, Thursday, Saturday)
- Filter out specific popular programs (Big Bang Theory, How I Met Your Mother, etc.)
- Calculate total score per program and ranking

#### Methods and Approaches

**MapReduce (MRJob):**

1. **Complex parsing:** `split_properley()` function to handle CSV fields with commas in values
2. **Multi-step pipeline:**
   - Mapper with initialization (`mapper_init`) to skip header
   - Filtering by hour (7am-9am), genres, and letters in title
   - Multi-stage reduction to aggregate data
   - Question B adds reduction steps to find maximum

**Apache Spark:**

1. **RDD transformations:**
   - Using `filter()` with custom lambda functions
   - `withColumn()` to add calculated columns
   - `split()` and `explode()` to manipulate multiple genres
2. **Aggregations:**
   - `groupBy()` and `agg()` to calculate scores
   - `reduceByKey()` to combine points per program
3. **Temporal functions:**
   - `to_timestamp()`, `dayofweek()`, `hour()`, `minute()` to extract temporal components

#### Key Parameters

- **Prime-Time hours:** 7am-9am (70000-90000 in integer format)
- **Filtered genres:** Sitcom, Talk, Politics, Spanish, Community, Martial arts
- **Special letters:** j, q, z (lowercase)
- **Words to exclude:** big, the, bang, theory, almanac, met, mother, your, city, anatomy, game, thrones, guy, family, friends, senate, two
- **Genre scores:** Sitcom (7), Documentary (90), Action (90)
- **Bonus days:** Sunday (1), Tuesday (3), Thursday (5), Saturday (7)

#### Theory

- **MapReduce:** Programming paradigm for parallel processing of large datasets
  - Map phase: transform data into key-value pairs
  - Reduce phase: aggregate values by key
  - Optional combiner for local optimization
- **Apache Spark:** In-memory distributed computing framework
  - RDD (Resilient Distributed Dataset): main abstraction
  - Lazy evaluation: optimization of transformations
  - DAG (Directed Acyclic Graph) for execution

#### Frameworks/Tools

- **MRJob** (Python): MapReduce framework for Hadoop
- **Apache Spark 3.4** with PySpark
- **Pandas** for final visualization
- **Python** with csv, sys modules

---

### TB2 - K-Means Clustering with PySpark

**Files:** `assignment2.ipynb`, `assignment2.py`

#### Objectives

Implement K-Means clustering algorithm from scratch using PySpark to cluster three-dimensional data.

#### Description

Complete implementation of K-Means algorithm using PySpark ML functionalities for clustering numerical data.

#### Methods and Approaches

1. **Data preparation:**

   - `VectorAssembler` to transform columns (_1, _2, _3) into feature vector
   - Convert rows to `Vectors.dense()` for distance calculation
2. **Custom K-Means algorithm:**

   - **Initialization:** Centroids provided as initial parameters
   - **Assignment:** Calculate squared Euclidean distance between each point and all centroids
   - **UDF (User Defined Functions):**
     - `get_distance_udf()`: calculates distances to all centroids
     - `get_min_distance_index_udf()`: finds the index of nearest centroid
   - **Update:** Use `Summarizer.metrics("mean")` to calculate new centroids
   - **Convergence:** Stop when centroids no longer change or after max_iter iterations
3. **Optimizations:**

   - GroupBy to cluster points by cluster
   - Summarizer for efficient mean calculations
   - Convergence check at each iteration

#### Key Parameters

- **k:** 4 clusters
- **max_iter:** 10 maximum iterations
- **Initial centroids:**
  - [5.05, 6.06, 7.07]
  - [3.79, 4.65, 7.31]
  - [3.14, 1.609, 4.20]
  - [8.04, 8.47, 9.09]
- **Distance metric:** Squared Euclidean distance (`Vectors.squared_distance`)

#### Theory

- **K-Means Clustering:**

  - Unsupervised partitioning algorithm
  - Objective: minimize within-cluster variance (Within-Cluster Sum of Squares - WCSS)
  - Iterative process of assignment and update
  - Complexity: O(n × k × i × d) where n=points, k=clusters, i=iterations, d=dimensions
- **Euclidean distance:**

  - Standard metric for measuring similarity
  - Formula: $d(p,q) = \sqrt{\sum_{i=1}^{n}(q_i - p_i)^2}$
  - Squared version used for efficiency (avoids square root)

#### Frameworks/Tools

- **Apache Spark 3.4** with PySpark
- **PySpark ML:**
  - `VectorAssembler`: feature aggregation
  - `Vectors`: vectorial operations
  - `Summarizer`: distributed statistics
- **PySpark SQL:**
  - UDF (User Defined Functions)
  - Custom types (ArrayType, FloatType, IntegerType)
- **findspark** for Spark initialization

---

## Laboratories

### Lab1 - JSON to TSV Conversion

**Files:** `Lab1.ipynb`, `pokedex.tsv`

#### Objectives

Develop a robust converter for JSON data (potentially nested) to TSV (Tab-Separated Values) format with intelligent handling of complex structures.

#### Description

Creation of a generic conversion tool capable of transforming hierarchical JSON data into flat tabular format, with special handling for Pokemon data.

#### Methods and Approaches

1. **Structure analysis:**

   - `get_max_in_keys()`: Determines maximum number of elements in each field to dimension columns
   - Automatic detection of nested dictionaries and lists
2. **Header construction:**

   - `construct_header()`: Dynamically generates column names
   - Dot notation for nested fields (e.g., "stats.hp", "types.0", "types.1")
3. **Structure flattening:**

   - `flatten_dict()`: Recursive function to flatten nested dictionaries/lists
   - Convert hierarchical structures to flat dictionary with dot-separated keys
4. **Special processing:**

   - `extract_metric_value()`: Extract values between parentheses for weight/height
   - `sort_by_name()`: Alphabetically sort Pokemon by name
5. **TSV writing:**

   - Handle missing values (empty strings)
   - Delimiter: tab (\t)
   - Support for single data (dict) and multiple (list)

#### Key Parameters

- **Delimiter:** Tab (\t)
- **Input format:** JSON (list of objects or single object)
- **Output format:** TSV with headers
- **Special fields:** weight, height (extract values between parentheses)

#### Theory

- **JSON data structures:**

  - Hierarchical format with objects ({}) and arrays ([])
  - Theoretically unlimited nesting
  - Dynamic typing
- **TSV format:**

  - Tabular format with tab delimiter
  - Compatible with Excel, databases, analysis tools
  - Simpler than CSV (no comma escaping issues)
- **Data normalization:**

  - Implicit 3NF (Third Normal Form) transformation
  - Loss of hierarchy in favor of flat structure
  - Trade-off: simplicity vs. expressiveness

#### Frameworks/Tools

- **Python standard library:**
  - `json`: JSON parsing and manipulation
  - `csv`: writing delimited files
- **Pandas**: Result verification and visualization

---

### Lab2 - MapReduce for TV Data Analysis

**Files:** `Lab2.ipynb`, `mr_stations_count.py`

#### Objectives

Use MapReduce to analyze TV viewing data and identify the most watched program during prime-time hours on even-numbered channels.

#### Description

Application of MapReduce to process real-time viewing data, with filtering by station number and time range, to determine the most popular programs.

#### Methods and Approaches

1. **CSV parsing:**

   - Use `csv.reader()` module to properly handle CSV fields
   - Extract fields: mso_code, device_id, event_date, event_time, station_num, prog_code
2. **2-step MapReduce pipeline:**

   **Step 1:**

   - **Mapper:**
     - Skip header with `mapper_init()`
     - Filter: even station_num AND hour between 8pm-11pm
     - Emit: (prog_code, 1)
   - **Combiner:** Local count aggregation
   - **Reducer:** Emit: (None, (total_count, prog_code))

   **Step 2:**

   - **Reducer:** `reducer_find_max()` finds program with maximum views
3. **Optimizations:**

   - Combiner to reduce data shuffle
   - None key in reducer to force global aggregation

#### Key Parameters

- **Prime-Time hours:** 8pm-11pm (200000-230000 in HHMMSS format)
- **Filters:**
  - `station_num % 2 == 0` (even numbers only)
  - `20 <= event_hour < 23`
- **Time format:** HHMMSS (6 digits)

#### Theory

- **MapReduce Pattern:**

  - Map-Combiner-Reduce for optimization
  - Implicit shuffle and sort between map and reduce
  - Multi-stage for complex operations (global max)
- **MapReduce optimization:**

  - Combiner reduces network traffic
  - None key forces aggregation on single reducer
  - Trade-off: parallelism vs. global aggregation

#### Frameworks/Tools

- **MRJob**: Python framework for MapReduce
- **Python csv module**: Robust CSV parsing
- **Hadoop** (implicit underlying infrastructure)

---

### Lab3 - Apache Spark RDD for Prime-Time Analysis

**Files:** `Lab3.ipynb`, `view_data_lab3.csv`

#### Objectives

Use Apache Spark with RDDs (Resilient Distributed Datasets) to identify top 5 devices with highest average viewing events during prime-time hours.

#### Description

Analysis of TV viewing data using Spark RDD transformations to calculate per-device averages across multiple days.

#### Methods and Approaches

1. **Loading and preparation:**

   - `sc.textFile()` to load CSV into RDD
   - Filter header with `filter(lambda row: row != header)`
2. **Prime-Time filtering:**

   - `is_prime_time()` function checks if event_time is between 200000-230000
   - `filter()` applies function to all events
3. **Multi-level aggregations:**

   **Day count calculation:**

   ```python
   all_dates -> (date, 1) -> reduceByKey -> total count
   ```

   **Per device-day calculation:**

   ```python
   prime_time_data -> ((device_id, date), 1) -> reduceByKey
   -> (device_id, count) -> reduceByKey (total per device)
   ```
4. **Average calculation:**

   - Divide total events by number of days
   - `map()` to transform to (device_id, average)
5. **Top-K:**

   - `takeOrdered(5, key=lambda x: -x[1])` for top 5 in descending order

#### Key Parameters

- **Prime-Time hours:** 200000-230000 (8pm-11pm)
- **Top-K:** 5 devices
- **Output format:** `{device_id} {average:.1f}`

#### Theory

- **RDD (Resilient Distributed Dataset):**

  - Immutable distributed collection of objects
  - Resilience through lineage (transformation graph)
  - Lazy evaluation: transformations memorized, actions trigger computation
- **RDD transformations:**

  - Narrow: map, filter (no shuffle)
  - Wide: reduceByKey, groupByKey (shuffle required)
  - Actions: collect, count, take, takeOrdered
- **Optimizations:**

  - reduceByKey preferred over groupByKey (combine before shuffle)
  - Avoid collect() on large data
  - takeOrdered() more efficient than sort + take

#### Frameworks/Tools

- **Apache Spark 3.4** with PySpark
- **SparkContext (sc):** Entry point for RDDs
- **SparkSession:** Unified interface
- **Java 8 JDK** (Spark dependency)

---

## Projects

### Project1 - Spam Detection and Popularity Analysis

**Files:** `part1/part1.ipynb`, `part2/part2.ipynb`

#### Objectives

- **Part 1:** Detect malicious records (spam) in TV program data using complex multi-criteria rules
- **Part 2:** Analyze genre popularity by DMA (Designated Market Area) and wealth level

---

#### Part 1 - Spam Detection

##### Description

Identification of suspicious TV programs by applying 7 different filtering conditions across 4 datasets (demographic, daily_program, viewing, reference). Programs meeting at least 4 conditions are considered malicious.

##### Methods and Approaches

1. **Data preparation:**

   - Remove complete duplicates with `dropDuplicates()`
   - Remove partial duplicates on specific keys (household_id, device_id, prog_code)
   - Remove inconsistencies (same device_id with multiple events at same timestamp)
   - Select relevant columns
   - Convert categorical values (income: A→10, B→11, C→12, D→13)
2. **Column transformations:**

   - `split()` and `explode()` for multiple genres
   - `to_timestamp()`, `concat_ws()` to create datetime
   - `dayofweek()`, `hour()`, `minute()` for temporal extraction
   - `lower()`, `contains()` for text search
3. **Apply 7 conditions:**

   **Condition 1:** Devices with average > 5 events/active day

   ```python
   total_events / active_days > 5
   ```

   **Condition 2:** Devices in DMAs containing letter "z"

   ```python
   lower(dma).contains("z")
   ```

   **Condition 3:** Households with < 3 adults AND net_worth > 8

   ```python
   num_adults < 3 AND net_worth > 8
   ```

   **Condition 4:** Programs aired between Friday 6pm and Saturday 7pm

   ```python
   (day_of_week == 6 AND hour >= 18) OR 
   (day_of_week == 7 AND hour < 19)
   ```

   **Condition 5:** Households with >= 8 members

   ```python
   household_size >= 8
   ```

   **Condition 6:** Households with > 3 devices AND income < average

   ```python
   device_count > 3 AND income < avg(income)
   ```

   **Condition 7:** Specific genres

   ```python
   genre IN ('Hydroplane racing', 'Biathlon', 'Snowmobile', 
             'Community', 'Agriculture', 'Music')
   ```
4. **Final aggregation:**

   - `union()` of all prog_codes meeting each condition
   - `groupBy("prog_code").agg(count())` to count conditions
   - `filter(count >= 4)` to identify malicious ones
   - Top 50 in alphabetical order

##### Key Parameters

- **Spam threshold:** 4 out of 7 conditions
- **Result limit:** Top 50 prog_codes
- **Output:** Parquet format

---

#### Part 2 - DMA Popularity Analysis

##### Description

Analysis of TV program genre popularity according to two geographic criteria:

- **Part 2.1:** 10 largest DMAs (by device count)
- **Part 2.2:** 10 wealthiest DMAs (by wealth score)

##### Methods and Approaches - Part 2.1

1. **Large DMA identification:**

   - `groupBy("dma").agg(count("device_id"))` to count devices
   - `orderBy(desc).limit(10)` for top 10
   - Filter out "Unknown" DMAs
2. **Genre explosion:**

   - `split()` and `explode()` to separate multiple genres
   - `distinct()` to avoid duplicates
3. **Popularity counting:**

   - Multiple joins: top_dmas → ref_df → viewing_df → daily_prog_df
   - `groupBy("dma", "genre").agg(count("device_id"))`
4. **Handle missing genres:**

   - `crossJoin()` to create all DMA×Genre combinations
   - `left join` to include non-viewed genres
   - `coalesce(genre_count, 0)` to replace NULL with 0
5. **CSV export:**

   - `clean_filename()` function to clean names (regex, underscores)
   - One CSV file per DMA
   - Format: `project1_part21_{DMA}_931215248.csv`

##### Methods and Approaches - Part 2.2

1. **Wealth score calculation:**

   ```python
   wealth_score = (avg_net_worth / max_net_worth) + 
                  (avg_income / max_income)
   ```

   - Normalization by maximums for scaling [0, 2]
   - `agg(max())` and `agg(avg())` for statistics
2. **Top 10 wealthy DMAs:**

   - `orderBy(wealth_score.desc()).limit(10)`
3. **Select 11 unique genres:**

   - Global list `selected_genres` to avoid duplications
   - UDF `filter_genres_udf` for iterative filtering
   - `collect_list()` to aggregate genres by DMA
   - Sort by descending `wealth_score` to maintain order
4. **Final transformation:**

   - UDF `list_to_string_udf` to convert list → CSV string
   - UDF `clean_dma_udf` to clean DMA names
   - One CSV per DMA with format: `project1_part22_{DMA}_931215248_345812259.csv`

##### Key Parameters

**Part 2.1:**

- **Top DMAs:** 10 largest
- **Genres:** All distinct genres
- **Output:** 10 CSV files (1 per DMA)

**Part 2.2:**

- **Top DMAs:** 10 wealthiest
- **Genres per DMA:** 11 unique genres (non-duplicated across DMAs)
- **Wealth formula:** `(avg_net_worth/max_net_worth) + (avg_income/max_income)`
- **Output:** 10 CSV files (1 per DMA)

##### Theory

- **Data Quality:**

  - Multi-level cleaning (duplicates, inconsistencies, missing values)
  - Data format normalization
- **Join Strategies:**

  - Inner join: dataset intersection
  - Left join: preserve left records
  - Cross join: cartesian product for complete combinations
- **Complex aggregations:**

  - Implicit window functions in groupBy
  - Multi-level aggregations (count, avg, max)
- **UDF Performance:**

  - Costly Python ↔ JVM serialization
  - Prefer native functions when possible
  - Broadcast for shared data

##### Frameworks/Tools

- **Apache Spark 3.4** with PySpark
- **PySpark SQL:**
  - DataFrame API for declarative manipulations
  - Functions: split, explode, coalesce, lit, concat_ws
  - Window functions, UDFs
- **Python:**
  - `re` module for regular expressions
  - Collections for list management

---

### Project2 - Clustering and Streaming with PySpark

**Files:** `project2.ipynb`

#### Objectives

- Segment households into clusters based on demographic characteristics
- Analyze TV viewing preferences specific to each cluster
- Implement streaming pipeline for real-time analysis

---

#### Description

The project is divided into two major parts:

1. **Static analysis:** K-Means clustering on demographic data + station popularity analysis
2. **Dynamic analysis:** Kafka streaming for real-time preference analysis

---

#### Part 1 - Static Data Analysis & Clustering

##### Methods and Approaches

**1. Feature Engineering:**

- **Normalize numerical columns:**

  ```python
  normalized_col = (col - min(col)) / (max(col) - min(col))
  ```

  - Columns: household_size, num_adults, num_generations, length_residence, home_market_value, net_worth, education_highest
  - Window partitioning for distributed min/max calculation
  - Scaling to [0, 1]
- **Encode categorical variables:**

  - `StringIndexer`: convert categories → numerical indices
  - `OneHotEncoder`: indices → sparse one-hot vectors
  - Columns: marital_status, race_code, dwelling_type, home_owner_status, gender_individual
  - ML Pipeline for automation
- **Feature assembly:**

  - `VectorAssembler`: concatenate all vectors into single feature vector
  - Input: one-hot vectors + normalized columns
  - Output: dense/sparse "features" column

**2. Dimensionality reduction (Visualization):**

- **SVD (Singular Value Decomposition):**
  - RDD → RowMatrix conversion
  - `computeSVD(k=2, computeU=True)` for 2D projection
  - Scatter plot visualization with Matplotlib
  - Objective: understand data structure

**3. K-Means Clustering:**

- **Configuration:**

  - k = 8 clusters
  - seed = 7 (reproducibility)
  - `featuresCol = 'features'`
- **Prediction and distance:**

  - `model.transform()` to assign clusters
  - `broadcast_centroids` for optimization
  - UDF `compute_distance()`: calculate `squared_distance` to centroid
  - Added `distance_to_centroid` column

**4. Cluster visualization:**

- **PCA (Principal Component Analysis):**

  - Reduction to 2 principal components
  - `PCA(k=2, inputCol="features", outputCol="pca_features")`
  - Spark → Pandas conversion for plotting
- **Visualization:**

  - Seaborn scatter plot with "Set1" palette
  - Coloring by cluster (hue='prediction')
  - Axes: PCA Component 1 vs PCA Component 2

**5. Subset creation:**

- **Sort by centroid distance:**

  - `Window.partitionBy("prediction").orderBy("distance_to_centroid")`
  - `row_number()` to order within each cluster
- **Subset selection:**

  - **Full subset:** All cluster devices
  - **7ths subset:** `row_number % 7 == 0`
  - **11ths subset:** `row_number % 11 == 0`

**6. Station popularity analysis:**

- **"Diff Rank" metric:**

  ```python
  diff_rank = popularity_cluster - popularity_general
  ```

  - `popularity = (count_station / total_views) * 100`
  - Positive → over-representation in cluster
  - Negative → under-representation
- **Calculations:**

  - General popularity: station count across all data
  - Cluster popularity: join viewing_df with clusters
  - For each cluster and subset: top 10 stations by diff_rank
- **Output:**

  - 8 clusters × 3 subsets = 24 results
  - Descending sort by diff_rank
  - Limit: 10 stations

---

#### Part 2 - Dynamic Data Analysis (Streaming)

##### Methods and Approaches

**1. Kafka Stream configuration:**

```python
spark.readStream
  .format("kafka")
  .option("kafka.bootstrap.servers", "kafka.eastus.cloudapp.azure.com:29092")
  .option("subscribe", "view_data")
  .option("startingOffsets", "earliest")
  .option("maxOffsetsPerTrigger", 50000)
```

- **CSV parsing:** `from_csv()` with predefined schema
- **Decoding:** UTF-8 ("US-ASCII")
- **Backpressure:** 50,000 offsets per micro-batch

**2. First query - Simple counting:**

- Query: `groupBy("event_date").count()`
- Output mode: "complete" (full result each batch)
- Format: "memory" (temporary table `num_viewing`)
- Monitoring loop: 10 iterations × 5 seconds
- `queryName` for SQL querying

**3. Second query - Popularity analysis:**

- **Micro-batch processing:**

  - `foreachBatch(process_batch)` for custom logic
  - Global variable `batch_count` for counter
- **Add zero to household_id:**

  ```python
  concat(lit('0'), col('household_id'))
  ```

  - Normalization for join with static data
- **Pipeline identical to static analysis:**

  - Join with `df_7ths` (7th subset)
  - Calculate general and per-cluster popularity
  - Diff rank for each cluster
  - Top 10 stations
- **Automatic stop:**

  - Condition: `batch_count >= 3`
  - Graceful stop with `streaming_query.stop()`

---

#### Key Parameters

**Clustering:**

- **K:** 8 clusters
- **Seed:** 7
- **Normalized features:** 7 numerical
- **Encoded features:** 5 categorical → ~20-30 dimensions after one-hot
- **PCA components:** 2 (visualization)
- **SVD components:** 2 (visualization)

**Subsets:**

- **Full:** 100% of households per cluster
- **7ths:** ~14.3% (1/7)
- **11ths:** ~9.1% (1/11)

**Streaming:**

- **Kafka server:** kafka.eastus.cloudapp.azure.com:29092
- **Topic:** "view_data"
- **Offsets per trigger:** 50,000
- **Starting offsets:** "earliest"
- **Batches processed:** 3 (with automatic stop)
- **Output mode:** Complete (query 1), Append (query 2 implicit)

**Metrics:**

- **Diff Rank:** `(count_cluster/total_cluster - count_global/total_global) × 100`
- **Top-K:** 10 stations

---

#### Theory

**1. Machine Learning:**

- **Min-Max Normalization:**

  - Scaling to [0, 1]
  - Avoids domination of large-scale features
  - Formula: $x' = \frac{x - min}{max - min}$
- **One-Hot Encoding:**

  - Transform categories → binary vectors
  - Avoids artificial ordinality
  - Sparse format for memory efficiency
- **K-Means Clustering:**

  - Partitioning algorithm
  - Objective: minimize WCSS (Within-Cluster Sum of Squares)
  - $WCSS = \sum_{i=1}^{k}\sum_{x \in C_i}||x - \mu_i||^2$
- **SVD (Singular Value Decomposition):**

  - Factorization: $A = U\Sigma V^T$
  - U: orthogonal matrices (left eigenvectors)
  - Optimal dimensionality reduction (maximum variance)
- **PCA (Principal Component Analysis):**

  - Linear projection
  - Components: directions of maximum variance
  - Preserves global data structure

**2. Streaming:**

- **Micro-batch processing:**

  - Divide stream into small batches
  - Batch processing with controlled latency
  - Trade-off: latency vs. throughput
- **Structured Streaming:**

  - DataFrame abstraction for streams
  - Identical semantics to batch
  - Guarantees: exactly-once, fault-tolerance
- **Kafka Integration:**

  - Automatic offset management
  - Backpressure with maxOffsetsPerTrigger
  - Checkpointing for recovery

**3. Join Strategies:**

- **Stream-Static Join:**
  - Stream enriched with static data
  - Broadcast join if static data small
  - No windowing necessary for static

---

#### Frameworks/Tools

**Apache Spark:**

- **Spark ML:**

  - `StringIndexer`, `OneHotEncoder`
  - `VectorAssembler`
  - `KMeans`
  - `PCA`
  - `Pipeline` for workflows
- **Spark MLlib:**

  - `RowMatrix` for SVD
  - `Vectors` for vectorial operations
- **Structured Streaming:**

  - `readStream`, `writeStream`
  - `foreachBatch`
  - Kafka source

**Visualization:**

- **Matplotlib:** Scatter plots, charts
- **Seaborn:** Advanced statistical visualizations
- **Pandas:** Data manipulation for plotting

**Kafka:**

- **Broker:** kafka.eastus.cloudapp.azure.com:29092
- **Consumer:** Spark Structured Streaming
- **Topic:** view_data

**Python:**

- **os, time:** System utilities
- **UDFs:** Distributed custom logic
- **Broadcast variables:** Memory optimization

---

## Technologies Summary

### Distributed Processing Frameworks

| Framework              | Version  | Usage                          |
| ---------------------- | -------- | ------------------------------ |
| **Apache Spark** | 3.4      | All TBs, Lab 3, Projects 1 & 2 |
| **PySpark**      | 3.4      | Python interface for Spark     |
| **MRJob**        | Latest   | TB1, Lab2 (MapReduce)          |
| **Hadoop**       | Implicit | Infrastructure under MRJob     |

### Spark Libraries

| Module                      | Usage                                                                 |
| --------------------------- | --------------------------------------------------------------------- |
| **PySpark SQL**       | DataFrames, transformations, aggregations                             |
| **PySpark ML**        | K-Means, PCA, VectorAssembler, StringIndexer, OneHotEncoder, Pipeline |
| **PySpark MLlib**     | SVD, RowMatrix, Vectors                                               |
| **PySpark Streaming** | Structured Streaming, Kafka integration                               |

### Data Processing

| Tool                  | Usage                                  |
| --------------------- | -------------------------------------- |
| **Pandas**      | Visualization, post-Spark manipulation |
| **NumPy**       | Implicit in vectorial calculations     |
| **CSV module**  | Robust CSV parsing                     |
| **JSON module** | JSON parsing/manipulation (Lab1)       |

### Streaming & Messaging

| Technology                     | Usage                       |
| ------------------------------ | --------------------------- |
| **Apache Kafka**         | Streaming source (Project2) |
| **Structured Streaming** | Real-time processing        |

### Visualization

| Library              | Usage                               |
| -------------------- | ----------------------------------- |
| **Matplotlib** | Scatter plots, basic charts         |
| **Seaborn**    | Advanced statistical visualizations |

### Environment & Infrastructure

| Tool                       | Usage                               |
| -------------------------- | ----------------------------------- |
| **Jupyter Notebook** | Interactive development environment |
| **Google Colab**     | Cloud execution (some assignments)  |
| **Java 8 JDK**       | Spark runtime                       |
| **findspark**        | Spark initialization in notebooks   |

### Programming Languages

| Language           | Usage                          |
| ------------------ | ------------------------------ |
| **Python 3** | Main language for all analyses |
| **SQL**      | Queries with Spark SQL         |
| **Scala**    | Implicit (Spark backend)       |

### Data Formats

| Format            | Usage                        |
| ----------------- | ---------------------------- |
| **CSV**     | Main input/output            |
| **TSV**     | Lab1 output                  |
| **JSON**    | Lab1 input, configurations   |
| **Parquet** | Optimized storage (Projects) |

### Concepts and Paradigms

- **MapReduce:** Distributed parallel processing paradigm
- **RDD (Resilient Distributed Dataset):** Base Spark abstraction
- **DataFrame API:** Structured Spark abstraction
- **Lazy Evaluation:** Transformation optimization
- **DAG (Directed Acyclic Graph):** Spark execution graph
- **Shuffle:** Data redistribution between nodes
- **Partitioning:** Data division for parallelism
- **Broadcasting:** Optimization for small shared data
- **UDF (User Defined Functions):** Distributed custom functions
- **Window Functions:** Partition-based calculations
- **Streaming:** Continuous data processing

---

## Skills Developed

1. **Large-scale data processing** with Spark and MapReduce
2. **Distributed Machine Learning** (K-Means, PCA, SVD)
3. **Real-time streaming** with Kafka and Structured Streaming
4. **Distributed query optimization**
5. **Feature Engineering** for ML
6. **Data Quality** and data cleaning
7. **Complex data visualization**
8. **ML Pipeline** with Spark ML
9. **Functional programming** with RDD/DataFrame transformations
10. **Exploratory data analysis** at large scale
