# Part 2 · Project report

## Executive summary

This project analyzes 2015 US flight data using Apache Spark and PySpark to identify patterns in flight delays across airlines, airports, states, months, and departure hours. The results show substantial differences in delay rates between airlines and airports. Late-aircraft and airline-related problems are major contributors to delay minutes, while the performance experiment demonstrates that parallel processing and Parquet storage can significantly reduce execution time.

## Phase A: main findings (Tasks 1–7)

### Task 1 · Load and clean

| **Question** | **Answer** |
|---|---|
| Rows before cleaning | 5,819,415 |
| Rows after cleaning | 5,714,008 |
| Nulls in `ARRIVAL_DELAY` | 105,071 |
| Cancelled flights / diverted flights | 89,884 / 15,187 |
| Why do these flights have no arrival delay? | Cancelled flights did not complete their scheduled journey. Diverted flights did not arrive at their originally scheduled destination, so their normal arrival delay may not be available or meaningful. |

We removed cancelled and diverted flights before carrying out the delay analysis. We also created two new columns:

- `DEP_HOUR`: the scheduled departure hour, extracted from `SCHEDULED_DEPARTURE`.
- `label`: a binary variable equal to 1 when `ARRIVAL_DELAY` is at least 15 minutes, and 0 otherwise.

This label was used to calculate the proportion of delayed flights in the following tasks.

### Task 2 · Select, filter and sort

**The 10 flights with the longest arrival delay**

*Paste the exact output of your top 10 longest-delay query here. Keep the columns and values exactly as shown in your notebook.*

| **Question** | **Answer** |
|---|---|
| Flights that left Atlanta (`ATL`) in July / of which delayed | 33,584 / 6,756 |
| Number of different origin airports | 628 |
| Why is it larger than the number of rows of `airports.csv`? | The flights dataset contains some airport codes that are missing from the airport reference table. The datasets also use different airport code formats in some cases, including numeric FAA identifiers and IATA codes. |

### Task 3 · Aggregate with groupBy

**Airline table, from the most to the least punctual**

| **Airline** | **Flights** | **Average delay (min)** | **Delay rate** |
|---|---:|---:|---:|
| Hawaiian Airlines (HA) | 76,041 | 2.02 | 11.3% |
| Alaska Airlines (AS) | 171,439 | -0.98 | 13.0% |
| Delta Air Lines (DL) | 870,275 | 0.19 | 13.6% |
| American Airlines (AA) | 712,935 | 3.45 | 18.3% |
| SkyWest Airlines (OO) | 576,814 | 5.85 | 18.7% |
| US Airways (US) | 194,223 | 3.71 | 18.8% |
| Southwest Airlines (WN) | 1,242,403 | 4.37 | 19.0% |
| Virgin America (VX) | 61,248 | 4.74 | 19.2% |
| Atlantic Southeast Airlines (EV) | 554,752 | 6.59 | 19.7% |
| United Airlines (UA) | 507,762 | 5.43 | 20.6% |
| American Eagle Airlines (MQ) | 278,791 | 6.46 | 21.7% |
| JetBlue Airways (B6) | 262,042 | 6.68 | 22.6% |
| Frontier Airlines (F9) | 90,090 | 12.50 | 26.2% |
| Spirit Airlines (NK) | 115,193 | 14.47 | 29.7% |

**The 10 busiest origin airports**

| **Airport** | **Departures** | **Delay rate** |
|---|---:|---:|
| ATL | 343,506 | 16.4% |
| ORD | 276,554 | 24.1% |
| DFW | 232,647 | 21.7% |
| DEN | 193,402 | 22.4% |
| LAX | 192,003 | 21.0% |
| PHX | 145,552 | 18.8% |
| SFO | 145,491 | 20.3% |
| IAH | 144,019 | 21.3% |
| LAS | 131,937 | 20.6% |
| MSP | 111,055 | 16.4% |

Hawaiian Airlines had the lowest delay rate (11.3%), while Spirit Airlines had the highest (29.7%). Southwest Airlines operated the most flights, with more than 1.24 million departures. Among the ten busiest airports, Chicago O'Hare (ORD) had the highest delay rate (24.1%), while Atlanta (ATL) and Minneapolis (MSP) had the lowest (16.4%). This shows that having the highest traffic volume does not necessarily mean having the highest delay rate.

### Task 4 · Join tables

**Airline table with names**

The airline statistics were joined with `airlines.csv` using the airline IATA code.

| **Code** | **Airline name** | **Flights** | **Average delay (min)** | **Delay rate** |
|---|---|---:|---:|---:|
| HA | Hawaiian Airlines Inc. | 76,041 | 2.02 | 11.3% |
| AS | Alaska Airlines Inc. | 171,439 | -0.98 | 13.0% |
| DL | Delta Air Lines Inc. | 870,275 | 0.19 | 13.6% |
| AA | American Airlines Inc. | 712,935 | 3.45 | 18.3% |
| OO | Skywest Airlines Inc. | 576,814 | 5.85 | 18.7% |
| US | US Airways Inc. | 194,223 | 3.71 | 18.8% |
| WN | Southwest Airlines Co. | 1,242,403 | 4.37 | 19.0% |
| VX | Virgin America | 61,248 | 4.74 | 19.2% |
| EV | Atlantic Southeast Airlines | 554,752 | 6.59 | 19.7% |
| UA | United Air Lines Inc. | 507,762 | 5.43 | 20.6% |
| MQ | American Eagle Airlines Inc. | 278,791 | 6.46 | 21.7% |
| B6 | JetBlue Airways | 262,042 | 6.68 | 22.6% |
| F9 | Frontier Airlines Inc. | 90,090 | 12.50 | 26.2% |
| NK | Spirit Air Lines | 115,193 | 14.47 | 29.7% |

**The five states with the highest share of delayed flights (at least 10,000 flights)**

| **State** | **Flights** | **Delay rate** |
|---|---:|---:|
| IL | 369,479 | 23.5% |
| MD | 84,329 | 22.6% |
| CO | 212,126 | 22.2% |
| NY | 237,916 | 21.8% |
| NJ | 104,639 | 21.6% |

| **Question** | **Answer** |
|---|---|
| Origin codes of `flights.csv` missing from `airports.csv` (`left_anti`) | 306 unmatched numeric origin airport codes |
| In which month are they? | October (month 10) |
| Number of flights with unmatched codes | 482,878 |

The ranking confirms that Spirit Airlines had the highest average arrival delay, while Alaska Airlines had the lowest.

This operation demonstrates how Window Functions can calculate rankings across related rows without grouping all the results into a single record.

In this case, the ranking is applied to the 14 airline-level average results rather than to the millions of individual flight records.

### 7. Performance Evaluation — CSV versus Parquet

The performance evaluation aimed to compare the efficiency of CSV and Parquet formats when processing the flight dataset.

#### 7.1 Conversion to Parquet

The original flight dataset was converted from CSV into Parquet format.

Both formats were checked to verify that they contained the same number of records:

- CSV: 5,819,079 records.
- Parquet: 5,819,079 records.

This confirms that the conversion preserved the number of records.

The conversion itself took 23.75 seconds.

#### 7.2 Benchmark Methodology

We compared two Spark execution configurations:

- **local[1]:** Spark uses one local execution thread.
- **local[*]:** Spark uses all available local CPU cores.

For each configuration, we tested the same processing operation using CSV and Parquet.

The benchmark included reading the data, applying the same cleaning conditions, calculating the average arrival delay, and forcing execution to obtain the processing time.

Each test was repeated three times, and the average execution time was calculated.

#### 7.3 Benchmark Results

| Data format | Spark configuration | Average execution time |
|---|---|---:|
| CSV | local[1] | 21.21 seconds |
| Parquet | local[1] | 1.20 seconds |
| CSV | local[*] | 6.04 seconds |
| Parquet | local[*] | 0.69 seconds |

#### 7.4 Interpretation

The results demonstrate that Parquet was considerably faster than CSV for the selected workload.

Compared with CSV:

- Parquet was approximately 94.3% faster using local[1].
- Parquet was approximately 88.6% faster using local[*].

Using all available CPU cores also improved execution time for both file formats.

The fastest tested configuration was Parquet with local[*], which completed the operation in an average of 0.69 seconds.

The CSV-to-Parquet conversion took 23.75 seconds. This conversion time is separate from the benchmark, which measures subsequent processing operations.

A screenshot of the Spark Web UI was also saved to provide evidence of Spark execution, including completed jobs, stages, and tasks.

These measurements depend on the tested computer, workload, caching, and system conditions. Results may vary on other machines.

### 8. Project Organization and Execution

The project is organized around two main files:

**1. FlightDelay.ipynb — Jupyter Notebook**

The notebook is used for interactive development, data exploration, cleaning, analysis, visualization, and interpretation.

It also demonstrates the use of the DataFrame API, Spark SQL, and Window Functions.

**2. subject_job.py — Standalone Python Script**

The standalone script contains the main processing workflow. It configures the Spark environment, loads the datasets, cleans the flight records, performs the main analyses, exports the results, and stops the Spark session.

The project also contains the original datasets, generated Parquet data, analysis outputs, and Spark UI evidence.

The raw CSV datasets are stored locally in the data directory and are not intended to be uploaded to the GitHub repository.

### 9. Conclusion

This first part of the project demonstrates how Apache Spark and PySpark can be used to process and analyze a large flight dataset containing more than 5.8 million records.

The data preparation stage allowed us to examine missing values and create a cleaned dataset suitable for the main arrival-delay analyses.

The analytical results revealed differences between airlines, variations in delays throughout the year, and differences in average delays across origin airports. The investigation of recorded delay causes also highlighted the importance of distinguishing between the number of affected flights, total delay duration, and average delay duration.

The project further demonstrated three important Spark techniques: the DataFrame API, Spark SQL, and Window Functions.

Finally, the performance evaluation showed that Parquet combined with parallel local execution was the fastest configuration in our tests.

Overall, this project illustrates how Big Data technologies can support large-scale data preparation, analysis, visualization, and performance evaluation.