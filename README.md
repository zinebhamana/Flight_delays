# Flight Delays Analysis Using Apache Spark
## Part 1 — Data Preparation, Analysis, and Performance Evaluation

### 1. Introduction

The objective of this project is to analyze flight delays in the United States during 2015 using Apache Spark and PySpark.

The project is based on the 2015 US Department of Transportation Flight Delays dataset, which contains information about millions of flights, including departure and arrival delays, airlines, airports, cancellations, diversions, and recorded causes of delays.

The main objectives are to explore and prepare the datasets, identify flight-delay patterns, compare airline and airport performance, investigate the main recorded causes of delays, and evaluate Spark performance using different data formats and execution configurations.

The project demonstrates several Big Data processing techniques, including the DataFrame API, Spark SQL, and Window Functions.

### 2. Dataset Description

The project uses three CSV datasets:

| Dataset | Description | Number of records |
|---|---|---:|
| flights.csv | Flight information, delays, cancellations, and diversions | 5,819,079 |
| airlines.csv | Airline codes and corresponding names | 14 |
| airports.csv | Airport codes, names, and geographical information | 322 |

The main dataset, flights.csv, contains 31 columns describing different aspects of flight operations.

The most important attributes used in this project include:

- **DEPARTURE_DELAY:** Difference between the actual and scheduled departure time, in minutes.
- **ARRIVAL_DELAY:** Difference between the actual and scheduled arrival time, in minutes.
- **AIRLINE:** Code identifying the airline.
- **ORIGIN_AIRPORT:** Code identifying the departure airport.
- **DESTINATION_AIRPORT:** Code identifying the destination airport.
- **CANCELLED:** Indicates whether a flight was cancelled.
- **DIVERTED:** Indicates whether a flight was diverted.

All three datasets were successfully loaded into PySpark DataFrames for further processing and analysis.

### 3. Technologies and Development Environment

The project was developed using the following technologies:

| Technology | Version / Purpose |
|---|---|
| Java JDK | 17 |
| Python | 3.11 |
| Apache Spark / PySpark | 3.5.10 |
| Pandas | 2.3.3 |
| PyArrow | 12.0.1 |
| Jupyter Notebook | Interactive development and analysis |
| Matplotlib | Data visualization |

PySpark was used to process the large flight dataset, while Pandas and Matplotlib were used to prepare and visualize smaller aggregated results.

The Spark application was executed locally using the available CPU cores.

### 4. Data Exploration and Preparation

#### 4.1 Dataset Exploration

The first step consisted of loading the three datasets into Spark DataFrames and examining their structure and contents.

The original flight dataset contains 5,819,079 records and 31 columns. Initial exploration helped identify the available attributes, understand their data types, and determine which information was relevant to the analysis.

#### 4.2 Missing-Value Analysis

Before cleaning the data, we examined missing values across the columns of the flight dataset.

Some important results are presented below:

| Column | Number of missing values |
|---|---:|
| TAIL_NUMBER | 14,721 |
| DEPARTURE_DELAY | 86,153 |
| ARRIVAL_DELAY | 105,071 |
| ELAPSED_TIME | 105,071 |
| CANCELLATION_REASON | 5,729,195 |
| Each recorded delay-cause column | 4,755,640 |

The analysis also identified:

- 89,884 cancelled flights.
- 15,187 diverted flights.

Missing values do not necessarily indicate incorrect data. For example, cancellation reasons are generally only available for cancelled flights. Similarly, delay-cause information may be missing when no cause has been recorded.

For this reason, we did not remove every record containing a missing value. Instead, we selected the records according to the requirements of each analysis.

This step helped us understand the quality of the dataset and determine an appropriate cleaning strategy.

#### 4.3 Data Cleaning

For the main arrival-delay analysis, we created a cleaned dataset by applying three conditions:

1. The arrival delay must be available.
2. The flight must not have been cancelled.
3. The flight must not have been diverted.

The cleaning results were:

| Description | Number of records |
|---|---:|
| Original dataset | 5,819,079 |
| Cleaned dataset | 5,714,008 |
| Removed records | 105,071 |

After cleaning, the resulting dataset contained 5,714,008 records with no missing arrival-delay values.

The original dataset was preserved, allowing us to use it for other analyses when necessary.

### 5. Flight Delay Analysis

#### 5.1 Average Arrival Delay by Airline

The first analysis compared the average arrival delay of the 14 airlines.

Flights were grouped according to their airline codes. For each airline, we calculated the total number of flights, the average arrival delay, and the maximum arrival delay.

The results were then combined with the airline reference dataset to display the full airline names instead of only their codes.

The main findings were:

| Airline | Average arrival delay |
|---|---:|
| Spirit Air Lines | 14.47 minutes |
| Frontier Airlines | 12.50 minutes |
| JetBlue Airways | 6.68 minutes |
| Atlantic Southeast Airlines | 6.59 minutes |
| American Eagle Airlines | 6.46 minutes |
| Delta Air Lines | 0.19 minutes |
| Alaska Airlines | -0.98 minutes |

Spirit Air Lines recorded the highest average arrival delay, at 14.47 minutes, followed by Frontier Airlines with 12.50 minutes.

Delta Air Lines had an average delay of only 0.19 minutes, while Alaska Airlines recorded a negative average delay of -0.98 minutes, indicating that its flights arrived slightly earlier than scheduled on average.

Southwest Airlines operated the largest number of flights in the cleaned dataset, with 1,242,403 flights.

These findings demonstrate that the airline operating the largest number of flights is not necessarily the airline with the highest average delay.

A bar chart was also created to compare average arrival delays across the airlines.

#### 5.2 Spark SQL Analysis

To demonstrate the use of Spark SQL, the cleaned flight dataset was registered as a temporary SQL view.

A SQL query was then used to calculate the total number of flights and average arrival delay for each airline.

The analysis used standard SQL operations, including SELECT, COUNT, AVG, GROUP BY, and ORDER BY.

The results obtained through Spark SQL matched those produced using the DataFrame API.

Spirit Airlines recorded the highest average arrival delay, while Alaska Airlines recorded the lowest.

This confirms that Spark supports different approaches to structured-data analysis. The DataFrame API uses Python methods, whereas Spark SQL allows users to express the same operations through SQL queries.

#### 5.3 Monthly Flight-Delay Analysis

The next analysis investigated how flight delays varied throughout the year.

Flights were grouped by month, and three indicators were calculated:

- Total number of flights.
- Average arrival delay.
- Number of flights arriving more than 15 minutes late.

The main results were:

| Month | Average arrival delay | Flights delayed over 15 minutes |
|---|---:|---:|
| January | 5.81 minutes | 92,407 |
| February | 8.32 minutes | 91,790 |
| June | 9.60 minutes | 112,041 |
| July | 6.43 minutes | 103,967 |
| September | -0.77 minutes | 57,536 |
| October | -0.78 minutes | 57,237 |

June recorded the highest average arrival delay, at 9.60 minutes, and the largest number of flights arriving more than 15 minutes late, with 112,041 flights.

February also experienced a relatively high average delay of 8.32 minutes.

In contrast, September and October had negative average arrival delays, indicating that flights arrived earlier than scheduled on average.

Two charts were created to visualize these results:

1. Average arrival delay by month.
2. Number of flights delayed more than 15 minutes by month.

These visualizations reveal seasonal variations in flight delays and make monthly comparisons easier.

However, the number of delayed flights is also influenced by the total volume of flights operating during each month.

#### 5.4 Airport Delay Analysis

We also investigated delays according to the origin airport.

The analysis grouped flights by departure airport and calculated the total number of flights and their average delay. To improve the reliability of comparisons, we included only airports with at least 1,000 flights.

The results were combined with the airport reference dataset to obtain airport names, cities, and states.

Two versions of the airport analysis were developed:

**Arrival-delay analysis in the notebook**

| Airport | Location | Average arrival delay |
|---|---|---:|
| ASE — Aspen-Pitkin County | Aspen, Colorado | 15.49 minutes |
| EGE — Eagle County Regional | Eagle, Colorado | 12.40 minutes |
| TTN — Trenton-Mercer | Trenton, New Jersey | 11.99 minutes |
| COU — Columbia Regional | Columbia, Missouri | 11.75 minutes |
| XNA — Northwest Arkansas Regional | Arkansas | 11.23 minutes |

**Departure-delay analysis in the standalone Python script**

| Airport | Location | Average departure delay |
|---|---|---:|
| ASE — Aspen-Pitkin County | Aspen, Colorado | 17.39 minutes |
| EGE — Eagle County Regional | Eagle, Colorado | 15.86 minutes |
| COU — Columbia Regional | Columbia, Missouri | 14.67 minutes |
| TTN — Trenton-Mercer | Trenton, New Jersey | 14.20 minutes |
| ORD — Chicago O'Hare International | Chicago, Illinois | 14.03 minutes |

Aspen-Pitkin County Airport recorded the highest average delay in both versions of the analysis.

Chicago O'Hare is also notable in the departure-delay analysis because it recorded an average departure delay of 14.03 minutes while handling 276,554 flights.

The minimum-flight threshold helps avoid drawing conclusions from airports with very small numbers of observations.

It is important to distinguish between arrival delays and departure delays. These are different measurements, and the corresponding results should not be mixed. Furthermore, high average delays at an airport do not, by themselves, prove that the airport caused those delays.

#### 5.5 Analysis of Recorded Flight-Delay Causes

The project investigated five delay categories recorded in the dataset:

1. Air System Delay
2. Security Delay
3. Airline Delay
4. Late Aircraft Delay
5. Weather Delay

The five categories were combined to facilitate comparison.

An initial analysis included all non-missing values, including zeros. This was improved by considering only positive delay values, allowing us to focus on flights for which a positive delay was recorded in the corresponding category.

For each category, we calculated:

- Number of affected flights.
- Total delay minutes.
- Average delay minutes per affected flight.

The final results were:

| Delay cause | Affected flights | Total delay minutes | Average delay |
|---|---:|---:|---:|
| Late Aircraft | 556,953 | 24,961,931 | 44.82 minutes |
| Airline | 570,022 | 20,172,956 | 35.39 minutes |
| Air System | 564,826 | 14,335,762 | 25.38 minutes |
| Weather | 64,716 | 3,100,233 | 47.91 minutes |
| Security | 3,484 | 80,985 | 23.24 minutes |

The results reveal several important observations:

- Late aircraft delays contributed the largest total delay duration, with approximately 25 million minutes.
- Airline delays affected the largest number of flights, with 570,022 affected flights.
- Weather delays had the highest average duration per affected flight, at 47.91 minutes.

These measurements describe different aspects of the problem. Although weather delays had the highest average duration, late aircraft delays contributed the largest total number of delay minutes.

A bar chart was created to compare the total delay minutes across the five categories.

These categories represent the causes recorded in the dataset and should not be interpreted as proof of every individual flight's underlying circumstances.

### 6. Window Functions — Ranking Airlines

Another important part of the project was the implementation of Spark Window Functions.

We first calculated the average arrival delay for each airline. We then applied a ranking function to order airlines according to their average delay, from highest to lowest.

The ranking results were:

| Airline | Average arrival delay | Rank |
|---|---:|---:|
| Spirit Airlines (NK) | 14.47 minutes | 1 |
| Frontier Airlines (F9) | 12.50 minutes | 2 |
| JetBlue Airways (B6) | 6.68 minutes | 3 |
| Atlantic Southeast Airlines (EV) | 6.59 minutes | 4 |
| American Eagle Airlines (MQ) | 6.46 minutes | 5 |
| Alaska Airlines (AS) | -0.98 minutes | 14 |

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