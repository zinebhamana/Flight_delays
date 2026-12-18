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

The unmatched airport codes were numeric, suggesting that the flights and reference datasets use different airport identification formats. These records are excluded from analyses that require a successful inner join with `airports.csv`. This is an important limitation when interpreting airport- and state-level results.

### Task 5 · Airports with the most delays (Spark SQL)

The SQL query joins the flights and airports tables, groups departures by airport, and calculates the average delay label. We keep airports with at least 10,000 departures and select the ten with the highest delay rates.

**SQL query**

```sql
SELECT
    a.IATA_CODE,
    a.AIRPORT,
    a.CITY,
    COUNT(*) AS departures,
    ROUND(AVG(f.label), 3) AS delay_rate
FROM flights f
JOIN airports a
    ON f.ORIGIN_AIRPORT = a.IATA_CODE
GROUP BY
    a.IATA_CODE,
    a.AIRPORT,
    a.CITY
HAVING COUNT(*) >= 10000
ORDER BY delay_rate DESC
LIMIT 10
```

**Results**

| **Airport code** | **Airport name** | **City** | **Departures** | **Delay rate** |
|---|---|---|---:|---:|
| ORD | Chicago O'Hare International Airport | Chicago | 276,554 | 24.1% |
| LGA | LaGuardia Airport (Marine Air Terminal) | New York | 94,834 | 23.9% |
| MIA | Miami International Airport | Miami | 68,301 | 23.1% |
| BWI | Baltimore-Washington International Airport | Baltimore | 84,329 | 22.6% |
| DAL | Dallas Love Field | Dallas | 58,672 | 22.5% |
| DEN | Denver International Airport | Denver | 193,402 | 22.4% |
| JFK | John F. Kennedy International Airport (New York International Airport) | New York | 91,663 | 22.1% |
| MDW | Chicago Midway International Airport | Chicago | 78,685 | 22.0% |
| PHL | Philadelphia International Airport | Philadelphia | 64,751 | 21.9% |
| HOU | William P. Hobby Airport | Houston | 51,132 | 21.8% |

Chicago O'Hare had the highest delay rate at 24.1%, followed by LaGuardia at 23.9%. Chicago and New York each had two airports in the top ten. All ten airports had delay rates above 21%.

### Task 6 · When do delays happen? (charts)

**Delay rate per month**

![Monthly delay rate](output/task6_delay_rate_per_month.png)

**Delay rate per departure hour**

![Hourly delay rate](output/task6_delay_rate_per_hour.png)

The monthly chart shows that February and June had the highest delay rates, at approximately 23.4–23.5%. October had the lowest rate, at approximately 12.4%, while December increased to around 20.6%. The hourly chart shows that early-morning departures generally experienced fewer delays, with the lowest rate around 5:00 AM (approximately 7.3%). Delay rates generally increased throughout the day and reached their highest level around 8:00 PM (approximately 26.3%). One possible explanation is that operational disruptions can accumulate during the day and affect later flights.

### Task 7 · Window functions

**The three routes with the highest average arrival delay for each airline**

Only routes with at least 500 flights were considered. The table shows the three highest-ranked routes for each airline.

| **Airline** | **Origin** | **Destination** | **Flights** | **Average delay (min)** | **Rank** |
|---|---|---|---:|---:|---:|
| AA | DFW | HNL | 688 | 28.57 | 1 |
| AA | MCO | JFK | 677 | 21.27 | 2 |
| AA | ORD | JFK | 599 | 14.73 | 3 |
| AS | SFO | PSP | 623 | 9.57 | 1 |
| AS | OME | ANC | 587 | 7.81 | 2 |
| AS | SEA | SFO | 2,641 | 7.46 | 3 |
| B6 | LAX | FLL | 643 | 20.22 | 1 |
| B6 | MCO | PVD | 646 | 18.82 | 2 |
| B6 | LGA | PBI | 1,158 | 18.81 | 3 |
| DL | SFO | LAX | 1,352 | 27.64 | 1 |
| DL | LAX | SFO | 1,351 | 21.86 | 2 |
| DL | BOS | LGA | 3,094 | 18.78 | 3 |
| EV | DFW | TYS | 1,325 | 20.42 | 1 |
| EV | DFW | CRP | 666 | 20.17 | 2 |
| EV | GSO | ATL | 762 | 19.56 | 3 |
| F9 | ORD | DEN | 715 | 27.64 | 1 |
| F9 | MCO | PHL | 709 | 25.15 | 2 |
| F9 | AUS | DEN | 565 | 24.56 | 3 |
| HA | LAS | HNL | 808 | 9.86 | 1 |
| HA | OGG | LIH | 1,321 | 4.12 | 2 |
| HA | OGG | HNL | 8,268 | 3.59 | 3 |
| MQ | RDU | LGA | 1,455 | 18.30 | 1 |
| MQ | STL | LGA | 631 | 17.34 | 2 |
| MQ | ATL | LGA | 985 | 16.00 | 3 |
| NK | ORD | DEN | 544 | 35.49 | 1 |
| NK | LAX | ORD | 655 | 30.79 | 2 |
| NK | ORD | IAH | 546 | 30.78 | 3 |
| OO | ORD | ASE | 556 | 21.22 | 1 |
| OO | ORD | COS | 840 | 19.97 | 2 |
| OO | ORD | DFW | 993 | 19.47 | 3 |
| UA | IAH | ATL | 511 | 20.77 | 1 |
| UA | OMA | ORD | 518 | 17.86 | 2 |
| UA | IAH | AUS | 1,264 | 17.49 | 3 |
| US | CLT | JFK | 835 | 13.34 | 1 |
| US | CLT | LGA | 1,660 | 12.39 | 2 |
| US | PHL | SJU | 613 | 11.91 | 3 |
| VX | DAL | LGA | 1,161 | 17.54 | 1 |
| VX | DAL | SFO | 987 | 13.09 | 2 |
| VX | DAL | LAX | 1,128 | 13.08 | 3 |
| WN | LAX | ELP | 608 | 16.37 | 1 |
| WN | LAX | ABQ | 930 | 15.68 | 2 |
| WN | LAX | PHX | 2,692 | 15.57 | 3 |

**The five largest monthly increases in delay rate**

| **Airline** | **Month** | **Previous rate** | **Current rate** | **Increase (percentage points)** |
|---|---:|---:|---:|---:|
| B6 | December (12) | 16.41% | 29.45% | 13.04 |
| VX | December (12) | 15.43% | 28.12% | 12.69 |
| NK | May (5) | 24.65% | 37.22% | 12.57 |
| B6 | February (2) | 24.14% | 35.80% | 11.66 |
| F9 | November (11) | 14.68% | 25.54% | 10.86 |

Spirit Airlines' ORD–DEN route had the highest average arrival delay among the selected routes, at 35.49 minutes. The ORD–DEN route also appeared among Frontier's three most delayed routes. The largest month-to-month increase was for JetBlue in December, at 13.04 percentage points, followed by Virgin America in December. These results show that delay patterns can vary considerably by both route and month.

## Phase B: execution and performance (Task 8)

### Task 8 · Performance experiment

We compared the execution time of the Task 3 airline aggregation using CSV and a Parquet copy of the same cleaned data. Both datasets contained 5,714,008 rows and produced the same aggregation results. Each configuration was run three times, and the action timed was `collect()`.

| **Setting** | **Run 1 (s)** | **Run 2 (s)** | **Run 3 (s)** | **Average (s)** |
|---|---:|---:|---:|---:|
| `local[1]`, CSV | 24.20 | 25.45 | 24.17 | 24.61 |
| `local[*]`, CSV | 7.88 | 7.63 | 7.76 | 7.76 |
| `local[*]`, Parquet copy | 1.68 | 1.38 | 1.29 | 1.45 |

Changing from `local[1]` to `local[*]` reduced the average CSV execution time from 24.61 seconds to 7.76 seconds, an improvement of approximately 68.5%. This is because `local[*]` allows Spark to use all available CPU cores instead of only one. Using Parquet instead of CSV with `local[*]` reduced the average time further to 1.45 seconds, making the aggregation approximately 5.35 times faster than with CSV. Parquet is a columnar storage format, which allows Spark to read the required columns more efficiently for analytical operations.

## Task 9 · Causes of delays

The analysis considered flights with an arrival delay of at least 15 minutes. For each cause, we calculated its share of the total recorded delay-cause minutes.

**Share of delay minutes per cause and per airline**

![Share of delay minutes per cause and airline](output/task10_causes_per_airline.png)

| **Airline** | **Air system** | **Security** | **Airline** | **Late aircraft** | **Weather** |
|---|---:|---:|---:|---:|---:|
| AA | 22.48% | 0.21% | 35.17% | 36.18% | 5.97% |
| AS | 28.05% | 0.54% | 32.32% | 35.48% | 3.61% |
| B6 | 27.46% | 0.32% | 29.75% | 39.26% | 3.21% |
| DL | 24.61% | 0.05% | 37.45% | 29.55% | 8.34% |
| EV | 24.64% | 0.00% | 34.51% | 38.38% | 2.47% |
| F9 | 36.70% | 0.00% | 21.91% | 40.03% | 1.36% |
| HA | 1.83% | 0.12% | 57.57% | 37.13% | 3.35% |
| MQ | 24.42% | 0.18% | 27.67% | 37.17% | 10.55% |
| NK | 43.52% | 0.24% | 21.78% | 32.42% | 2.04% |
| OO | 20.50% | 0.15% | 31.41% | 44.09% | 3.85% |
| UA | 22.29% | 0.02% | 32.68% | 40.21% | 4.80% |
| US | 32.75% | 0.34% | 34.62% | 28.46% | 3.84% |
| VX | 36.16% | 0.28% | 19.71% | 38.53% | 5.32% |
| WN | 13.49% | 0.10% | 30.97% | 51.03% | 4.41% |

**Cause shares for the 20 busiest origin airports**

| **Airport** | **Departures** | **Air system (%)** | **Security (%)** | **Airline (%)** | **Late aircraft (%)** | **Weather (%)** |
|---|---:|---:|---:|---:|---:|---:|
| ORD | 276,554 | 22.68 | 0.06 | 30.18 | 36.96 | 10.12 |
| ATL | 343,506 | 19.77 | 0.04 | 37.62 | 32.80 | 9.77 |
| DFW | 232,647 | 18.32 | 0.20 | 36.79 | 35.88 | 8.82 |
| JFK | 91,663 | 26.13 | 0.46 | 35.03 | 31.13 | 7.24 |
| MCO | 109,532 | 23.76 | 0.13 | 28.40 | 40.62 | 7.10 |
| BWI | 84,329 | 18.57 | 0.27 | 37.61 | 37.80 | 5.75 |
| BOS | 104,804 | 33.22 | 0.17 | 27.68 | 33.25 | 5.69 |
| IAH | 144,019 | 24.61 | 0.13 | 34.42 | 36.05 | 4.79 |
| EWR | 98,341 | 20.92 | 0.13 | 35.43 | 39.19 | 4.34 |
| CLT | 99,052 | 31.39 | 0.51 | 36.09 | 28.00 | 4.02 |
| LGA | 94,834 | 24.67 | 0.04 | 23.93 | 47.49 | 3.87 |
| DEN | 193,402 | 22.39 | 0.04 | 31.31 | 42.44 | 3.83 |
| SLC | 96,505 | 23.99 | 0.10 | 38.20 | 33.91 | 3.80 |
| DTW | 106,992 | 25.70 | 0.10 | 40.58 | 29.90 | 3.72 |
| MSP | 111,055 | 28.69 | 0.06 | 35.71 | 32.06 | 3.48 |
| PHX | 145,552 | 20.76 | 0.44 | 37.67 | 38.75 | 2.38 |
| SEA | 110,178 | 26.00 | 0.19 | 38.98 | 32.66 | 2.17 |
| LAS | 131,937 | 20.00 | 0.07 | 32.58 | 45.28 | 2.07 |
| SFO | 145,491 | 16.60 | 0.10 | 32.16 | 49.61 | 1.53 |
| LAX | 192,003 | 20.05 | 0.15 | 32.43 | 45.89 | 1.48 |

Chicago O'Hare (ORD) had the highest weather-related share among the 20 busiest airports, at 10.12%, followed by Atlanta (ATL) at 9.77% and Dallas/Fort Worth (DFW) at 8.82%. Among airlines, American Eagle (MQ) had the highest weather-related share, at 10.55%. Late-aircraft and airline-related delays accounted for substantial portions of delay minutes for many airlines and airports, while security delays represented a very small share. Overall, the results suggest that operational and aircraft-scheduling issues were more important contributors than security delays in this dataset.

## Member contributions

| **Member** | **Name**             | **Tasks** |
| ---------- | --------             | --------- |
| A          | HAMANA Zineb         | 1-5       |
| B          | MEDDAHI Fares        | 6-7       |
| C          | DAHMANI Abd el Hak   | 8-9       |
