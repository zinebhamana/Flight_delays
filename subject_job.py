# Dahmani Abd El Hak

import os
from pyspark.sql import SparkSession

# Configure Java and Hadoop for Windows
JAVA_PATH = r"C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
HADOOP_PATH = r"C:\hadoop"

os.environ["JAVA_HOME"] = JAVA_PATH
os.environ["HADOOP_HOME"] = HADOOP_PATH
os.environ["hadoop.home.dir"] = HADOOP_PATH
os.environ["PATH"] = (
    JAVA_PATH + r"\bin;" +
    HADOOP_PATH + r"\bin;" +
    os.environ["PATH"]
)

# Create Spark session
spark = (
    SparkSession.builder
    .master("local[*]")
    .appName("FlightDelays")
    .config("spark.driver.memory", "4g")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

print("Spark session created successfully!")
print("Spark version:", spark.version)

# Load the datasets
DATA_PATH = "data"

flights = spark.read.csv(
    os.path.join(DATA_PATH, "flights.csv"),
    header=True,
    inferSchema=True
)

airlines = spark.read.csv(
    os.path.join(DATA_PATH, "airlines.csv"),
    header=True,
    inferSchema=True
)

airports = spark.read.csv(
    os.path.join(DATA_PATH, "airports.csv"),
    header=True,
    inferSchema=True
)

# Display dataset information
print("Flights:", flights.count())
print("Airlines:", airlines.count())
print("Airports:", airports.count())



from pyspark.sql import functions as F

# Clean the flight data
flights_clean = flights.filter(
    (F.col("ARRIVAL_DELAY").isNotNull()) &
    (F.col("CANCELLED") == 0) &
    (F.col("DIVERTED") == 0)
)

print("\nData cleaning results:")
print("Original flights:", flights.count())
print("Clean flights:", flights_clean.count())
print("Removed flights:", flights.count() - flights_clean.count())


# Task: Average arrival delay by airline

# Rename the airline name column to avoid duplicate names
airlines_named = airlines.withColumnRenamed("AIRLINE", "AIRLINE_NAME")

airline_delays = (
    flights_clean
    .groupBy("AIRLINE")
    .agg(
        F.count("*").alias("total_flights"),
        F.round(F.avg("ARRIVAL_DELAY"), 2).alias("avg_delay")
    )
    .join(
        airlines_named,
        flights_clean.AIRLINE == airlines_named.IATA_CODE,
        "left"
    )
    .select(
        flights_clean.AIRLINE,
        "AIRLINE_NAME",
        "total_flights",
        "avg_delay"
    )
    .orderBy(F.desc("avg_delay"))
)

print("\nAverage arrival delay by airline:")
airline_delays.show(20, truncate=False)


# Task: Average arrival delay by month

monthly_delays = (
    flights_clean
    .groupBy("MONTH")
    .agg(
        F.count("*").alias("total_flights"),
        F.round(F.avg("ARRIVAL_DELAY"), 2).alias("avg_delay"),
        F.sum(
            F.when(F.col("ARRIVAL_DELAY") > 15, 1).otherwise(0)
        ).alias("delayed_over_15_min")
    )
    .orderBy("MONTH")
)

print("\nMonthly flight delay analysis:")
monthly_delays.show(12)
# Task: Airports with the highest average departure delay

airport_delays = (
    flights_clean
    .groupBy("ORIGIN_AIRPORT")
    .agg(
        F.count("*").alias("total_flights"),
        F.round(F.avg("DEPARTURE_DELAY"), 2).alias("avg_delay")
    )
    .filter(F.col("total_flights") >= 1000)
    .join(
        airports,
        flights_clean.ORIGIN_AIRPORT == airports.IATA_CODE,
        "left"
    )
    .select(
        "ORIGIN_AIRPORT",
        "AIRPORT",
        "CITY",
        "STATE",
        "total_flights",
        "avg_delay"
    )
    .orderBy(F.desc("avg_delay"))
)

print("\nTop 15 airports by average departure delay:")
airport_delays.show(15, truncate=False)


# Task: Analyze the main causes of flight delays

delay_causes = [
    ("AIR_SYSTEM_DELAY", "Air System"),
    ("SECURITY_DELAY", "Security"),
    ("AIRLINE_DELAY", "Airline"),
    ("LATE_AIRCRAFT_DELAY", "Late Aircraft"),
    ("WEATHER_DELAY", "Weather")
]

print("\nFlight delay causes:")

for column, cause in delay_causes:
    result = (
        flights
        .filter(F.col(column) > 0)
        .agg(
            F.count("*").alias("affected_flights"),
            F.sum(column).alias("total_delay_minutes"),
            F.round(F.avg(column), 2).alias("avg_delay_minutes")
        )
    )

    print(f"\n{cause}:")
    result.show(truncate=False)
    # Save analysis results

airline_delays.write.mode("overwrite").option(
    "header", True
).csv("output/airline_delays")

monthly_delays.write.mode("overwrite").option(
    "header", True
).csv("output/monthly_delays")

airport_delays.write.mode("overwrite").option(
    "header", True
).csv("output/airport_delays")

print("\nAnalysis results saved successfully!")

# Stop Spark session
spark.stop()
print("Spark session stopped.")