"""Fonctions partagées : session Spark, nettoyage et variables explicatives."""
import os, time
os.environ["TZ"] = "UTC"
if hasattr(time, "tzset"):
    time.tzset()
from pyspark.sql import SparkSession, functions as F, types as T

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DATA = os.path.join(ROOT, "data", "Metro_Interstate_Traffic_Volume.csv")
OUT = os.path.join(ROOT, "outputs")
TEST_START = "2017-10-01"   # dernière année = test
VALID_START = "2016-10-01"  # année précédente = validation
LEVELS = ["Faible", "Modéré", "Élevé", "Congestion"]

SCHEMA = T.StructType([
    T.StructField("holiday", T.StringType()), T.StructField("temp", T.DoubleType()),
    T.StructField("rain_1h", T.DoubleType()), T.StructField("snow_1h", T.DoubleType()),
    T.StructField("clouds_all", T.IntegerType()), T.StructField("weather_main", T.StringType()),
    T.StructField("weather_description", T.StringType()),
    T.StructField("date_time", T.TimestampType()), T.StructField("traffic_volume", T.IntegerType()),
])

BASE_FEATURES = ["hour", "dow", "month", "year", "is_weekend", "is_holiday",
                 "temp_c", "rain", "snow", "clouds_all", "weather_idx"]
LAG_FEATURES = ["lag_1", "lag_2", "lag_24", "lag_168"]

def spark_session(name):
    spark = (SparkSession.builder.appName(name).master("local[*]")
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.memory", "3g").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    return spark

def read_raw(spark):
    return spark.read.csv(DATA, header=True, schema=SCHEMA, timestampFormat="yyyy-MM-dd HH:mm:ss")

def clean(df):
    """Une seule ligne par heure, valeurs aberrantes corrigées, jour férié étendu à la journée."""
    df = df.dropDuplicates()
    df = (df.withColumn("temp_c", F.when(F.col("temp") > 200, F.col("temp") - 273.15))
            .withColumn("rain", F.when(F.col("rain_1h") <= 100, F.col("rain_1h")).otherwise(0.0))
            .withColumn("day", F.to_date("date_time")))
    hourly = df.groupBy("date_time", "day").agg(
        F.max("traffic_volume").alias("traffic_volume"), F.avg("temp_c").alias("temp_c"),
        F.max("rain").alias("rain"), F.max("snow_1h").alias("snow"),
        F.max("clouds_all").alias("clouds_all"), F.min("weather_main").alias("weather_main"))
    holidays = (df.filter(F.col("holiday").isNotNull() & (F.col("holiday") != "None"))
                  .select("day").distinct().withColumn("is_holiday", F.lit(1)))
    return (hourly.join(F.broadcast(holidays), "day", "left")
                  .fillna(0, ["is_holiday"]).drop("day"))

def add_features(df):
    """Calendrier + retards calculés sur l'horodatage (robuste aux heures manquantes)."""
    df = (df.withColumn("ts", F.unix_timestamp("date_time"))
            .withColumn("hour", F.hour("date_time"))
            .withColumn("dow", F.dayofweek("date_time"))
            .withColumn("month", F.month("date_time"))
            .withColumn("year", F.year("date_time"))
            .withColumn("is_weekend", F.col("dow").isin(1, 7).cast("int")))
    past = df.select("ts", "traffic_volume")
    for h in (1, 2, 24, 168):
        shifted = past.select((F.col("ts") + h * 3600).alias("ts"),
                              F.col("traffic_volume").cast("double").alias(f"lag_{h}"))
        df = df.join(shifted, "ts", "left")
    return df

def level_column(col, thresholds):
    q1, q2, q3 = thresholds
    return (F.when(F.col(col) < q1, 0).when(F.col(col) < q2, 1)
             .when(F.col(col) < q3, 2).otherwise(3)).cast("double")
