
# =========================================================
# Imports
# =========================================================

from pyspark.sql import DataFrame, SparkSession

from pyspark.sql.window import Window

from pyspark.sql.types import (

    StructType,

    StructField,

    LongType,

    IntegerType,

    StringType,

    DoubleType,

    DateType

)

from pyspark.sql.functions import (
    col,
    sum,
    avg,
    coalesce,
    lit,
    row_number
)

# =========================================================
# Load functions
# =========================================================

def load_cyclists(
    spark: SparkSession, path: str = "data/ciclista.csv"
) -> DataFrame:
    """Load cyclist data from CSV file into a DataFrame."""

    schema = StructType(
        [
            StructField("cedula", LongType(), True),
            StructField("nombre", StringType(), True),
            StructField("provincia", StringType(), True),
        ]
    )

    return spark.read.csv(path, header=False, schema=schema)


def load_routes(
    spark: SparkSession, path: str = "data/ruta.csv"
) -> DataFrame:
    """Load routes data from CSV file into a DataFrame."""

    schema = StructType(
        [
            StructField("codigo_ruta", IntegerType(), True),
            StructField("nombre_ruta", StringType(), True),
            StructField("kilometros", DoubleType(), True),
        ]
    )

    return spark.read.csv(path, header=False, schema=schema)


def load_activities(
    spark: SparkSession, path: str = "data/actividad.csv"
) -> DataFrame:
    """Load activities data from CSV file into a DataFrame."""

    schema = StructType(
        [
            StructField("codigo_ruta", IntegerType(), True),
            StructField("cedula", LongType(), True),
            StructField("fecha", DateType(), True),
        ]
    )

    return spark.read.csv(
        path,
        header=False,
        schema=schema,
        dateFormat="yyyy-MM-dd"
    )


# =========================================================
# Join functions
# =========================================================

def join_data(
    cyclists_df: DataFrame,
    routes_df: DataFrame,
    activities_df: DataFrame
) -> DataFrame:
    """Join cyclists, routes and activities DataFrames."""

    joined_df = cyclists_df.join(
        activities_df,
        on="cedula",
        how="left"
    )

    joined_df = joined_df.join(
        routes_df,
        on="codigo_ruta",
        how="left"
    )

    return joined_df

# =========================================================
# Aggregation functions
# =========================================================

def calculate_total_kilometers(
    joined_df: DataFrame
) -> DataFrame:
    """Calculate total kilometers by cyclist."""

    return (
        joined_df
        .groupBy("cedula", "nombre", "provincia")
        .agg(
            coalesce(sum("kilometros"), lit(0.0))
            .alias("total_kilometros")
        )
    )

def calculate_province_totals(
    joined_df: DataFrame
) -> DataFrame:
    """Calculate total kilometers by province."""

    return (
        joined_df
        .groupBy("provincia")
        .agg(
            coalesce(sum("kilometros"), lit(0.0))
            .alias("total_kilometros")
        )
    )


def calculate_daily_kilometers(
    joined_df: DataFrame
) -> DataFrame:
    """Calculate total kilometers per cyclist per day."""

    return (
        joined_df
        .filter(col("fecha").isNotNull())
        .groupBy("cedula", "nombre", "provincia", "fecha")
        .agg(
            sum("kilometros").alias("kilometros_diarios")
        )
    )


def calculate_daily_average(
    daily_df: DataFrame
) -> DataFrame:
    """Calculate average daily kilometers by cyclist."""

    return (
        daily_df
        .groupBy("cedula", "nombre", "provincia")
        .agg(
            avg("kilometros_diarios")
            .alias("promedio_diario")
        )
    )

    # =========================================================
# Ranking functions
# =========================================================

def get_top_cyclists_by_total_km(
    totals_df: DataFrame,
    top_n: int = 5
) -> DataFrame:
    """Return top cyclists by total kilometers per province."""

    window = Window.partitionBy("provincia").orderBy(
        col("total_kilometros").desc(),
        col("cedula").asc()
    )

    return (
        totals_df
        .withColumn("ranking", row_number().over(window))
        .filter(col("ranking") <= top_n)
        .orderBy("provincia", "ranking")
    )


def get_top_cyclists_by_daily_average(
    averages_df: DataFrame,
    top_n: int = 5
) -> DataFrame:
    """Return top cyclists by daily average per province."""

    window = Window.partitionBy("provincia").orderBy(
        col("promedio_diario").desc(),
        col("cedula").asc()
    )

    return (
        averages_df
        .withColumn("ranking", row_number().over(window))
        .filter(col("ranking") <= top_n)
        .orderBy("provincia", "ranking")
    )

