# =========================================================
# Imports
# =========================================================

import sys
import os

from pyspark.sql import SparkSession

# =========================================================
# Custom imports
# =========================================================

from functions import (
    load_cyclists,
    load_routes,
    load_activities,
    join_data,
    calculate_total_kilometers,
    calculate_province_totals,
    calculate_daily_kilometers,
    calculate_daily_average,
    get_top_cyclists_by_total_km,
    get_top_cyclists_by_daily_average
)

# =========================================================
# Constants
# =========================================================

TOP_N = 5

# =========================================================
# Helper functions
# =========================================================

def validate_arguments() -> bool:
    """Validate command-line arguments."""

    if len(sys.argv) != 4:
        print("Usage: spark-submit main.py ciclista.csv ruta.csv actividad.csv")
        return False

    for file_path in sys.argv[1:]:

        if not os.path.isfile(file_path):
            print(f"Error: File not found: {file_path}")
            return False

        if not file_path.lower().endswith(".csv"):
            print(f"Error: Invalid file extension: {file_path}")
            return False

    return True


# =========================================================
# Main function
# =========================================================

def main():

    # Validate arguments
    if not validate_arguments():
        sys.exit(1)

    # Create Spark session
    spark = (
        SparkSession.builder
        .appName("Tarea1")
        .master("local[*]")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:

        # Load input data
        cyclists_df = load_cyclists(spark, sys.argv[1])
        routes_df = load_routes(spark, sys.argv[2])
        activities_df = load_activities(spark, sys.argv[3])

        # Data joins
        joined_df = join_data(
            cyclists_df,
            routes_df,
            activities_df
        )

        # Intermediate aggregations
        totals_df = calculate_total_kilometers(joined_df)

        province_totals_df = calculate_province_totals(joined_df)

        daily_df = calculate_daily_kilometers(joined_df)

        averages_df = calculate_daily_average(daily_df)

        # Final calculations
        top_total_df = get_top_cyclists_by_total_km(
            totals_df,
            TOP_N
        )

        top_average_df = get_top_cyclists_by_daily_average(
            averages_df,
            TOP_N
        )

        # Show results
        print("\n===== TOTAL KILOMETERS BY PROVINCE =====")

        province_totals_df.orderBy("provincia").show(
            truncate=False
        )

        print("\n===== TOP CYCLISTS BY TOTAL KILOMETERS =====")

        top_total_df.show(35, truncate=False)

        print("\n===== TOP CYCLISTS BY DAILY AVERAGE =====")

        top_average_df.show(35, truncate=False)

    finally:

        # Stop Spark session
        spark.stop()

# =========================================================
# Entry point
# =========================================================

if __name__ == "__main__":
    main()