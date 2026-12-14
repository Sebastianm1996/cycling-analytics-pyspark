import pytest

from datetime import date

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

## Prueba de carga ciclistas

def test_load_cyclists(spark_session):

    df = load_cyclists(

        spark_session,

        "data/ciclista.csv"

    )

    assert df.count() == 70

    assert df.columns == [

        "cedula",

        "nombre",

        "provincia"

    ]

    assert df.dtypes == [

        ("cedula", "bigint"),

        ("nombre", "string"),

        ("provincia", "string")

    ]


## Prueba de carga rutas

def test_load_routes(spark_session):

    df = load_routes(
        spark_session,
        "data/ruta.csv"
    )

    assert df.count() == 12

    assert df.columns == [
        "codigo_ruta",
        "nombre_ruta",
        "kilometros"
    ]

    assert df.dtypes == [
        ("codigo_ruta", "int"),
        ("nombre_ruta", "string"),
        ("kilometros", "double")
    ]


## Prueba de carga actividades

def test_load_activities(spark_session):

    df = load_activities(
        spark_session,
        "data/actividad.csv"
    )

    assert df.count() == 1200

    assert df.columns == [
        "codigo_ruta",
        "cedula",
        "fecha"
    ]

    assert df.dtypes == [
        ("codigo_ruta", "int"),
        ("cedula", "bigint"),
        ("fecha", "date")
    ]

    ## Prueba de join de datos



def test_join_data(spark_session):

    cyclists_df = spark_session.createDataFrame(

        [(1001, "Juan Pérez", "San José")],

        ["cedula", "nombre", "provincia"]

    )

    routes_df = spark_session.createDataFrame(

        [(101, "Ruta A", 25.5)],

        ["codigo_ruta", "nombre_ruta", "kilometros"]

    )

    activities_df = spark_session.createDataFrame(

        [(101, 1001, date(2026, 11, 1))],

        ["codigo_ruta", "cedula", "fecha"]

    )

    result_df = join_data(

        cyclists_df,

        routes_df,

        activities_df

    )

    assert result_df.count() == 1

    result = result_df.first()

    assert result["cedula"] == 1001

    assert result["nombre"] == "Juan Pérez"

    assert result["provincia"] == "San José"

    assert result["codigo_ruta"] == 101

    assert result["nombre_ruta"] == "Ruta A"

    assert result["kilometros"] == 25.5

    assert result["fecha"] == date(2026, 11, 1)



def test_join_cyclist_without_activities(spark_session):

    cyclists_df = spark_session.createDataFrame(
        [
            (1001, "Juan Pérez", "San José"),
            (1002, "María López", "Cartago")
        ],
        ["cedula", "nombre", "provincia"]
    )

    routes_df = spark_session.createDataFrame(
        [(101, "Ruta A", 25.5)],
        ["codigo_ruta", "nombre_ruta", "kilometros"]
    )

    activities_df = spark_session.createDataFrame(
        [(101, 1001, date(2026, 11, 1))],
        ["codigo_ruta", "cedula", "fecha"]
    )

    result_df = join_data(
        cyclists_df,
        routes_df,
        activities_df
    )

    assert result_df.count() == 2

    cyclist = result_df.filter("cedula = 1002").first()

    assert cyclist is not None
    assert cyclist["nombre"] == "María López"
    assert cyclist["codigo_ruta"] is None
    assert cyclist["kilometros"] is None
    assert cyclist["fecha"] is None


def test_join_repeated_activities(spark_session):

    cyclists_df = spark_session.createDataFrame(
        [(1001, "Juan Pérez", "San José")],
        ["cedula", "nombre", "provincia"]
    )

    routes_df = spark_session.createDataFrame(
        [(101, "Ruta A", 25.5)],
        ["codigo_ruta", "nombre_ruta", "kilometros"]
    )

    activities_df = spark_session.createDataFrame(
        [
            (101, 1001, date(2026, 11, 1)),
            (101, 1001, date(2026, 11, 1))
        ],
        ["codigo_ruta", "cedula", "fecha"]
    )

    result_df = join_data(
        cyclists_df,
        routes_df,
        activities_df
    )

    assert result_df.count() == 2

    rows = result_df.collect()

    assert all(row["kilometros"] == 25.5 for row in rows)


# =========================================================
# Aggregation tests
# =========================================================

def test_calculate_total_kilometers(spark_session):
    """Test total kilometers aggregation by cyclist."""

    data = [
        (1, "John", "San Jose", 25.5),
        (1, "John", "San Jose", 30.0),
        (2, "Maria", "Cartago", 40.0),
        (3, "Carlos", "Cartago", None)
    ]

    joined_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "kilometros"]
    )

    result_df = calculate_total_kilometers(joined_df)

    results = {
        row.cedula: row.total_kilometros
        for row in result_df.collect()
    }

    assert result_df.count() == 3

    assert results[1] == pytest.approx(55.5)
    assert results[2] == pytest.approx(40.0)
    assert results[3] == pytest.approx(0.0)


def test_calculate_province_totals(spark_session):
    """Test total kilometers aggregation by province."""

    data = [
        (1, "John", "San Jose", 25.5),
        (1, "John", "San Jose", 30.0),
        (2, "Maria", "Cartago", 40.0),
        (3, "Carlos", "Cartago", None)
    ]

    joined_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "kilometros"]
    )

    result_df = calculate_province_totals(joined_df)

    results = {
        row.provincia: row.total_kilometros
        for row in result_df.collect()
    }

    assert result_df.count() == 2

    assert results["San Jose"] == pytest.approx(55.5)
    assert results["Cartago"] == pytest.approx(40.0)


def test_calculate_daily_kilometers(spark_session):
    """Test daily kilometers aggregation."""

    data = [
        (1, "John", "San Jose", date(2026, 5, 1), 25.5),
        (1, "John", "San Jose", date(2026, 5, 1), 30.0),
        (1, "John", "San Jose", date(2026, 5, 2), 40.0),
        (2, "Maria", "Cartago", date(2026, 5, 1), 20.0),
        (3, "Carlos", "Cartago", None, None)
    ]

    joined_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "fecha", "kilometros"]
    )

    result_df = calculate_daily_kilometers(joined_df)

    results = {
        (row.cedula, row.fecha): row.kilometros_diarios
        for row in result_df.collect()
    }

    assert result_df.count() == 3

    assert results[(1, date(2026, 5, 1))] == pytest.approx(55.5)
    assert results[(1, date(2026, 5, 2))] == pytest.approx(40.0)
    assert results[(2, date(2026, 5, 1))] == pytest.approx(20.0)



# =========================================================
# Ranking tests
# =========================================================

def test_get_top_cyclists_by_total_km(spark_session):
    """Test top cyclists by total kilometers per province."""

    data = [
        (1, "John", "San Jose", 100.0),
        (2, "Maria", "San Jose", 150.0),
        (3, "Carlos", "San Jose", 50.0),
        (4, "Ana", "Cartago", 200.0),
        (5, "Luis", "Cartago", 80.0),
        (6, "Sofia", "Cartago", 30.0)
    ]

    totals_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "total_kilometros"]
    )

    result_df = get_top_cyclists_by_total_km(
        totals_df,
        top_n=2
    )

    results = {
        (row.provincia, row.ranking): row.cedula
        for row in result_df.collect()
    }

    assert result_df.count() == 4

    assert results[("San Jose", 1)] == 2
    assert results[("San Jose", 2)] == 1

    assert results[("Cartago", 1)] == 4
    assert results[("Cartago", 2)] == 5


def test_get_top_cyclists_by_daily_average(spark_session):
    """Test top cyclists by daily average per province."""

    data = [
        (1, "John", "San Jose", 25.0),
        (2, "Maria", "San Jose", 40.0),
        (3, "Carlos", "San Jose", 15.0),
        (4, "Ana", "Cartago", 50.0),
        (5, "Luis", "Cartago", 35.0),
        (6, "Sofia", "Cartago", 10.0)
    ]

    averages_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "promedio_diario"]
    )

    result_df = get_top_cyclists_by_daily_average(
        averages_df,
        top_n=2
    )

    results = {
        (row.provincia, row.ranking): row.cedula
        for row in result_df.collect()
    }

    assert result_df.count() == 4

    assert results[("San Jose", 1)] == 2
    assert results[("San Jose", 2)] == 1

    assert results[("Cartago", 1)] == 4
    assert results[("Cartago", 2)] == 5


# =========================================================
# Edge case tests
# =========================================================

def test_empty_dataframe(spark_session):
    """Test aggregation and ranking with an empty dataframe."""

    schema = """
        cedula long,
        nombre string,
        provincia string,
        fecha date,
        kilometros double
    """

    empty_df = spark_session.createDataFrame([], schema)

    totals_df = calculate_total_kilometers(empty_df)
    province_df = calculate_province_totals(empty_df)
    daily_df = calculate_daily_kilometers(empty_df)
    averages_df = calculate_daily_average(daily_df)

    assert totals_df.count() == 0
    assert province_df.count() == 0
    assert daily_df.count() == 0
    assert averages_df.count() == 0

    assert get_top_cyclists_by_total_km(totals_df).count() == 0

    assert get_top_cyclists_by_daily_average(averages_df).count() == 0

def test_null_values(spark_session):
    """Test handling of cyclists without activities."""

    data = [
        (1, "John", "San Jose", date(2026, 5, 1), 25.5),
        (2, "Maria", "Cartago", None, None)
    ]

    joined_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "fecha", "kilometros"]
    )

    totals_df = calculate_total_kilometers(joined_df)

    results = {
        row.cedula: row.total_kilometros
        for row in totals_df.collect()
    }

    assert results[1] == pytest.approx(25.5)
    assert results[2] == pytest.approx(0.0)

    daily_df = calculate_daily_kilometers(joined_df)

    averages_df = calculate_daily_average(daily_df)

    assert averages_df.count() == 1

    assert averages_df.first().cedula == 1


def test_duplicate_activities(spark_session):
    """Test that repeated activities are counted correctly."""

    data = [
        (1, "John", "San Jose", 100, date(2026, 5, 1), 25.5),
        (1, "John", "San Jose", 100, date(2026, 5, 1), 25.5)
    ]

    joined_df = spark_session.createDataFrame(
        data,
        [
            "cedula",
            "nombre",
            "provincia",
            "codigo_ruta",
            "fecha",
            "kilometros"
        ]
    )

    totals_df = calculate_total_kilometers(joined_df)

    assert totals_df.count() == 1

    assert totals_df.first().total_kilometros == pytest.approx(51.0)

    daily_df = calculate_daily_kilometers(joined_df)

    assert daily_df.count() == 1

    assert daily_df.first().kilometros_diarios == pytest.approx(51.0)



def test_ranking_ties(spark_session):
    """Test ranking behavior when cyclists have equal kilometers."""

    data = [
        (3, "Carlos", "San Jose", 150.0),
        (1, "John", "San Jose", 150.0),
        (2, "Maria", "San Jose", 150.0)
    ]

    totals_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "total_kilometros"]
    )

    result_df = get_top_cyclists_by_total_km(totals_df)

    results = [
        row.cedula
        for row in result_df.collect()
    ]

    assert results == [1, 2, 3]



def test_fewer_than_five_cyclists(spark_session):
    """Test ranking when a province has fewer than five cyclists."""

    data = [
        (1, "John", "San Jose", 100.0),
        (2, "Maria", "San Jose", 150.0),
        (3, "Carlos", "Cartago", 200.0)
    ]

    totals_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "total_kilometros"]
    )

    result_df = get_top_cyclists_by_total_km(totals_df)

    results = {
        (row.provincia, row.ranking): row.cedula
        for row in result_df.collect()
    }

    assert result_df.count() == 3

    assert results[("San Jose", 1)] == 2
    assert results[("San Jose", 2)] == 1
    assert results[("Cartago", 1)] == 3


def test_default_top_five(spark_session):
    """Test the default top five ranking."""

    data = [
        (1, "John", "San Jose", 100.0),
        (2, "Maria", "San Jose", 200.0),
        (3, "Carlos", "San Jose", 300.0),
        (4, "Ana", "San Jose", 400.0),
        (5, "Luis", "San Jose", 500.0),
        (6, "Sofia", "San Jose", 600.0)
    ]

    totals_df = spark_session.createDataFrame(
        data,
        ["cedula", "nombre", "provincia", "total_kilometros"]
    )

    result_df = get_top_cyclists_by_total_km(totals_df)

    results = [
        row.cedula
        for row in result_df.collect()
    ]

    assert len(results) == 5

    assert results == [6, 5, 4, 3, 2]