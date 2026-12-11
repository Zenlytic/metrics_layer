import pytest

from metrics_layer.core import MetricsLayerConnection
from metrics_layer.core.model import Definitions, Project

from .test_simple_query import simple_model, simple_view

# A value that would close its string literal on a warehouse that reads \' as an escaped quote
backslash_quote = "a\\' OR 1=1 --"

escaping_warehouses = [
    Definitions.snowflake,
    Definitions.bigquery,
    Definitions.databricks,
    Definitions.mysql,
    Definitions.redshift,
]
standard_warehouses = [Definitions.postgres, Definitions.duck_db, Definitions.trino, Definitions.athena]


def _where_sql(where: list, query_type: str):
    project = Project(models=[simple_model], views=[simple_view])
    conn = MetricsLayerConnection(project=project, connections=[])
    query = conn.get_sql_query(
        metrics=["total_revenue"], dimensions=["channel"], where=where, query_type=query_type
    )
    return query.split("WHERE ")[1].split("GROUP BY")[0].strip()


@pytest.mark.query
@pytest.mark.parametrize("query_type", escaping_warehouses)
def test_filter_value_backslashes_doubled_on_escaping_warehouses(query_type):
    where = [{"field": "channel", "expression": "equal_to", "value": backslash_quote}]

    assert _where_sql(where, query_type) == "simple.sales_channel='a\\\\'' OR 1=1 --'"


@pytest.mark.query
@pytest.mark.parametrize("query_type", standard_warehouses)
def test_filter_value_backslashes_unchanged_on_standard_warehouses(query_type):
    where = [{"field": "channel", "expression": "equal_to", "value": backslash_quote}]

    assert _where_sql(where, query_type) == "simple.sales_channel='a\\'' OR 1=1 --'"


@pytest.mark.query
@pytest.mark.parametrize(
    "expression,value,correct",
    [
        ("isin", ["x\\", "y"], "simple.sales_channel IN ('x\\\\','y')"),
        ("isnotin", ["x\\", "y"], "simple.sales_channel NOT IN ('x\\\\','y')"),
        (
            "contains_case_insensitive",
            "x\\",
            "LOWER(simple.sales_channel) LIKE LOWER('%x\\\\%')",
        ),
        ("starts_with", "x\\", "simple.sales_channel LIKE 'x\\\\%'"),
    ],
)
def test_filter_value_backslashes_doubled_in_lists_and_patterns(expression, value, correct):
    where = [{"field": "channel", "expression": expression, "value": value}]

    assert _where_sql(where, Definitions.snowflake) == correct


@pytest.mark.query
def test_filter_value_backslashes_doubled_in_having():
    project = Project(models=[simple_model], views=[simple_view])
    conn = MetricsLayerConnection(project=project, connections=[])
    query = conn.get_sql_query(
        metrics=["total_revenue"],
        dimensions=["channel"],
        having=[{"field": "total_revenue", "expression": "equal_to", "value": backslash_quote}],
        query_type=Definitions.snowflake,
    )

    assert "HAVING SUM(simple.revenue)='a\\\\'' OR 1=1 --'" in query


@pytest.mark.query
def test_access_filter_user_attribute_backslashes_doubled(connection):
    connection.project.set_user({"products": backslash_quote})
    view = connection.get_view("submitted_form")

    result = view.secure_from_statement(query_type=Definitions.snowflake)
    connection.project.set_user({})

    correct = (
        "(select * from analytics.submitted_form as submitted_form WHERE"
        " submitted_form.id='a\\\\'' OR 1=1 --') as submitted_form"
    )
    assert result == correct


@pytest.mark.query
def test_access_filter_user_attribute_backslashes_unchanged_on_postgres(connection):
    connection.project.set_user({"products": backslash_quote})
    view = connection.get_view("submitted_form")

    result = view.secure_from_statement(query_type=Definitions.postgres)
    connection.project.set_user({})

    correct = (
        "(select * from analytics.submitted_form as submitted_form WHERE"
        " submitted_form.id='a\\'' OR 1=1 --') as submitted_form"
    )
    assert result == correct
