from types import SimpleNamespace

import pandas as pd
import pytest

from metrics_layer.cli.seeding import SeedMetricsLayer
from metrics_layer.core.model.definitions import Definitions


def _quote(query_type: str, column_name: str):
    seeder = SeedMetricsLayer.__new__(SeedMetricsLayer)
    seeder.connection = SimpleNamespace(type=query_type)
    return seeder.quote_column_name(column_name)


@pytest.mark.seeding
@pytest.mark.parametrize(
    "query_type,column_name,correct",
    [
        (Definitions.snowflake, "ORDER_ID", '"ORDER_ID"'),
        (Definitions.snowflake, 'a" || (SELECT 1) || "', '"a"" || (SELECT 1) || """'),
        (Definitions.postgres, 'x"y', '"x""y"'),
        (Definitions.trino, 'x"y', '"x""y"'),
        (Definitions.sql_server, 'x"y', '"x""y"'),
        (Definitions.mysql, "x`y", "`x``y`"),
        (Definitions.bigquery, "ORDER_ID", "ORDER_ID"),
        (Definitions.bigquery, "address.city", "address.city"),
        (Definitions.bigquery, "order id", "`order id`"),
        (Definitions.databricks, "ORDER_ID", "ORDER_ID"),
        (Definitions.databricks, "x`y", "`x``y`"),
        (Definitions.databricks, "a FROM t; DROP TABLE t --", "`a FROM t; DROP TABLE t --`"),
    ],
)
def test_seeded_column_names_are_quoted(query_type, column_name, correct):
    assert _quote(query_type, column_name) == correct


@pytest.mark.seeding
@pytest.mark.parametrize("query_type", [Definitions.snowflake, Definitions.bigquery, Definitions.mysql])
@pytest.mark.parametrize(
    "column_name",
    [
        "{{ lipsum.__globals__.os.popen('id').read() }}",
        "{% for x in y %}",
        "${other_view.secret}",
    ],
)
def test_seeded_column_names_with_template_syntax_are_refused(query_type, column_name):
    with pytest.raises(ValueError, match="template or field reference syntax"):
        _quote(query_type, column_name)


@pytest.mark.seeding
@pytest.mark.parametrize("column_name", ["x`y", "x\\y"])
def test_seeded_bigquery_column_names_that_cannot_be_quoted_are_refused(column_name):
    with pytest.raises(ValueError, match="cannot be quoted safely"):
        _quote(Definitions.bigquery, column_name)


@pytest.mark.seeding
def test_seed_single_view_quotes_hostile_column_name(connection):
    columns = pd.DataFrame(
        [
            {
                "TABLE_CATALOG": "DEMO",
                "TABLE_SCHEMA": "ANALYTICS",
                "TABLE_NAME": "ORDERS",
                "COLUMN_NAME": 'NAME" FROM x; DROP TABLE y --',
                "DATA_TYPE": "FIXED",
                "COMMENT": None,
            }
        ]
    )

    def run_query_mock(query):
        if ".COLUMNS" in query.upper():
            return columns
        return pd.DataFrame()

    old_type = connection._raw_connections[0].type
    connection._raw_connections[0].type = Definitions.snowflake
    seeder = SeedMetricsLayer(
        "testing_snowflake",
        "analytics",
        "analytics",
        "orders",
        metrics_layer=connection,
        run_query_override=run_query_mock,
    )
    try:
        view = seeder.seed_single_view(model_name="base_model")
    finally:
        connection._raw_connections[0].type = old_type

    assert view["fields"][0]["sql"] == '${TABLE}."NAME"" FROM x; DROP TABLE y --"'
