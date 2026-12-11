from datetime import date, datetime

import pytest

from metrics_layer.core import MetricsLayerConnection
from metrics_layer.core.exceptions import QueryError
from metrics_layer.core.model import Definitions, Project
from metrics_layer.core.sql.query_filter import datatype_cast, is_datetime_value

from .test_simple_query import simple_model, simple_view


def _where_sql(where: list, query_type: str):
    project = Project(models=[simple_model], views=[simple_view])
    conn = MetricsLayerConnection(project=project, connections=[])
    query = conn.get_sql_query(
        metrics=["total_revenue"], dimensions=["channel"], where=where, query_type=query_type
    )
    return query.split("WHERE ")[1].split("GROUP BY")[0].strip()


@pytest.mark.query
@pytest.mark.parametrize("query_type", [Definitions.bigquery, Definitions.trino, Definitions.athena])
def test_matches_filter_non_date_value_is_quoted_not_cast(query_type):
    where = [{"field": "order_date", "expression": "matches", "value": "x') OR 1=1 --"}]

    result = _where_sql(where, query_type)

    assert "OR 1=1 --'" in result
    assert result.endswith("='x'') OR 1=1 --'")
    assert "CAST('x'" not in result


@pytest.mark.query
@pytest.mark.parametrize("query_type", [Definitions.bigquery, Definitions.trino, Definitions.athena])
def test_matches_filter_date_phrase_is_still_cast(query_type):
    where = [{"field": "order_date", "expression": "matches", "value": "after 2024-01-01"}]

    result = _where_sql(where, query_type)

    assert result.endswith(">=CAST('2024-01-01T00:00:00' AS TIMESTAMP)")


@pytest.mark.parametrize(
    "value",
    [
        "2024-01-01",
        "2024-01-01T00:00:00",
        "2024-01-01T00:00:00Z",
        "2024-01-01 00:00:00.123456",
        "2024-01-01T00:00:00+05:30",
        datetime(2024, 1, 1),
        date(2024, 1, 1),
    ],
)
def test_is_datetime_value_accepts_dates(value):
    assert is_datetime_value(value)


@pytest.mark.parametrize(
    "value", ["x') OR 1=1 --", "2024-01-01' OR '1'='1", "2024-01-01\n", "last year", 5, ["2024-01-01"]]
)
def test_is_datetime_value_rejects_other_values(value):
    assert not is_datetime_value(value)


def test_datatype_cast_refuses_non_date_values():
    project = Project(models=[simple_model], views=[simple_view])
    field = project.get_field("simple.order_date")

    with pytest.raises(QueryError):
        datatype_cast(field, "x') OR 1=1 --")
