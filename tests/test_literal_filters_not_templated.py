import pytest

template = "'{{ 6 * 7 }}'"


@pytest.mark.query
def test_where_literal_is_not_rendered(connection):
    query = connection.get_sql_query(
        metrics=["total_item_revenue"],
        dimensions=["customers.region"],
        where="${customers.region} = " + template,
    )

    assert "customers.region = " + template in query
    assert "'42'" not in query


@pytest.mark.query
def test_having_literal_is_not_rendered(connection):
    query = connection.get_sql_query(
        metrics=["total_item_revenue"],
        dimensions=["customers.region"],
        having="${total_item_revenue} > " + template,
    )

    assert "(SUM(order_lines.revenue)) > " + template in query
    assert "'42'" not in query


@pytest.mark.query
def test_mql_where_is_not_rendered(connection):
    query = connection.get_sql_query(
        sql="SELECT * FROM MQL(total_item_revenue BY customers.region WHERE ${customers.region} = "
        + template
        + ")"
    )

    assert template in query
    assert "'42'" not in query


@pytest.mark.query
def test_access_filter_value_is_not_rendered(connection):
    connection.project.set_user({"department": "executive", "owned_region": "{{ 6 * 7 }}"})
    try:
        query = connection.get_sql_query(metrics=["total_revenue"], dimensions=["new_vs_repeat"])
    finally:
        connection.project.set_user({})

    assert "WHERE customers.region='{{ 6 * 7 }}' " in query
    assert "'42'" not in query
