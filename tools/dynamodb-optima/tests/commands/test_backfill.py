"""Offline CLI regression for #371 with real landing files and served shards."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock

import pytest
from click.testing import CliRunner

from dynamodb_optima import paths
from dynamodb_optima.aws.client import AWSClientManager
from dynamodb_optima.cli import main
from dynamodb_optima.database import connection, lake

ACCOUNT, REGION, TABLE = "111122223333", "us-east-1", "orders"
START = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(
    days=20
)
END = START + timedelta(hours=1)


def run(start=START, end=END, *args):
    return CliRunner().invoke(
        main,
        [
            "backfill",
            "--table",
            TABLE,
            "--region",
            REGION,
            "--start",
            start.strftime("%Y-%m-%dT%H:%M"),
            "--end",
            end.strftime("%Y-%m-%dT%H:%M"),
            *args,
        ],
    )


@pytest.fixture
def clients(tmp_path, monkeypatch):
    monkeypatch.setattr(paths, "_project_root_override", tmp_path)
    monkeypatch.setattr(connection, "_db_manager", None)
    monkeypatch.setattr("dynamodb_optima.cli.configure_logging", lambda: None)
    db = connection.get_database_manager()
    db.execute_query(
        "INSERT INTO table_metadata (account_id, region, table_name) VALUES (?, ?, ?)",
        [ACCOUNT, REGION, TABLE],
    )
    sts, cw = AsyncMock(), AsyncMock()
    sts.__aenter__.return_value.get_caller_identity.return_value = {"Account": ACCOUNT}
    factory = AsyncMock(
        side_effect=lambda service, region: {"sts": sts, "cloudwatch": cw}[service]
    )
    monkeypatch.setattr(AWSClientManager, "get_async_client", factory)
    yield sts, cw, cw.__aenter__.return_value.get_metric_data
    db.close_all_connections()


def row(ts, op, value, table=TABLE):
    return {
        "account_id": ACCOUNT,
        "region": REGION,
        "table_name": table,
        "resource_name": table,
        "resource_type": "TABLE",
        "metric_name": "SuccessfulRequestLatency",
        "operation": op,
        "operation_type": None,
        "statistic": "SampleCount",
        "period_seconds": 300,
        "timestamp": ts,
        "value": value,
        "unit": "Count",
        "dimensions": {"TableName": table, "Operation": op},
    }


def read(table=TABLE):
    df = lake.read_metrics(ACCOUNT, REGION, table, START, END)
    if df.empty:
        return []
    return sorted(
        (r.timestamp, r.operation, r.statistic, r.period_seconds, r.value)
        for r in df.itertuples()
    )


def page(params):
    results = []
    for query in params["MetricDataQueries"]:
        stat = query["MetricStat"]
        metric = stat["Metric"]
        assert metric["MetricName"] == "SuccessfulRequestLatency"
        dims = {d["Name"]: d["Value"] for d in metric["Dimensions"]}
        assert dims["TableName"] == TABLE
        result = {
            "Id": query["Id"],
            "StatusCode": "Complete",
            "Timestamps": [],
            "Values": [],
        }
        if dims["Operation"] == "Query" and stat["Stat"] == "SampleCount":
            result.update(Timestamps=[params["StartTime"]], Values=[11.0])
        results.append(result)
    return {"MetricDataResults": results}


def test_repair_with_current_latest_timestamps(clients):
    sts, cw, fetch = clients
    latest = END - timedelta(minutes=5)
    lake.write_metrics(
        [
            row(START, "PutItem", 7),
            row(latest, "PutItem", 8),
            row(latest, "Query", 12),
            row(END, "Query", 13),
            row(START, "Query", 42, "other"),
        ],
        "damaged",
    )
    lake.compact_partition(ACCOUNT, REGION, TABLE)
    before = read()
    other = read("other")
    assert before == [
        (START, "PutItem", "SampleCount", 300, 7),
        (latest, "PutItem", "SampleCount", 300, 8),
        (latest, "Query", "SampleCount", 300, 12),
        (END, "Query", "SampleCount", 300, 13),
    ]
    assert other == [(START, "Query", "SampleCount", 300, 42)]
    fetch.side_effect = lambda **params: page(params)
    for _ in range(2):
        result = run()
        assert result.exit_code == 0, result.output
        assert "Skipping 60s data" in result.output
        assert f"{ACCOUNT}/{REGION}/{TABLE} 300s: 1 points returned" in result.output
        assert read() == sorted(before + [(START, "Query", "SampleCount", 300, 11)])
        assert read("other") == other
        assert fetch.call_args.kwargs["StartTime"] == START
        assert fetch.call_args.kwargs["EndTime"] == END
        assert {
            q["MetricStat"]["Period"]
            for q in fetch.call_args.kwargs["MetricDataQueries"]
        } == {300}
    assert fetch.await_count == 2
    assert sts.__aexit__.await_count == cw.__aexit__.await_count == 2


def test_failed_second_page_then_replay(clients):
    _, cw, fetch = clients

    def paginated(**params):
        response = page(params)
        if "NextToken" not in params:
            response["NextToken"] = "next"
            for result in response["MetricDataResults"]:
                result["StatusCode"] = "PartialData"
        else:
            assert params["NextToken"] == "next"
            for result in response["MetricDataResults"]:
                if result["Timestamps"]:
                    result.update(
                        Timestamps=[START + timedelta(minutes=5)], Values=[14.0]
                    )
        return response

    def fail(**params):
        if "NextToken" in params:
            raise RuntimeError("page two failed")
        return paginated(**params)

    fetch.side_effect = fail
    result = run()
    assert result.exit_code == 1
    assert "page two failed" in result.output
    cw.__aexit__.assert_awaited_once()
    first = (START, "Query", "SampleCount", 300, 11)
    assert read() == [first]

    fetch.side_effect = paginated
    result = run()
    assert result.exit_code == 0, result.output
    assert read() == [
        first,
        (START + timedelta(minutes=5), "Query", "SampleCount", 300, 14),
    ]


@pytest.mark.parametrize(
    "change,message",
    [
        ({"StatusCode": "PartialData"}, "PartialData"),
        ({"StatusCode": "Forbidden"}, "Forbidden"),
        ({"Values": [1], "Timestamps": []}, "Mismatched timestamps"),
        ({"Values": [1], "Timestamps": [END]}, "outside the requested window"),
        ({"Id": "unknown"}, "Unexpected CloudWatch query ID"),
    ],
)
def test_bad_page_never_committed(clients, change, message):
    _, _, fetch = clients

    def invalid(**params):
        response = page(params)
        response["MetricDataResults"][0].update(change)
        return response

    fetch.side_effect = invalid
    result = run()
    assert result.exit_code == 1
    assert message in result.output
    assert read() == []


def test_wrong_account(clients):
    sts, cw, fetch = clients
    sts.__aenter__.return_value.get_caller_identity.return_value = {
        "Account": "999999999999"
    }
    result = run()
    assert result.exit_code == 1
    assert "999999999999/us-east-1/orders" in result.output
    cw.__aenter__.assert_not_awaited()
    fetch.assert_not_awaited()


@pytest.mark.parametrize(
    "start,end,extra",
    [
        (START, START, []),
        (END, START, []),
        (START, END, ["--truncate"]),
        (START + timedelta(minutes=1), END, []),
        (START, END + timedelta(days=30), []),
        (START - timedelta(days=60), START - timedelta(days=59), []),
    ],
)
def test_invalid_window_no_aws(clients, start, end, extra):
    sts, _, _ = clients
    assert run(start, end, *extra).exit_code == 2
    sts.__aenter__.assert_not_awaited()


def test_both_resolutions_and_empty_series(clients):
    _, _, fetch = clients
    start, end = START + timedelta(days=18), END + timedelta(days=18)

    def empty_then_occupied(**params):
        response = page(params)
        for result, query in zip(
            response["MetricDataResults"], params["MetricDataQueries"]
        ):
            if result["Values"]:
                result.update(Timestamps=[], Values=[])
            stat = query["MetricStat"]
            if (
                stat["Period"] == 300
                and stat["Stat"] == "Maximum"
                and {"Name": "Operation", "Value": "GetItem"}
                in stat["Metric"]["Dimensions"]
            ):
                result.update(Timestamps=[start], Values=[4.5])
        return response

    fetch.side_effect = empty_then_occupied
    result = run(start, end)
    assert result.exit_code == 0, result.output
    assert "60s: 0 points returned" in result.output
    assert "300s: 1 points returned" in result.output
    assert [
        call.kwargs["MetricDataQueries"][0]["MetricStat"]["Period"]
        for call in fetch.await_args_list
    ] == [60, 300]
    df = lake.read_metrics(ACCOUNT, REGION, TABLE, start, end)
    assert list(zip(df.operation, df.statistic, df.unit, df.value)) == [
        ("GetItem", "Maximum", "Milliseconds", 4.5)
    ]


def test_interrupted_fetch_keeps_first_page(clients):
    _, cw, fetch = clients

    def interrupt(**params):
        if "NextToken" in params:
            raise KeyboardInterrupt
        return dict(page(params), NextToken="next")

    fetch.side_effect = interrupt
    result = run()
    assert result.exit_code == 1
    assert "Aborted" in result.output
    cw.__aexit__.assert_awaited_once()
    assert read() == [(START, "Query", "SampleCount", 300, 11)]


def test_retention_crossing(clients):
    _, _, fetch = clients
    fetch.side_effect = lambda **params: page(params)
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    result = run(now - timedelta(days=70), now - timedelta(days=1))
    assert result.exit_code == 0, result.output
    assert [call.kwargs["StartTime"] for call in fetch.await_args_list] == [
        now - timedelta(days=15) + timedelta(hours=1),
        now - timedelta(days=63) + timedelta(hours=1),
    ]


def test_incomplete_response(clients):
    _, _, fetch = clients
    fetch.return_value = {"MetricDataResults": []}
    result = run()
    assert result.exit_code == 1
    assert "Incomplete CloudWatch results" in result.output
    assert read() == []


def test_failed_write_surfaces_cause(clients, monkeypatch):
    _, cw, fetch = clients
    fetch.side_effect = lambda **params: page(params)

    def fail_write(*args, **kwargs):
        raise OSError("disk full")

    monkeypatch.setattr(lake, "write_metrics", fail_write)
    result = run()
    assert result.exit_code == 1
    assert "disk full" in result.output
    cw.__aexit__.assert_awaited_once()
    assert read() == []


def test_repeated_token_stops_before_writing_second_page(clients):
    _, _, fetch = clients

    def repeated(**params):
        response = page(params)
        if "NextToken" in params:
            for item in response["MetricDataResults"]:
                if item["Values"]:
                    item["Values"] = [999]
        return dict(response, NextToken="same")

    fetch.side_effect = repeated
    result = run()
    assert result.exit_code == 1
    assert "repeated its pagination token" in result.output
    assert fetch.await_count == 2
    assert read() == [(START, "Query", "SampleCount", 300, 11)]
