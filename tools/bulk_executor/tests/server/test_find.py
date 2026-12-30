"""Unit tests for the `find` server-side verb.

Covers `python_modules/find.py`:
- print_dynamodb_table_info: generator that prints table info, optionally
  computes delete costs (PROVISIONED vs PAY_PER_REQUEST billing modes)
- run(): argument wiring, connection options, simple count (direct on
  dynamic frame), DataFrame conversion path with WHERE/ORDERBY/LIMIT,
  parse_sort_order (inner fn): asc/desc/default/multi-column/empty-spec,
  DO_FIND branch (S3 write, top-N printing, count <= TOP_N vs > TOP_N),
  DO_DELETE branch (repartitioning, delete_partition inner fn, error
  handling, rate-limiter shutdown), unknown action ValueError

The existing tests/server/conftest.py mocks awsglue, pyspark, and
shared modules at all resolution paths. These tests build on that.
"""

import json
import sys
from unittest.mock import MagicMock, call, patch

import pytest

# find.py imports these modules not covered by conftest
sys.modules.setdefault('awsglue.transforms', MagicMock())
_pyspark_sql = MagicMock()
sys.modules.setdefault('pyspark.sql', _pyspark_sql)
_pyspark_sql_functions = MagicMock()
sys.modules.setdefault('pyspark.sql.functions', _pyspark_sql_functions)

from python_modules import find as find_module

# Star-imported from shared.errors — Mock doesn't populate __all__ so we inject it
if not hasattr(find_module, 'get_error_message'):
    find_module.get_error_message = lambda e: str(e)


# --- Fixtures ---------------------------------------------------------------

@pytest.fixture
def table_info_mocks(monkeypatch):
    """Replace shared.table_info helpers in find's namespace."""
    mocks = MagicMock()
    mocks.get_and_print_dynamodb_table_info = MagicMock(return_value={
        'item_count': 1000,
        'size_bytes': 50000,
        'region_name': 'us-east-1',
        'billing_mode': 'PAY_PER_REQUEST',
        'write_pricing_category': 'WriteRequestUnits',
    })
    mocks.get_and_print_table_scan_cost = MagicMock(return_value=0.50)
    mocks.get_dynamodb_throughput_configs = MagicMock(return_value={'throughput': 'val'})

    monkeypatch.setattr(find_module, 'get_and_print_dynamodb_table_info',
                        mocks.get_and_print_dynamodb_table_info)
    monkeypatch.setattr(find_module, 'get_and_print_table_scan_cost',
                        mocks.get_and_print_table_scan_cost)
    monkeypatch.setattr(find_module, 'get_dynamodb_throughput_configs',
                        mocks.get_dynamodb_throughput_configs)
    return mocks


@pytest.fixture
def pricing_mock(monkeypatch):
    """Mock PricingUtility used in delete cost estimation."""
    pricing_instance = MagicMock()
    pricing_instance.get_on_demand_capacity_pricing = MagicMock(
        return_value={'WriteRequestUnits': '0.000001'}
    )
    pricing_cls = MagicMock(return_value=pricing_instance)
    monkeypatch.setattr(find_module, 'PricingUtility', pricing_cls)
    return pricing_cls


@pytest.fixture
def boto3_session_mock(monkeypatch):
    """Mock boto3.Session() used for region_name in print_dynamodb_table_info."""
    session = MagicMock()
    session.region_name = 'us-west-2'
    session_cls = MagicMock(return_value=session)
    monkeypatch.setattr(find_module, 'boto3', MagicMock(Session=session_cls, client=MagicMock()))
    return session_cls


@pytest.fixture
def glue_context():
    """Mock GlueContext with a dynamic frame that supports count() and toDF()."""
    ctx = MagicMock()
    dynamic_frame = MagicMock()
    dynamic_frame.count = MagicMock(return_value=42)
    df = MagicMock()
    df.filter = MagicMock(return_value=df)
    df.orderBy = MagicMock(return_value=df)
    df.limit = MagicMock(return_value=df)
    df.count = MagicMock(return_value=5)
    df.cache = MagicMock(return_value=df)
    df.toJSON = MagicMock(return_value=MagicMock())
    df.select = MagicMock(return_value=df)
    df.repartition = MagicMock(return_value=df)
    dynamic_frame.toDF = MagicMock(return_value=df)
    ctx.create_dynamic_frame.from_options = MagicMock(return_value=dynamic_frame)
    return ctx


@pytest.fixture
def base_args():
    """Minimal parsed_args for a find action."""
    return {
        'splits': '100',
        'table': 'test-table',
        'where': None,
        'orderby': None,
        'limit': None,
        'XAction': 'find',
        's3-bucket-name': 'my-bucket',
        'JOB_RUN_ID': 'run-123',
    }


# --- print_dynamodb_table_info -----------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Tracked in followup: rewrite to assert against wrapper boundary.")
class TestPrintDynamodbTableInfo:
    """Generator that prints table info and optionally computes delete costs."""

    def test_non_delete_yields_table_info_and_completes(
        self, table_info_mocks, boto3_session_mock
    ):
        """Lines 28-31, 57: non-delete path calls info/cost helpers then yields."""
        gen = find_module.print_dynamodb_table_info('my-table', False)
        result = next(gen)

        table_info_mocks.get_and_print_dynamodb_table_info.assert_called_once_with('my-table')
        table_info_mocks.get_and_print_table_scan_cost.assert_called_once()
        assert result is None or result == table_info_mocks.get_and_print_dynamodb_table_info.return_value

    def test_non_delete_second_next_returns_stop_iteration(
        self, table_info_mocks, boto3_session_mock
    ):
        """Line 57: final yield prevents StopIteration on second next()."""
        gen = find_module.print_dynamodb_table_info('t', False)
        next(gen)
        # Second next should hit the final yield (line 57), not StopIteration
        try:
            next(gen)
        except StopIteration:
            pass  # Expected after the final yield is consumed

    def test_kwargs_passed_through_to_scan_cost(
        self, table_info_mocks, boto3_session_mock
    ):
        """Line 31: kwargs forwarded to get_and_print_table_scan_cost."""
        gen = find_module.print_dynamodb_table_info('t', False, fraction=0.5)
        next(gen)

        call_kwargs = table_info_mocks.get_and_print_table_scan_cost.call_args
        assert call_kwargs.kwargs.get('fraction') == 0.5, \
            "fraction kwarg passed through"

    def test_delete_provisioned_prints_provisioned_cost(
        self, table_info_mocks, boto3_session_mock, pricing_mock, capsys
    ):
        """Lines 34-56: is_delete=True with PROVISIONED billing prints provisioned cost."""
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 1000,
            'size_bytes': 50000,
            'billing_mode': 'PROVISIONED',
            'write_pricing_category': 'WriteRequestUnits',
        }
        gen = find_module.print_dynamodb_table_info('t', True)
        next(gen)
        gen.send(500)

        out = capsys.readouterr().out
        assert 'Provisioned' in out or 'provisioned' in out, \
            "PROVISIONED billing mode triggers provisioned cost line"
        assert '500' in out, "delete_count appears in output"

    def test_delete_pay_per_request_prints_ondemand_cost(
        self, table_info_mocks, boto3_session_mock, pricing_mock, capsys
    ):
        """Lines 34-56: is_delete=True with PAY_PER_REQUEST prints on-demand cost."""
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 1000,
            'size_bytes': 50000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }
        gen = find_module.print_dynamodb_table_info('t', True)
        next(gen)
        gen.send(200)

        out = capsys.readouterr().out
        assert 'On-demand' in out or 'on-demand' in out or 'On-Demand' in out, \
            "PAY_PER_REQUEST billing triggers on-demand cost line"

    def test_delete_cost_math(
        self, table_info_mocks, boto3_session_mock, pricing_mock, capsys
    ):
        """Lines 38-44: avg_size, write_units, cost computation."""
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 99,  # +1 in denominator = 100
            'size_bytes': 10000,  # avg_size = ceil(10000/100) = 100
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }
        gen = find_module.print_dynamodb_table_info('t', True)
        next(gen)
        gen.send(10)  # delete_count = 10

        out = capsys.readouterr().out
        # avg_size = ceil(10000/100) = 100, avg_write_units = ceil(100/1024) = 1
        # write_units = 10 * 1 = 10
        assert '10' in out, "write units or delete count in output"

    def test_delete_avoids_division_by_zero(
        self, table_info_mocks, boto3_session_mock, pricing_mock, capsys
    ):
        """Line 38: item_count=0 uses +1 to avoid division by zero."""
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 0,
            'size_bytes': 1024,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }
        gen = find_module.print_dynamodb_table_info('t', True)
        next(gen)
        # Should not raise ZeroDivisionError
        gen.send(5)

    def test_delete_unknown_billing_mode_prints_neither_cost_line(
        self, table_info_mocks, boto3_session_mock, pricing_mock, capsys
    ):
        """Lines 52-55: billing_mode not PROVISIONED or PAY_PER_REQUEST skips both cost prints."""
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100,
            'size_bytes': 5000,
            'billing_mode': 'UNKNOWN_MODE',
            'write_pricing_category': 'WriteRequestUnits',
        }
        gen = find_module.print_dynamodb_table_info('t', True)
        next(gen)
        gen.send(10)

        out = capsys.readouterr().out
        assert 'Approx DynamoDB cost for provisioned' not in out
        assert 'Approx DynamoDB cost for On-demand' not in out
        assert 'Write units required' in out, "common print still appears"


# --- run(): Simple count (no DataFrame conversion) ----------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunSimpleCount:
    """The fast path: DO_COUNT with no WHERE/ORDERBY/LIMIT uses dynamic frame
    count directly, avoiding DataFrame conversion."""

    def test_simple_count_prints_dynamic_frame_count(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 118-119: simple count path."""
        args = {
            'splits': '200', 'table': 'my-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)
        out = capsys.readouterr().out
        assert '42' in out, "dynamic frame count (42) printed directly"

    def test_simple_count_does_not_set_numberOfScans(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 74: simple count skips numberOfScans=2 kwarg."""
        args = {
            'splits': '200', 'table': 'my-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        scan_cost_call = table_info_mocks.get_and_print_table_scan_cost.call_args
        # Should NOT have numberOfScans in kwargs
        if scan_cost_call.kwargs:
            assert 'numberOfScans' not in scan_cost_call.kwargs

    def test_count_with_where_uses_dataframe(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 74, 122-158: count + WHERE forces DataFrame path."""
        args = {
            'splits': '200', 'table': 'my-table',
            'where': 'attr > 5', 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 7

        find_module.run(MagicMock(), MagicMock(), glue_context, args)
        out = capsys.readouterr().out
        assert '7' in out, "DataFrame count used when WHERE present"
        df.filter.assert_called_once_with('attr > 5')

    def test_count_with_where_does_not_set_numberOfScans(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """DataFrame connector reads once; no double-scan pricing multiplier."""
        args = {
            'splits': '200', 'table': 'my-table',
            'where': 'x = 1', 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        scan_cost_call = table_info_mocks.get_and_print_table_scan_cost.call_args
        assert 'numberOfScans' not in (scan_cost_call.kwargs or {})


# --- run(): Connection options ------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunConnectionOptions:
    """Connection options wired from parsed_args into glue_context."""

    def test_connection_options_include_table_and_splits(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 103-108: table name and splits in connection options."""
        args = {
            'splits': '150', 'table': 'conn-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        from_options_call = glue_context.create_dynamic_frame.from_options.call_args
        conn_opts = from_options_call.kwargs['connection_options']
        assert conn_opts['dynamodb.input.tableName'] == 'conn-table'
        assert conn_opts['dynamodb.splits'] == '150'
        assert conn_opts['dynamodb.consistentRead'] == 'false'

    def test_throughput_configs_merged_into_connection_options(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 107: get_dynamodb_throughput_configs result merged into opts."""
        table_info_mocks.get_dynamodb_throughput_configs.return_value = {'custom_key': 'custom_val'}
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        from_options_call = glue_context.create_dynamic_frame.from_options.call_args
        conn_opts = from_options_call.kwargs['connection_options']
        assert conn_opts['custom_key'] == 'custom_val'

    def test_throughput_configs_called_with_read_mode(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 107: modes=['read'] passed to get_dynamodb_throughput_configs."""
        args = {
            'splits': '200', 'table': 'read-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        call_args = table_info_mocks.get_dynamodb_throughput_configs.call_args
        assert call_args.args[1] == 'read-table' or \
            call_args.kwargs.get('modes') == ['read'] or \
            ['read'] in call_args.args


# --- run(): parse_sort_order (inner function) ---------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestParseSortOrder:
    """The inner parse_sort_order converts 'col asc, col2 desc' into pyspark
    sort directives. Tested via run() since it's not module-level."""

    def test_single_column_asc(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 90: explicit 'asc' calls pyspark asc()."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'name asc', 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.orderBy.assert_called_once()
        # The orderBy arg is the list from parse_sort_order
        sort_list = df.orderBy.call_args.args[0]
        assert len(sort_list) == 1

    def test_single_column_desc(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 92: explicit 'desc' calls pyspark desc()."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'age desc', 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.orderBy.assert_called_once()

    def test_default_sort_is_asc(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 89: no direction specified defaults to 'asc'."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'score', 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.orderBy.assert_called_once()

    def test_multiple_columns(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 85-86: comma-separated specs produce multiple sort directives."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'a asc, b desc, c', 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        sort_list = df.orderBy.call_args.args[0]
        assert len(sort_list) == 3, "three sort specs parsed"

    def test_empty_spec_in_orderby_raises_value_error(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Empty spec (e.g. trailing comma) fails regex → clean BulkExecutorError."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'col asc,', 'limit': None,
            'XAction': 'count',
        }
        with pytest.raises(find_module.BulkExecutorError, match="Invalid sort specification"):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)

    def test_orderby_sets_needsRepartitioning(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 137: orderBy sets needsRepartitioning=True (observable in delete path)."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'x asc', 'limit': None,
            'XAction': 'delete',
            's3-bucket-name': 'b', 'JOB_RUN_ID': 'j',
        }
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterWorker', MagicMock())

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 3
        df.toJSON.return_value.foreachPartition = MagicMock()

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df.select.assert_called(), "repartitioning selects keys"
        df.repartition.assert_called_with(200)


# --- run(): Error paths -------------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunErrorPaths:
    """WHERE, ORDERBY, LIMIT each wrap exceptions with get_error_message."""

    def test_invalid_where_raises_with_message(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 131-134: filter exception wrapped in 'Invalid where'."""
        monkeypatch.setattr(find_module, 'get_error_message', lambda e: f"msg:{e}")
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.filter.side_effect = RuntimeError('bad filter')

        args = {
            'splits': '200', 'table': 't',
            'where': 'broken', 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        with pytest.raises(Exception, match="Invalid 'where'"):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)

    def test_invalid_orderby_raises_with_message(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 136-140: orderBy exception wrapped in 'Invalid orderby'."""
        monkeypatch.setattr(find_module, 'get_error_message', lambda e: f"msg:{e}")
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.orderBy.side_effect = RuntimeError('bad order')

        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'x asc', 'limit': None,
            'XAction': 'count',
        }
        with pytest.raises(Exception, match="Invalid 'orderby'"):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)

    def test_invalid_limit_raises_with_message(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 141-148: non-integer limit wrapped in 'Invalid limit'."""
        monkeypatch.setattr(find_module, 'get_error_message', lambda e: f"msg:{e}")

        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': 'not-a-number',
            'XAction': 'count',
        }
        with pytest.raises(Exception, match="Invalid 'limit'"):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)

    def test_unknown_action_raises_value_error(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 256: else branch raises ValueError for unknown action."""
        args = {
            'splits': '200', 'table': 't',
            'where': 'x = 1', 'orderby': None, 'limit': None,
            'XAction': 'unknown',
        }
        with pytest.raises(ValueError, match="Logic error"):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)


# --- run(): LIMIT behavior ----------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunLimit:
    """LIMIT converts to int and optionally sets needsRepartitioning."""

    def test_limit_applied_to_dataframe(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Line 143: int(LIMIT) passed to records.limit()."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': '50',
            'XAction': 'count',
        }
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df.limit.assert_called_once_with(50)

    def test_limit_over_1000_sets_repartitioning(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 145: limit > 1000 sets needsRepartitioning (observable in delete)."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': '2000',
            'XAction': 'delete',
            's3-bucket-name': 'b', 'JOB_RUN_ID': 'j',
        }
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterWorker', MagicMock())

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 3
        df.toJSON.return_value.foreachPartition = MagicMock()

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df.repartition.assert_called_with(200), "limit > 1000 triggers repartition"

    def test_limit_under_1000_no_repartitioning(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 145: limit <= 1000 does NOT set needsRepartitioning."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': '500',
            'XAction': 'delete',
            's3-bucket-name': 'b', 'JOB_RUN_ID': 'j',
        }
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterWorker', MagicMock())

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 3
        df.toJSON.return_value.foreachPartition = MagicMock()

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df.repartition.assert_not_called(), "limit <= 1000 skips repartition"


# --- run(): DO_FIND branch ----------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunFindAction:
    """DO_FIND writes JSON to S3 and prints top-N records."""

    def test_find_writes_json_to_s3_location(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args, capsys
    ):
        """Lines 164-176: S3 output location derived from bucket + job_run_id."""
        spark_session = MagicMock()
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock(return_value=spark_session))

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 3
        json_rdd = MagicMock()
        df.toJSON.return_value = json_rdd
        df.limit.return_value.toJSON.return_value.collect.return_value = ['{"a":1}', '{"b":2}', '{"c":3}']

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        out = capsys.readouterr().out
        assert 's3://my-bucket/output/run-123' in out, "S3 path printed"
        spark_session.read.json.assert_called_once_with(json_rdd)

    def test_find_count_le_top_n_prints_all(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args, capsys
    ):
        """Line 180-181: count <= 10 prints 'N matching items:' header."""
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock())
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 3
        df.limit.return_value.toJSON.return_value.collect.return_value = ['{"a":1}', '{"b":2}', '{"c":3}']

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        out = capsys.readouterr().out
        assert '3 matching items:' in out
        assert 'more not printed' not in out

    def test_find_count_gt_top_n_prints_truncated(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args, capsys
    ):
        """Lines 183-188: count > 10 prints first 10 and '...and N more'."""
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock())
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 25
        records = [f'{{"id":{i}}}' for i in range(10)]
        df.limit.return_value.toJSON.return_value.collect.return_value = records

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        out = capsys.readouterr().out
        assert 'First 10 matching items:' in out
        assert '15 more not printed' in out

    def test_find_prints_each_record(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args, capsys
    ):
        """Lines 185-186: each top-N record printed."""
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock())
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 2
        df.limit.return_value.toJSON.return_value.collect.return_value = ['{"x":1}', '{"y":2}']

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        out = capsys.readouterr().out
        assert '{"x":1}' in out
        assert '{"y":2}' in out

    def test_find_caches_dataframe(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args
    ):
        """Line 161: records.cache() called before count."""
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock())
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 1
        df.limit.return_value.toJSON.return_value.collect.return_value = ['{}']

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        df.cache.assert_called_once()

    def test_find_writes_count_items_message(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, base_args, capsys
    ):
        """Line 190: 'Wrote N items in JSON format' message."""
        monkeypatch.setattr(find_module, 'SparkSession', MagicMock())
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 42
        df.limit.return_value.toJSON.return_value.collect.return_value = [f'{{"i":{i}}}' for i in range(10)]

        find_module.run(MagicMock(), MagicMock(), glue_context, base_args)

        out = capsys.readouterr().out
        assert 'Wrote 42 items in JSON format' in out


# --- run(): DO_DELETE branch --------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunDeleteAction:
    """DO_DELETE gets table keys, optionally repartitions, then deletes via
    foreachPartition."""

    def _delete_args(self):
        return {
            'splits': '200', 'table': 'del-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'delete',
            's3-bucket-name': 'bucket', 'JOB_RUN_ID': 'run-1',
        }

    def _setup_delete_mocks(self, monkeypatch, glue_context):
        """Wire up the minimum mocks for the delete path to execute."""
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        agg_instance = MagicMock()
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock(return_value=agg_instance))

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [
                {'AttributeName': 'pk', 'KeyType': 'HASH'},
                {'AttributeName': 'sk', 'KeyType': 'RANGE'},
            ]}
        }
        boto3_mock = MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        )
        monkeypatch.setattr(find_module, 'boto3', boto3_mock)

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 2
        df.toJSON.return_value.foreachPartition = MagicMock()

        return df, agg_instance

    def test_delete_calls_get_table_keys(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 150-155: boto3.client('dynamodb').describe_table called."""
        args = self._delete_args()
        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'id', 'KeyType': 'HASH'}]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 0
        df.toJSON.return_value.foreachPartition = MagicMock()

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        client_mock.describe_table.assert_called_once_with(TableName='del-table')

    def test_delete_sends_count_to_pricing_generator(
        self, monkeypatch, table_info_mocks, glue_context, capsys
    ):
        """Line 234: print_pricing_generator.send(count) passes item count."""
        args = self._delete_args()
        df, _ = self._setup_delete_mocks(monkeypatch, glue_context)
        df.count.return_value = 77

        # PricingUtility mock for the generator's delete path
        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))

        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        out = capsys.readouterr().out
        assert '77' in out, "delete count sent to pricing generator"

    def test_delete_prints_deleted_count(
        self, monkeypatch, table_info_mocks, glue_context, capsys
    ):
        """Line 253: 'Deleted N items' printed after foreachPartition."""
        args = self._delete_args()
        df, _ = self._setup_delete_mocks(monkeypatch, glue_context)
        df.count.return_value = 15

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        out = capsys.readouterr().out
        assert 'Deleted 15 items' in out

    def test_delete_no_repartition_without_orderby_or_large_limit(
        self, monkeypatch, table_info_mocks, glue_context, capsys
    ):
        """Line 225: needsRepartitioning=False skips select/repartition."""
        args = self._delete_args()
        df, _ = self._setup_delete_mocks(monkeypatch, glue_context)

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        df.select.assert_not_called()
        df.repartition.assert_not_called()

    def test_delete_aggregator_shutdown_in_finally(
        self, monkeypatch, table_info_mocks, glue_context, capsys
    ):
        """Line 252: rate_limiter_aggregator.shutdown() in finally block."""
        args = self._delete_args()
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        agg_instance = MagicMock()
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock(return_value=agg_instance))

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 1
        df.toJSON.return_value.foreachPartition = MagicMock(
            side_effect=RuntimeError('partition error')
        )

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        with pytest.raises(RuntimeError, match='partition error'):
            find_module.run(MagicMock(), MagicMock(), glue_context, args)

        agg_instance.shutdown.assert_called_once()

    def test_delete_throughput_configs_write_mode_monitor_format(
        self, monkeypatch, table_info_mocks, glue_context, capsys
    ):
        """Line 246: get_dynamodb_throughput_configs called with write mode and monitor format."""
        args = self._delete_args()
        df, _ = self._setup_delete_mocks(monkeypatch, glue_context)

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        # Second call to get_dynamodb_throughput_configs is for delete (modes=["write"], format="monitor")
        calls = table_info_mocks.get_dynamodb_throughput_configs.call_args_list
        # First call is for connection_options (modes=["read"])
        # Second call is for monitor_options (modes=["write"], format="monitor")
        assert len(calls) >= 2
        second_call = calls[1]
        assert second_call.kwargs.get('modes') == ['write']
        assert second_call.kwargs.get('format') == 'monitor'


# --- delete_partition (inner function) ----------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestDeletePartition:
    """The inner delete_partition function is invoked by foreachPartition.
    We capture the lambda and invoke it to test delete behavior."""

    def _capture_and_run_delete(self, monkeypatch, table_info_mocks, glue_context,
                                 partition_data, rl_worker_mock=None):
        """Set up delete path and capture + invoke the foreachPartition lambda."""
        args = {
            'splits': '200', 'table': 'del-table',
            'where': None, 'orderby': None, 'limit': None,
            'XAction': 'delete',
            's3-bucket-name': 'bucket', 'JOB_RUN_ID': 'run-1',
        }
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())

        if rl_worker_mock is None:
            rl_worker_mock = MagicMock()
            session = MagicMock()
            table = MagicMock()
            bw = MagicMock()
            bw.__enter__ = MagicMock(return_value=bw)
            bw.__exit__ = MagicMock(return_value=False)
            table.batch_writer.return_value = bw
            session.resource.return_value.Table.return_value = table
            rl_worker_mock.get_session.return_value = session
            rl_worker_mock.table = table
            rl_worker_mock.bw = bw

        monkeypatch.setattr(find_module, 'RateLimiterWorker', MagicMock(return_value=rl_worker_mock))

        client_mock = MagicMock()
        client_mock.describe_table.return_value = {
            'Table': {'KeySchema': [
                {'AttributeName': 'pk', 'KeyType': 'HASH'},
                {'AttributeName': 'sk', 'KeyType': 'RANGE'},
            ]}
        }
        monkeypatch.setattr(find_module, 'boto3', MagicMock(
            Session=MagicMock(return_value=MagicMock(region_name='us-east-1')),
            client=MagicMock(return_value=client_mock)
        ))

        pricing_instance = MagicMock()
        pricing_instance.get_on_demand_capacity_pricing.return_value = {'WriteRequestUnits': '0.001'}
        monkeypatch.setattr(find_module, 'PricingUtility', MagicMock(return_value=pricing_instance))
        table_info_mocks.get_and_print_dynamodb_table_info.return_value = {
            'item_count': 100, 'size_bytes': 5000,
            'billing_mode': 'PAY_PER_REQUEST',
            'write_pricing_category': 'WriteRequestUnits',
        }

        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = len(partition_data)

        captured_fn = []

        def capture_foreach_partition(fn):
            captured_fn.append(fn)

        df.toJSON.return_value.foreachPartition = capture_foreach_partition

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        # Now invoke the captured lambda with our partition data
        assert len(captured_fn) == 1
        captured_fn[0](iter(partition_data))

        return rl_worker_mock

    def test_deletes_items_by_key(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 215-219: each record parsed, keys extracted, delete_item called."""
        partition = [
            json.dumps({'pk': 'a', 'sk': '1', 'data': 'x'}),
            json.dumps({'pk': 'b', 'sk': '2', 'data': 'y'}),
        ]
        rl_mock = self._capture_and_run_delete(monkeypatch, table_info_mocks, glue_context, partition)

        bw = rl_mock.bw
        assert bw.delete_item.call_count == 2
        keys_deleted = [c.kwargs['Key'] for c in bw.delete_item.call_args_list]
        assert {'pk': 'a', 'sk': '1'} in keys_deleted
        assert {'pk': 'b', 'sk': '2'} in keys_deleted

    def test_delete_item_error_prints_but_continues(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 220-221: exception in delete_item prints error, continues loop."""
        rl_worker_mock = MagicMock()
        session = MagicMock()
        table = MagicMock()
        bw = MagicMock()
        bw.__enter__ = MagicMock(return_value=bw)
        bw.__exit__ = MagicMock(return_value=False)
        bw.delete_item = MagicMock(side_effect=[RuntimeError('throttled'), None])
        table.batch_writer.return_value = bw
        session.resource.return_value.Table.return_value = table
        rl_worker_mock.get_session.return_value = session
        rl_worker_mock.table = table
        rl_worker_mock.bw = bw

        partition = [
            json.dumps({'pk': 'a', 'sk': '1'}),
            json.dumps({'pk': 'b', 'sk': '2'}),
        ]
        self._capture_and_run_delete(
            monkeypatch, table_info_mocks, glue_context, partition,
            rl_worker_mock=rl_worker_mock
        )

        out = capsys.readouterr().out
        assert 'Error deleting item' in out
        assert bw.delete_item.call_count == 2, "continues after first error"

    def test_rate_limiter_worker_shutdown_in_finally(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 223: rate_limiter_worker.shutdown() called in finally."""
        partition = [json.dumps({'pk': 'x', 'sk': 'y'})]
        rl_mock = self._capture_and_run_delete(monkeypatch, table_info_mocks, glue_context, partition)

        rl_mock.shutdown.assert_called_once()

    def test_rate_limiter_worker_shutdown_even_on_error(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 223: shutdown called even when batch_writer raises."""
        rl_worker_mock = MagicMock()
        session = MagicMock()
        table = MagicMock()
        # batch_writer context manager raises on __enter__
        bw = MagicMock()
        bw.__enter__ = MagicMock(side_effect=RuntimeError('connection failed'))
        bw.__exit__ = MagicMock(return_value=False)
        table.batch_writer.return_value = bw
        session.resource.return_value.Table.return_value = table
        rl_worker_mock.get_session.return_value = session
        rl_worker_mock.table = table
        rl_worker_mock.bw = bw

        partition = [json.dumps({'pk': 'x', 'sk': 'y'})]

        # The error will propagate from the partition function but shutdown should still be called
        with pytest.raises(RuntimeError, match='connection failed'):
            self._capture_and_run_delete(
                monkeypatch, table_info_mocks, glue_context, partition,
                rl_worker_mock=rl_worker_mock
            )

        rl_worker_mock.shutdown.assert_called_once()

    def test_delete_partition_uses_config_with_timeouts(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Lines 203-209: Config with connect_timeout=4, read_timeout=4, 50 retries."""
        seen_configs = []

        rl_worker_mock = MagicMock()
        session = MagicMock()

        def capture_resource(svc, **kwargs):
            if 'config' in kwargs:
                seen_configs.append(kwargs['config'])
            resource = MagicMock()
            table = MagicMock()
            bw = MagicMock()
            bw.__enter__ = MagicMock(return_value=bw)
            bw.__exit__ = MagicMock(return_value=False)
            table.batch_writer.return_value = bw
            resource.Table.return_value = table
            return resource

        session.resource = capture_resource
        rl_worker_mock.get_session.return_value = session
        # Provide dummy attributes for the assertion helper
        rl_worker_mock.table = MagicMock()
        rl_worker_mock.bw = MagicMock()
        rl_worker_mock.bw.__enter__ = MagicMock(return_value=rl_worker_mock.bw)
        rl_worker_mock.bw.__exit__ = MagicMock(return_value=False)
        rl_worker_mock.table.batch_writer.return_value = rl_worker_mock.bw

        partition = [json.dumps({'pk': 'a', 'sk': 'b'})]
        self._capture_and_run_delete(
            monkeypatch, table_info_mocks, glue_context, partition,
            rl_worker_mock=rl_worker_mock
        )

        assert len(seen_configs) == 1
        cfg = seen_configs[0]
        assert cfg.connect_timeout == 4.0
        assert cfg.read_timeout == 4.0
        assert cfg.retries['mode'] == 'standard'
        assert cfg.retries['total_max_attempts'] == 50


# --- delete_partition with a real boto3 batch_writer ----------------------------

class _FakeBatchWriteItem:
    """Answers BatchWriteItem in place of the network, via botocore's before-send event.

    The real boto3 batch_writer sits in front of it, so the buffering (25 requests per
    call, resending UnprocessedItems on the next flush) is the real thing. That is the
    point: the bug lives in where the batch_writer flushes, which a mocked batch_writer
    cannot show.

    A request whose keys include anything in `denied` gets an AccessDeniedException.
    The first `unprocessed_first` items of the first successful request come back as
    UnprocessedItems. The request numbered `invalid_on_request` (1-based) gets a
    ValidationException, which no verb expects. `remaining` is every key not yet deleted.
    """

    def __init__(self, keys, denied=(), unprocessed_first=0, invalid_on_request=None):
        self.remaining = set(keys)
        self.denied = set(denied)
        self.unprocessed_first = unprocessed_first
        self.invalid_on_request = invalid_on_request
        self.request_sizes = []

    def __call__(self, request, **kwargs):
        from botocore.awsrequest import AWSResponse

        class Raw:
            def __init__(self, body):
                self.body = body

            def stream(self, *args, **kwargs):
                yield self.body

        (table_requests,) = json.loads(request.body)['RequestItems'].values()
        keys = [r['DeleteRequest']['Key']['pk']['S'] for r in table_requests]
        self.request_sizes.append(len(keys))

        if self.denied & set(keys):
            body = {'__type': 'com.amazon.coral.service#AccessDeniedException',
                    'Message': 'User is not authorized to perform: dynamodb:BatchWriteItem'}
            return AWSResponse(request.url, 400, {}, Raw(json.dumps(body).encode()))
        if len(self.request_sizes) == self.invalid_on_request:
            body = {'__type': 'com.amazon.coral.service#ValidationException',
                    'Message': 'The provided key element does not match the schema'}
            return AWSResponse(request.url, 400, {}, Raw(json.dumps(body).encode()))

        unprocessed, keys = keys[:self.unprocessed_first], keys[self.unprocessed_first:]
        self.unprocessed_first = 0
        self.remaining -= set(keys)
        body = {'UnprocessedItems': {}}
        if unprocessed:
            body['UnprocessedItems'] = {'del-table': [
                {'DeleteRequest': {'Key': {'pk': {'S': k}}}} for k in unprocessed]}
        return AWSResponse(request.url, 200, {}, Raw(json.dumps(body).encode()))


class _FakeAccumulator:
    """Spark's accumulator, minus Spark: add() merges into value."""

    def __init__(self, value):
        self.value = value

    def add(self, amount):
        if isinstance(self.value, list):
            self.value.extend(amount)
        else:
            self.value += amount


class TestDeletePartitionBatching:
    """delete_partition runs inside run()'s foreachPartition, so each test drives run()
    with the partitions' records, a real boto3 session and a fake BatchWriteItem.

    The batch_writer flushes inside delete_item every 25 records, and once more when
    the `with` block exits. Whichever flush a denial or throttle lands on, the job must
    fail with the cause rather than count a lost batch of 25 as one failed item.
    """

    @pytest.fixture(autouse=True)
    def real_error_helpers(self, monkeypatch):
        """tests/server/conftest.py mocks shared.errors; restore what the worker
        classification reads."""
        from python_modules.shared import worker_errors

        def get_error_code(e):
            return getattr(e, 'response', {}).get('Error', {}).get('Code')

        def get_error_message(e):
            return getattr(e, 'response', {}).get('Error', {}).get('Message') or str(e)

        monkeypatch.setattr(worker_errors, 'get_error_code', get_error_code)
        monkeypatch.setattr(worker_errors, 'get_error_message', get_error_message)
        monkeypatch.setattr(find_module, 'get_error_message', get_error_message)
        monkeypatch.setattr(find_module, 'ListAccumulator', MagicMock(), raising=False)

    def _run_delete(self, monkeypatch, table_info_mocks, pricing_mock,
                    boto3_session_mock, server, partitions):
        """Run the delete verb over `partitions` (lists of JSON lines). Returns the
        failure accumulator; raises whatever the driver raises."""
        import boto3
        session = boto3.session.Session(
            aws_access_key_id='AKIDEXAMPLE', aws_secret_access_key='secret',
            region_name='us-east-1')
        session.events.register('before-send.dynamodb.BatchWriteItem', server)

        class Worker:
            def __init__(self, **kwargs):
                pass

            def get_session(self):
                return session

            def shutdown(self):
                pass

        monkeypatch.setattr(find_module, 'RateLimiterWorker', Worker)
        monkeypatch.setattr(find_module, 'RateLimiterSharedConfig', MagicMock())
        monkeypatch.setattr(find_module, 'RateLimiterAggregator', MagicMock())
        find_module.boto3.client.return_value.describe_table.return_value = {
            'Table': {'KeySchema': [{'AttributeName': 'pk', 'KeyType': 'HASH'}]}}

        df = MagicMock()
        df.count.return_value = sum(len(p) for p in partitions)
        df.cache.return_value = df
        df.toJSON.return_value.foreachPartition = \
            lambda fn: [fn(iter(p)) for p in partitions]
        monkeypatch.setattr(find_module, 'read_dynamodb_dataframe', lambda *a, **k: df)

        accumulators = []

        def accumulator(value, param=None):
            accumulators.append(_FakeAccumulator(value))
            return accumulators[-1]

        spark_context = MagicMock()
        spark_context.accumulator = accumulator
        args = {'splits': '200', 'table': 'del-table', 'where': None, 'orderby': None,
                'limit': None, 'XAction': 'delete', 's3-bucket-name': 'bucket',
                'JOB_RUN_ID': 'run-1'}
        try:
            find_module.run(MagicMock(), spark_context, MagicMock(), args)
        finally:
            self.failure_accumulator = accumulators[0]

    @staticmethod
    def _records(count):
        return [json.dumps({'pk': f'k{i:03d}', 'data': 'x'}) for i in range(count)]

    def test_batch_denied_inside_the_loop_fails_the_job_when_the_flush_is_in_delete_item(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock, capsys
    ):
        records = self._records(60)
        server = _FakeBatchWriteItem([f'k{i:03d}' for i in range(60)], denied={'k005'})

        with pytest.raises(find_module.BulkExecutorError) as raised:
            self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                             boto3_session_mock, server, [records])

        assert str(raised.value) == (
            'Deleted 0 of 60 items before failing. Error during delete: '
            'User is not authorized to perform: dynamodb:BatchWriteItem')
        assert self.failure_accumulator.value == 0, \
            "a lost batch is not one failed item"
        assert len(server.remaining) == 60
        assert 'Deleted 0 items' not in capsys.readouterr().out

    def test_batch_denied_in_the_final_flush_reports_how_many_were_deleted(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock
    ):
        server = _FakeBatchWriteItem([f'k{i:03d}' for i in range(60)], denied={'k055'})

        with pytest.raises(find_module.BulkExecutorError) as raised:
            self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                             boto3_session_mock, server, [self._records(60)])

        assert str(raised.value).startswith(
            'Deleted 50 of 60 items before failing. Error during delete: ')
        assert server.request_sizes == [25, 25, 10]
        assert server.remaining == {f'k{i:03d}' for i in range(50, 60)}, \
            "the 50 counted are the 50 gone: the denied request is not counted"

    def test_unprocessed_items_are_not_counted_as_deleted(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock
    ):
        """5 of the first 25 come back unprocessed and are resent with the next batch;
        the last batch is denied. Deleted = 20 + 25 = 45, not the 50 sent and accepted."""
        server = _FakeBatchWriteItem(
            [f'k{i:03d}' for i in range(60)], denied={'k059'}, unprocessed_first=5)

        with pytest.raises(find_module.BulkExecutorError) as raised:
            self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                             boto3_session_mock, server, [self._records(60)])

        assert str(raised.value).startswith(
            'Deleted 45 of 60 items before failing. Error during delete: ')
        assert server.request_sizes == [25, 25, 15]
        assert len(server.remaining) == 15

    def test_unprocessed_items_are_resent_and_the_job_succeeds(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock, capsys
    ):
        server = _FakeBatchWriteItem(
            [f'k{i:03d}' for i in range(60)], unprocessed_first=5)

        self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                         boto3_session_mock, server, [self._records(60)])

        assert server.remaining == set()
        assert 'Deleted 60 items' in capsys.readouterr().out

    def test_unexpected_batch_error_keeps_its_traceback_and_gets_the_count(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock, capsys
    ):
        """Not an environmental code, so not understood: stays an Exception."""
        server = _FakeBatchWriteItem([f'k{i:03d}' for i in range(30)], invalid_on_request=2)

        with pytest.raises(Exception) as raised:
            self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                             boto3_session_mock, server, [self._records(30)])

        assert not isinstance(raised.value, find_module.BulkExecutorError)
        assert str(raised.value).startswith(
            'Deleted 25 of 30 items before failing. Error during delete: ClientError: The provided key element')
        assert 'Traceback' in capsys.readouterr().out

    def test_malformed_records_are_counted_and_the_rest_are_deleted(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock, capsys
    ):
        records = self._records(30)
        records.insert(3, '{not json')
        records.insert(10, json.dumps({'data': 'no key attribute'}))
        server = _FakeBatchWriteItem([f'k{i:03d}' for i in range(30)])

        self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                         boto3_session_mock, server, [records])

        out = capsys.readouterr().out
        assert 'Deleted 30 items, 2 failed' in out
        assert self.failure_accumulator.value == 2
        assert server.remaining == set()

    def test_empty_partition_and_repeated_malformed_lines_do_not_stop_the_job(
        self, monkeypatch, table_info_mocks, pricing_mock, boto3_session_mock, capsys
    ):
        server = _FakeBatchWriteItem([])

        self._run_delete(monkeypatch, table_info_mocks, pricing_mock,
                         boto3_session_mock, server, [[], ['{not json', '{not json']])

        assert 'Deleted 0 items, 2 failed' in capsys.readouterr().out
        assert server.request_sizes == [], "nothing valid, so nothing is sent"


# --- run(): defaults ----------------------------------------------------------

@pytest.mark.skip(reason="Asserts against legacy DynamicFrame code path; verb now goes through python_modules.shared.glue_connector wrapper. Followup: rewrite to assert against the wrapper boundary.")
class TestRunMiscBehavior:
    """Miscellaneous behavior: default splits.

    The warnings-suppression test was removed with issue #290: the filter moved
    to server/src/root.py and is covered by tests/server/test_root.py.
    """

    def test_default_splits_is_200(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context
    ):
        """Line 61: splits defaults to '200' when not in parsed_args."""
        args = {
            'table': 't', 'where': None, 'orderby': None, 'limit': None,
            'XAction': 'count',
        }
        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        from_options_call = glue_context.create_dynamic_frame.from_options.call_args
        conn_opts = from_options_call.kwargs['connection_options']
        assert conn_opts['dynamodb.splits'] == '200'

    def test_count_with_orderby_uses_dataframe(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 74, 118: count + ORDERBY forces DataFrame path (not simple count)."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'col asc', 'limit': None,
            'XAction': 'count',
        }
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 99

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        out = capsys.readouterr().out
        assert '99' in out

    def test_count_with_limit_uses_dataframe(
        self, monkeypatch, table_info_mocks, boto3_session_mock, glue_context, capsys
    ):
        """Lines 74, 118: count + LIMIT forces DataFrame path."""
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': '10',
            'XAction': 'count',
        }
        df = glue_context.create_dynamic_frame.from_options.return_value.toDF.return_value
        df.count.return_value = 8

        find_module.run(MagicMock(), MagicMock(), glue_context, args)

        out = capsys.readouterr().out
        assert '8' in out


class TestRunLimitErrorViaWrapper:
    """Issue #137 case 2, asserted against the current wrapper boundary
    (read_dynamodb_dataframe), not the legacy DynamicFrame path. `--limit -1`
    passes int() but Spark's .limit() rejects it; find.py must surface that as
    a BulkExecutorError so root.py can print a clean one-line message."""

    def test_negative_limit_raises_bulk_executor_error(
        self, monkeypatch, table_info_mocks, boto3_session_mock
    ):
        monkeypatch.setattr(find_module, 'get_error_message', lambda e: str(e))

        records = MagicMock()
        records.limit.side_effect = RuntimeError(
            "[INVALID_LIMIT_LIKE_EXPRESSION.IS_NEGATIVE] The limit like "
            'expression "-1" is invalid ... but got -1.'
        )
        monkeypatch.setattr(
            find_module, 'read_dynamodb_dataframe',
            lambda *a, **k: records,
        )

        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': None, 'limit': '-1',
            'XAction': 'count',
        }
        with pytest.raises(find_module.BulkExecutorError, match="Invalid 'limit'"):
            find_module.run(MagicMock(), MagicMock(), MagicMock(), args)


class TestRunOrderByParseErrorViaWrapper:
    """A malformed `--orderby` is a user-parameter error and must surface as a
    clean BulkExecutorError, not a raw ValueError that becomes a Glue stack trace.
    parse_sort_order runs before the dataframe read, so no wrapper mock is needed.
    Asserted against run()'s current boundary, not the skipped legacy suite."""

    def test_bad_sort_specification_raises_bulk_executor_error(
        self, monkeypatch, table_info_mocks, boto3_session_mock
    ):
        # A trailing comma yields an empty spec that fails the parser regex.
        args = {
            'splits': '200', 'table': 't',
            'where': None, 'orderby': 'col asc,', 'limit': None,
            'XAction': 'count',
        }
        with pytest.raises(find_module.BulkExecutorError, match="Invalid sort specification"):
            find_module.run(MagicMock(), MagicMock(), MagicMock(), args)
