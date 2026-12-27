"""Replay a known gap without inferring missing traffic or truncating the lake."""

import asyncio
from datetime import UTC, datetime, timedelta

import click

from ..aws.collector import CloudWatchCollector, CollectionError
from ..database import lake


def _windows(start, end, now):
    # CloudWatch uses StartTime to decide which periods are available.
    # Request only whole hours fully within each retention window.
    for period, days in ((60, 15), (300, 63)):
        cutoff = (now - timedelta(days=days)).replace(
            minute=0, second=0, microsecond=0
        ) + timedelta(hours=1)
        if start < cutoff:
            click.echo(
                f"Skipping {period}s data before {min(end, cutoff):%Y-%m-%d %H:%M} UTC "
                f"({days}-day retention, full hours only).",
                err=True,
            )
        if cutoff < end:
            yield period, max(start, cutoff)


async def _backfill(table, region, windows, end):
    collector = CloudWatchCollector()
    manager = collector.aws_client_manager
    async with await manager.get_async_client("sts", region) as sts:
        account = (await sts.get_caller_identity())["Account"]
    if not collector.db_manager.execute_query(
        "SELECT 1 FROM table_metadata WHERE account_id = ? AND region = ? AND table_name = ?",
        [account, region, table],
    ):
        raise CollectionError(f"Run discover first for {account}/{region}/{table}")

    resource = {
        "account_id": account,
        "region": region,
        "table_name": table,
        "resource_name": table,
        "resource_type": "TABLE",
    }
    async with await manager.get_async_client("cloudwatch", region) as client:
        for period, start in windows:
            count = await collector.backfill_operation_metrics(
                client, resource, period, start, end
            )
            click.echo(f"{account}/{region}/{table} {period}s: {count} points returned")
    lake.compact_partition(account, region, table)


_UTC = click.DateTime(formats=["%Y-%m-%d", "%Y-%m-%dT%H:%M"])


@click.command()
@click.option("--table", required=True, help="One discovered DynamoDB table.")
@click.option("--region", required=True, help="AWS region of that table.")
@click.option(
    "--start", required=True, type=_UTC, help="Inclusive UTC start, on the hour."
)
@click.option("--end", required=True, type=_UTC, help="Exclusive UTC end, on the hour.")
def backfill(table, region, start, end):
    """Re-fetch per-operation DynamoDB latency and request counts for one table."""
    start = start.replace(tzinfo=UTC)
    end = end.replace(tzinfo=UTC)
    now = datetime.now(UTC)
    if start.minute or end.minute or not start < end <= now:
        raise click.UsageError(
            "Use whole UTC hours with start < end and end in the past."
        )
    windows = list(_windows(start, end, now))
    if not windows:
        raise click.UsageError("No full hours remain within CloudWatch retention.")
    try:
        asyncio.run(_backfill(table, region, windows, end))
    except Exception as exc:
        raise click.ClickException(
            f"Backfill failed: {exc}. Re-run the same window to retry."
        ) from exc
