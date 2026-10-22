"""The `OrdersSchema` schema, the frames the tests validate, and the helpers several test modules share."""

import datetime as dt
from collections.abc import Callable, Iterator
from decimal import Decimal
from pathlib import Path
from typing import Any, NamedTuple

import dagster as dg
import dataframely as dy
import duckdb
import polars as pl
from dagster_duckdb_polars import DuckDBPolarsIOManager

import dagster_dataframely as dd
from dagster_dataframely.data import ParquetIOManager

WAREHOUSE_SCHEMA = "analytics"
"""The database schema `warehouse` writes to."""


def storage(tmp_path: Path) -> dict[str, ParquetIOManager]:
    """Build the resources for a run that only needs somewhere to write."""
    return {"io_manager": ParquetIOManager(base_dir=str(tmp_path))}


def warehouse(tmp_path: Path) -> dict[str, DuckDBPolarsIOManager]:
    """Build the resources for a run that writes into a database."""
    database = tmp_path / "warehouse.duckdb"
    with duckdb.connect(str(database)) as connection:
        connection.sql(f"CREATE SCHEMA IF NOT EXISTS {WAREHOUSE_SCHEMA}")
    return {
        "io_manager": DuckDBPolarsIOManager(
            database=str(database), schema=WAREHOUSE_SCHEMA
        )
    }


class Table(NamedTuple):
    """A warehouse table's column names, column types and row count, not its values: Polars loads DuckDB's INTERVAL only with an unstable environment variable set."""

    columns: list[str]
    height: int
    types: list[str]


def tables(tmp_path: Path) -> dict[str, Table]:
    """Describe every table a `warehouse` run wrote, keyed by name."""
    with duckdb.connect(str(tmp_path / "warehouse.duckdb")) as connection:
        columns: dict[str, list[str]] = {}
        types: dict[str, list[str]] = {}
        for name, column, dtype in connection.sql(
            "select table_name, column_name, data_type from information_schema.columns "  # noqa: S608
            f"where table_schema = '{WAREHOUSE_SCHEMA}' order by ordinal_position"
        ).fetchall():
            columns.setdefault(name, []).append(column)
            types.setdefault(name, []).append(dtype)
        heights = {
            name: connection.sql(
                f"select count(*) from {WAREHOUSE_SCHEMA}.{name}"  # noqa: S608
            ).pl()["count_star()"][0]
            for name in columns
        }
        return {
            name: Table(names, heights[name], types[name])
            for name, names in columns.items()
        }


Yielded = list[dg.MaterializeResult[pl.DataFrame] | dg.AssetCheckResult]
"""The events a called asset yields."""


def events(asset: dg.AssetsDefinition, *args: object) -> Yielded:
    """Call the asset and consume the events it yields."""
    return list(asset(*args))  # ty: ignore[invalid-argument-type]


def results(yielded: Yielded) -> dict[dg.AssetKey, dg.MaterializeResult[pl.DataFrame]]:
    """Index each `dg.MaterializeResult` in `yielded` by asset key."""
    return {
        event.asset_key: event
        for event in yielded
        if isinstance(event, dg.MaterializeResult) and event.asset_key is not None
    }


def materialize(
    tmp_path: Path,
    *assets: dg.AssetsDefinition,
    partition_key: str | None = None,
    instance: dg.DagsterInstance | None = None,
    raise_on_error: bool = True,
) -> dg.ExecuteInProcessResult:
    """Run the assets against `storage`."""
    return dg.materialize(
        list(assets),
        partition_key=partition_key,
        instance=instance,
        resources=storage(tmp_path),
        raise_on_error=raise_on_error,
    )


def materializations(
    result: dg.ExecuteInProcessResult,
) -> dict[dg.AssetKey, dg.AssetMaterialization]:
    """Index every materialization a run recorded by asset key."""
    return {
        event.asset_key: event.step_materialization_data.materialization
        for event in result.get_asset_materialization_events()
        if event.asset_key is not None
    }


def check_evaluations(
    result: dg.ExecuteInProcessResult,
) -> dict[str, dg.AssetCheckEvaluation]:
    """Index every check evaluation a run recorded by check name."""
    return {e.check_name: e for e in result.get_asset_check_evaluations()}


def invoke_stream_results(
    schema: type[dy.Schema],
    returned: object,
    *,
    asset_key: dg.AssetKey,
    error_rows_writer: Callable[[pl.DataFrame], str] | None = None,
    check_granularity: dd.Granularity | None = None,
    **kwargs: Any,
) -> Iterator[dg.MaterializeResult[pl.DataFrame] | dg.AssetCheckResult]:
    """Call `stream_results` from a direct invocation of a one-asset `@dg.asset`, which binds the context it reads."""

    @dg.asset(
        key=asset_key,
        check_specs=dd.wiring.build_asset_check_specs(
            schema,
            asset=asset_key,
            check_granularity=check_granularity,
            filter=error_rows_writer is not None,
        ),
        output_required=False,
    )
    def hand_wired(
        context: dg.AssetExecutionContext,
    ) -> Iterator[dg.MaterializeResult[pl.DataFrame] | dg.AssetCheckResult]:
        yield from dd.wiring.stream_results(
            schema,
            returned,  # ty: ignore[invalid-argument-type]
            context=context,
            error_rows_writer=error_rows_writer,
            check_granularity=check_granularity,
            **kwargs,
        )

    return hand_wired(dg.build_asset_context())  # ty: ignore[invalid-return-type]


def records(value: dg.MetadataValue[Any]) -> list[dict[str, Any]]:
    """Read a table metadata value back as a row per record."""
    assert isinstance(value, dg.TableMetadataValue)
    return [dict(record.data) for record in value.records]


class OrdersSchema(dy.Schema):
    """Customer orders, one row per order line.

    Each column or rule covers a case:

    - `amount` is a `Decimal`, which `TableRecord` raises on unless coerced.
    - `fulfilled_in` is a `Duration`, which Polars cannot cast to `String`.
    - `payload` is a `Binary`, the one dtype in the `string` dtype group with no string form.
    - The composite primary key is not unique per column, and `tracking_id` is.
    - `line_numbers_are_dense` has no docstring.
    - `email` names its check and `note` does not.
    - `email` and `tags` both set `max_length`, in bytes and in elements.
    """

    order_id = dy.String(
        primary_key=True,
        regex=r"^ORD-\d+$",
        description="Order identifier, unique together with `line_no`.",
    )
    line_no = dy.Int32(primary_key=True, min=1)
    email = dy.String(
        nullable=False,
        max_length=254,
        check={"lowercase": lambda expr: expr.str.to_lowercase() == expr},
        description="Customer contact address.",
    )
    amount = dy.Decimal(
        10,
        2,
        nullable=False,
        min=Decimal("0.00"),
        description="Line total in account currency.",
        # Mixed value types on purpose: Dagster's column tags are `Mapping[str, str]`.
        metadata={"owner": "finance", "pii": False},
    )
    tracking_id = dy.String(
        nullable=True,
        unique=True,
        description="Carrier tracking number, unique across every line.",
    )
    quantity = dy.Int32(nullable=False, min=1)
    status = dy.Enum(["new", "paid", "shipped"], nullable=False)
    ordered_at = dy.Datetime(nullable=False)
    fulfilled_in = dy.Duration(nullable=True)
    payload = dy.Binary(nullable=True)
    tags = dy.List(dy.String(), nullable=True, max_length=5)
    note = dy.String(nullable=True, check=lambda expr: expr.str.len_chars() < 100)

    @dy.rule()
    def paid_orders_have_amount(cls) -> pl.Expr:
        """Require a positive amount on a paid order."""
        return (cls.status.col != "paid") | (cls.amount.col > 0)

    @dy.rule()
    def line_numbers_are_dense(cls) -> pl.Expr:
        return cls.line_no.col.max().over("order_id") == cls.line_no.col.count().over(
            "order_id"
        )


# Not derived from `OrdersSchema`, so a frame that differs from the schema fails the column-schema check.
POLARS_SCHEMA: dict[str, pl.DataType] = {
    "order_id": pl.String(),
    "line_no": pl.Int32(),
    "email": pl.String(),
    "amount": pl.Decimal(10, 2),
    "tracking_id": pl.String(),
    "quantity": pl.Int32(),
    "status": pl.Enum(["new", "paid", "shipped"]),
    "ordered_at": pl.Datetime("us"),
    "fulfilled_in": pl.Duration("us"),
    "payload": pl.Binary(),
    "tags": pl.List(pl.String()),
    "note": pl.String(),
}

_ORDERED_AT = dt.datetime(2026, 8, 1, 12, 0, 0)  # noqa: DTZ001 - the schema declares no time zone


def _row(
    order_id: str,
    email: str,
    amount: str,
    quantity: int,
    status: str,
    *,
    line_no: int = 1,
) -> dict[str, object]:
    """Build one row, defaulting the columns no test varies."""
    return {
        "order_id": order_id,
        "line_no": line_no,
        "email": email,
        "amount": Decimal(amount),
        "tracking_id": f"TRK-{order_id}-{line_no}",
        "quantity": quantity,
        "status": status,
        "ordered_at": _ORDERED_AT,
        "fulfilled_in": dt.timedelta(hours=26),
        "payload": b"\x00\x01",
        "tags": ["priority"],
        "note": None,
    }


def _frame(rows: list[dict[str, object]]) -> pl.DataFrame:
    return pl.DataFrame(rows, schema=POLARS_SCHEMA)


def clean_orders() -> pl.DataFrame:
    """Return three rows that are all valid."""
    return _frame([
        _row("ORD-1", "a@example.com", "10.00", 1, "new"),
        _row("ORD-2", "b@example.com", "25.50", 2, "paid"),
        _row("ORD-3", "c@example.com", "99.00", 3, "shipped"),
    ])


def mixed_orders() -> pl.DataFrame:
    """Return three valid rows and three invalid rows that each fail a different single rule."""
    return _frame([
        _row("ORD-1", "a@example.com", "10.00", 1, "new"),
        _row("ORD-2", "b@example.com", "25.50", 2, "paid"),
        _row("ORD-3", "c@example.com", "99.00", 3, "shipped"),
        _row("ORD-4", "d@example.com", "-4.00", 1, "new"),  # amount|min
        _row("ORD-5", "E@example.com", "12.00", 1, "new"),  # email|check__lowercase
        _row("ORD-6", "f@example.com", "0.00", 1, "paid"),  # paid_orders_have_amount
    ])


def cooccurring_orders() -> pl.DataFrame:
    """Return three valid rows and one row that fails three rules, the only frame with more failures than invalid rows."""
    return _frame([
        _row("ORD-1", "a@example.com", "10.00", 1, "new"),
        _row("ORD-2", "b@example.com", "25.50", 2, "paid"),
        _row("ORD-3", "c@example.com", "99.00", 3, "shipped"),
        # amount|min, email|check__lowercase and paid_orders_have_amount
        _row("ORD-4", "D@example.com", "-1.00", 1, "paid"),
    ])


def no_valid_orders() -> pl.DataFrame:
    """Every row fails `amount|min`, so no row is valid."""
    return _frame([
        _row("ORD-1", "a@example.com", "-1.00", 1, "new"),
        _row("ORD-2", "b@example.com", "-2.00", 1, "new"),
    ])


def wrong_dtype_orders() -> pl.DataFrame:
    """`quantity` is `Int64`, so the column-schema check fails."""
    return clean_orders().with_columns(pl.col("quantity").cast(pl.Int64))


_TAKER_KEY = dg.AssetKey(["orders"])
_, _TAKER_FAILURE = OrdersSchema.filter(clean_orders())

SCHEMA_TAKERS: dict[str, Callable[[type[dy.Schema]], object]] = {
    "asset": dd.asset,  # raises before it returns a decorator (ADR-0008)
    "build_error_rows_spec": lambda schema: dd.build_error_rows_spec(
        schema, _TAKER_KEY
    ),
    "build_rule_checks": lambda schema: dd.build_rule_checks(schema, asset=_TAKER_KEY),
    "wiring.evaluate_checks": lambda schema: list(
        dd.wiring.evaluate_checks(schema, pl.DataFrame(), asset_key=_TAKER_KEY)
    ),
    "wiring.build_asset_check_specs": lambda schema: dd.wiring.build_asset_check_specs(
        schema, asset=_TAKER_KEY
    ),
    "wiring.get_error_rows": lambda schema: dd.wiring.get_error_rows(
        schema, _TAKER_FAILURE
    ),
    "wiring.get_column_schema_metadata": dd.wiring.get_column_schema_metadata,
    "wiring.get_table_schema": dd.wiring.get_table_schema,
    "wiring.stream_results": lambda schema: list(
        dd.wiring.stream_results(
            schema, pl.DataFrame(), context=dg.build_asset_context()
        )
    ),
}
"""Every public function that takes a schema, except `get_code_version`, which builds no names, with placeholders for its other arguments, so a test fails when a function uses them before it validates the schema (ADR-0008)."""
