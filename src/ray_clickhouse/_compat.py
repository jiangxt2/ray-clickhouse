"""Small compatibility boundary for supported Ray releases."""

from __future__ import annotations

import inspect
from collections.abc import Callable, Iterable, Mapping
from importlib import import_module
from typing import Any

import pyarrow as pa
import ray
from packaging.version import InvalidVersion, Version
from ray.data.block import BlockAccessor, BlockMetadata
from ray.data.datasource import Datasource, ReadTask

from ray_clickhouse._errors import ConfigurationError
from ray_clickhouse._predicates import PredicateNode

_MIN_RAY = Version("2.57.0")
_RAY_VERSION = ray.__version__


def _has_hooks(hooks: tuple[tuple[str, int], ...]) -> bool:
    for name, count in hooks:
        method = getattr(Datasource, name, None)
        if not _accepts_positional(method, count):
            return False
    return True


def _accepts_positional(method: Any, count: int) -> bool:
    if not callable(method):
        return False
    try:
        inspect.signature(method).bind(*([None] * count))
    except (TypeError, ValueError):
        return False
    return True


def supports_predicate_pushdown() -> bool:
    """Check the public predicate hooks and expression nodes used by the decoder."""
    if not _has_hooks(
        (
            ("supports_predicate_pushdown", 1),
            ("get_current_predicate", 1),
            ("apply_predicate", 2),
        )
    ):
        return False
    try:
        nodes = import_module("ray.data.expressions")
    except ModuleNotFoundError as exc:
        if exc.name == "ray.data.expressions":
            return False
        raise
    return all(
        isinstance(getattr(nodes, name, None), type)
        for name in (
            "BinaryExpr",
            "ColumnExpr",
            "LiteralExpr",
            "Operation",
            "UnaryExpr",
        )
    )


def decode_predicate(expression: Any) -> PredicateNode | None:
    """Snapshot supported public-module Ray nodes without retaining mutable values."""
    if not supports_predicate_pushdown():
        return None
    from ray.data.expressions import (
        BinaryExpr,
        ColumnExpr,
        LiteralExpr,
        Operation,
        UnaryExpr,
    )

    visited = 0

    def decode(expr: Any, depth: int) -> PredicateNode | None:
        nonlocal visited
        children: tuple[PredicateNode | None, ...]
        visited += 1
        if visited > 256 or depth > 32:
            return None
        if type(expr) is ColumnExpr:
            return PredicateNode("column", value=expr.name)
        if type(expr) is LiteralExpr:
            if type(expr.value) not in {str, bytes, int, bool, type(None)}:
                return None
            return PredicateNode("literal", value=expr.value)
        if type(expr) in {BinaryExpr, UnaryExpr} and type(expr.op) is not Operation:
            return None
        if type(expr) is BinaryExpr:
            if expr.op.value not in {"eq", "ne", "lt", "le", "gt", "ge", "and", "or"}:
                return None
            children = (decode(expr.left, depth + 1), decode(expr.right, depth + 1))
        elif type(expr) is UnaryExpr:
            if expr.op.value not in {"not", "is_null", "is_not_null"}:
                return None
            children = (decode(expr.operand, depth + 1),)
        else:
            return None
        if any(child is None for child in children):
            return None
        return PredicateNode(expr.op.value, tuple(c for c in children if c is not None))

    return decode(expression, 0)


def combine_predicates(previous: Any, expression: Any) -> Any:
    """Keep Ray's reported predicate consistent with the compiled conjunction."""
    return expression if previous is None else previous & expression


def supports_v1_projection_pushdown() -> bool:
    """Check public projection hooks and the block selection interface."""
    return _has_hooks(
        (
            ("supports_projection_pushdown", 1),
            ("get_projection_map", 1),
            ("apply_projection", 2),
        )
    ) and _accepts_positional(getattr(BlockAccessor, "select", None), 2)


def empty_projection(table: pa.Table) -> pa.Table:
    """Use Ray's public accessor to retain its native row-count placeholder."""
    result = BlockAccessor.for_block(table).select([])
    if not isinstance(result, pa.Table):
        raise ConfigurationError("Ray empty projection did not return an Arrow table")
    return result


def ensure_supported_ray_version() -> None:
    """Require the minimum Ray version declared by the package."""
    try:
        version = Version(_RAY_VERSION)
    except InvalidVersion as exc:
        raise ConfigurationError(
            f"Ray >=2.57.0 required; invalid version {_RAY_VERSION!r}"
        ) from exc
    if version < _MIN_RAY:
        raise ConfigurationError(
            f"ray-clickhouse requires Ray >=2.57.0; found Ray {_RAY_VERSION!r}"
        )


def make_read_task(
    read_fn: Callable[[], Iterable[pa.Table]],
    metadata: BlockMetadata,
    schema: pa.Schema,
    per_task_row_limit: int | None,
) -> ReadTask:
    ensure_supported_ray_version()
    parameters = inspect.signature(ReadTask).parameters
    if "schema" not in parameters:
        raise ConfigurationError(
            "installed Ray ReadTask lacks required schema support within the "
            "Ray >=2.57.0 dependency range"
        )
    kwargs: dict[str, Any] = {
        "read_fn": read_fn,
        "metadata": metadata,
        "schema": schema,
    }
    if "per_task_row_limit" in parameters:
        kwargs["per_task_row_limit"] = per_task_row_limit
    elif per_task_row_limit is not None:
        raise ConfigurationError(
            "installed Ray ReadTask lacks per_task_row_limit support"
        )
    return ReadTask(**kwargs)


def prepare_write_remote_args(args: Mapping[str, Any] | None) -> dict[str, Any]:
    remote_args = dict(args or {})
    for key in ("max_retries", "max_task_retries"):
        if key in remote_args and remote_args[key] != 0:
            raise ConfigurationError(
                "ClickHouse writes require Ray task retries to be zero"
            )
    if remote_args.get("retry_exceptions"):
        raise ConfigurationError("ClickHouse writes do not support exception retries")
    remote_args["max_retries"] = 0
    return remote_args
