# Copyright 2025, 2026 Query Farm LLC - https://query.farm

"""Zero-argument ``super()`` inside a ``@dataclass(slots=True)`` class.

On Python 3.13 and earlier, ``slots=True`` makes ``dataclass`` build a new
class, but the ``__class__`` cell that zero-argument ``super()`` reads still
names the original one. The first call then fails with ``TypeError: super(type,
obj): obj (type BindRequest) is not an instance or subtype of type
(BindRequest)``. CPython 3.14 rewrites the cell (gh-90562), so the bug is
invisible there.

0.55.2 shipped that crash in ``BindRequest.deserialize_from_bytes``: every bind
from a real DuckDB failed on 3.13. The round trips below exercise the overrides
directly; the source scan keeps a new one from landing while CI's 3.14 legs
stay green.
"""

from __future__ import annotations

import ast
import dataclasses
import inspect
from pathlib import Path

import pyarrow as pa

import vgi
from vgi.arguments import Arguments
from vgi.catalog.dependencies import CatalogObjectRef
from vgi.catalog.indexes import IndexConstraintType, IndexDefinition, IndexKey
from vgi.invocation import FunctionType
from vgi.protocol import ArgumentsLocation, BindRequest, IndexCreateRequest
from vgi.typed_values import TypedValueBatch


def test_bind_request_with_arguments_round_trips() -> None:
    """A bind carrying inline arguments decodes and keeps its wire bytes."""
    request = BindRequest(
        function_name="f",
        arguments=Arguments(positional=(pa.scalar(1, pa.int64()),)),
        function_type=FunctionType.SCALAR,
        input_schema=pa.schema([pa.field("value", pa.int64())]),
    )
    data = request.serialize_to_bytes()

    decoded = BindRequest.deserialize_from_bytes(data)

    assert decoded.function_name == "f"
    assert decoded.arguments_location is None
    assert decoded.wire_bytes == data
    assert decoded.serialize_to_bytes() == data


def test_bind_request_with_arguments_location_round_trips() -> None:
    """A bind carrying an externalized arguments location decodes too."""
    location = ArgumentsLocation(ref=b"sealed-ref", size=42, sha256="0" * 64)
    request = BindRequest(
        function_name="g",
        arguments=None,
        arguments_location=location,
        function_type=FunctionType.TABLE,
    )
    data = request.serialize_to_bytes()

    decoded = BindRequest.deserialize_from_bytes(data)

    assert decoded.arguments is None
    assert decoded.arguments_location == location
    assert decoded.wire_bytes == data


def test_index_create_request_serializes() -> None:
    """``IndexCreateRequest.serialize_to_bytes`` revalidates, then encodes."""
    definition = IndexDefinition(
        table=CatalogObjectRef(kind="table", schema_path=["main"], name="items"),
        algorithm="test.binary.v1",
        keys=[IndexKey(column_path=["id"]).serialize_to_bytes()],
        options=TypedValueBatch.empty(),
        constraint_type=IndexConstraintType.NONE,
    )
    request = IndexCreateRequest(attach_opaque_data=b"sealed", schema_path=["main"], name="idx", definition=definition)

    decoded = IndexCreateRequest.deserialize_from_bytes(request.serialize_to_bytes())

    assert decoded.name == "idx"
    assert decoded.schema_path == ["main"]


def _is_slots_dataclass(decorator: ast.expr) -> bool:
    if not isinstance(decorator, ast.Call):
        return False
    func = decorator.func
    name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", "")
    return name == "dataclass" and any(
        kw.arg == "slots" and not (isinstance(kw.value, ast.Constant) and kw.value.value is False)
        for kw in decorator.keywords
    )


def test_no_zero_argument_super_in_slots_dataclasses() -> None:
    """No ``@dataclass(slots=True)`` class in ``vgi`` calls bare ``super()`` or reads ``__class__``."""
    root = Path(inspect.getfile(vgi)).parent
    offenders = []
    for path in sorted(root.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for node in ast.walk(tree):
            if not isinstance(node, ast.ClassDef) or not any(_is_slots_dataclass(d) for d in node.decorator_list):
                continue
            for sub in ast.walk(node):
                bare_super = (
                    isinstance(sub, ast.Call)
                    and isinstance(sub.func, ast.Name)
                    and sub.func.id == "super"
                    and not sub.args
                )
                class_cell = isinstance(sub, ast.Name) and sub.id == "__class__"
                if bare_super or class_cell:
                    assert isinstance(sub, ast.expr)
                    offenders.append(f"{path.relative_to(root.parent)}:{sub.lineno} in {node.name}")
    assert not offenders, "use super(Cls, self/cls) in slots dataclasses (breaks on 3.13):\n" + "\n".join(offenders)


def test_scan_sees_dataclass_slots_classes() -> None:
    """Guard the scan itself: the classes above really are slots dataclasses."""
    for cls in (BindRequest, IndexCreateRequest):
        assert dataclasses.is_dataclass(cls)
        assert "__slots__" in cls.__dict__
