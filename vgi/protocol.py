# Copyright 2025, 2026 Query Farm LLC - https://query.farm

"""VGI protocol definition for vgi_rpc server integration.

Defines the [`VgiProtocol`][], consolidated request types ([`BindRequest`][], [`InitRequest`][]),
catalog request/response types, and StreamState implementations for each function type.

VgiProtocol Methods
-------------------
- **bind()**: Schema resolution and argument validation (unary)
- **init()**: Worker initialization, returns a `Stream` for data processing
- **catalog_*()**: ~35 typed catalog interface methods (unary)

StreamState Implementations
---------------------------
- **ScalarExchangeState**: Calls `ScalarFunctionGenerator.process()` per batch
- **TableProducerState**: Calls `TableFunctionGenerator.process()` per tick
- **TableInOutExchangeState**: Calls `TableInOutGenerator.process()` per input
- **BufferedFinalizeState**: Drains a state_log via cursor for streaming-shape
  FINALIZE phase of [`TableInOutGenerator`][]

"""

from __future__ import annotations

import base64
import binascii
import contextlib
import dataclasses
import logging
import struct
from dataclasses import dataclass, field
from functools import lru_cache
from typing import TYPE_CHECKING, Annotated, Any, ClassVar, Protocol, cast, get_args, get_origin

import pyarrow as pa
import pyarrow.compute as pc
from vgi_rpc import ArrowSerializableDataclass, ArrowType, IpcValidation, StateRef, Transient
from vgi_rpc.errors import Code, StatusError
from vgi_rpc.rpc import (
    AnnotatedBatch,
    CallContext,
    ExchangeState,
    OutputCollector,
    ProducerState,
    Stream,
)

from vgi.arguments import Arguments
from vgi.arguments_ref import resolve_request_arguments, resolved_arguments
from vgi.cache_control import CACHE_SCOPE_CATALOG, CacheControl
from vgi.catalog.capabilities import (
    ROW_SCALAR_EXPRESSION,
    CatalogCapabilities,
)
from vgi.catalog.catalog_interface import (
    CatalogAttachResult,
    CatalogInfo,
    CopyFromFormatInfo,
    FunctionInfo,
    IndexInfo,
    MacroInfo,
    MacroType,
    OnConflict,
    PartitionKind,
    SchemaInfo,
    SchemaObjectType,
    TableInfo,
    ViewInfo,
)
from vgi.catalog.column_metadata import validate_column_metadata
from vgi.catalog.constraints import ConstraintsApplyRequest, ConstraintSnapshot, constraint_definitions
from vgi.catalog.dependencies import CatalogObjectRef, DependencySnapshot
from vgi.catalog.evaluation_context import _SqlRecord
from vgi.catalog.indexes import IndexDefinition
from vgi.catalog.layout import TableLayout
from vgi.catalog.macros import MAX_MACRO_BYTES, MacroOverload, validate_macro_family
from vgi.catalog.options import OptionDefinitions
from vgi.catalog.query import CatalogQueryPrepareRequest, CatalogQueryPrepareResult, ClientQueryCapabilities
from vgi.catalog.sql import SqlExpression
from vgi.filter_v2 import delta_revisions, replaying_accepted_state
from vgi.function import StreamStateCodec, _is_state_codec
from vgi.function_storage import BoundStorage, FrameworkNS, attach_catalog_bytes
from vgi.invocation import BindResponse, FunctionType, GlobalInitResponse
from vgi.otel import VgiTracer, _batch_bytes, _timed_exchange, get_noop_tracer
from vgi.scalar_function import ScalarFunctionGenerator
from vgi.schema_path import SchemaPath
from vgi.table_function import (
    OrderByDirection,
    OrderByNullOrder,
    ProcessParams,
    SecretsAccessor,
    TableCardinality,
    TableFunctionBase,
    TableFunctionGenerator,
    TableInOutFunctionInitPhase,
    _batch_to_scalar_dict,
    _effective_projection_ids,
    project_schema,
)
from vgi.table_in_out_function import TableInOutGenerator
from vgi.typed_values import TypedValueBatch

__all__ = [
    "BindRequest",
    "OrderByDirection",
    "OrderByNullOrder",
    "TableFunctionProjectionRequest",
    "TableFunctionProjectionResponse",
    "ClientCapabilities",
    "CatalogAttachRequest",
    "CatalogCreateRequest",
    "CatalogsResponse",
    "IndexCreateRequest",
    "IndexesResponse",
    "MacroCreateRequest",
    "MacrosResponse",
    "TableCreateRequest",
    "CatalogVersionResponse",
    "FunctionsResponse",
    "InitRequest",
    "ProcessState",
    "ScalarExchangeState",
    "SchemasResponse",
    "TableFunctionDynamicToStringRequest",
    "TableFunctionDynamicToStringResponse",
    "TableInOutExchangeState",
    "BufferedFinalizeState",
    "TableProducerState",
    "TableBufferingCombineRequest",
    "TableBufferingCombineResponse",
    "TableBufferingDestructorRequest",
    "TableBufferingDestructorResponse",
    "TableBufferingFinalizeState",
    "TableBufferingProcessRequest",
    "TableBufferingProcessResponse",
    "TablesResponse",
    "TableCreateResponse",
    "TransactionBeginResponse",
    "VgiProtocol",
    "ViewsResponse",
]


# ---------------------------------------------------------------------------
# Request types
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class CopyFromContext(ArrowSerializableDataclass):
    """Context for a ``COPY ... FROM`` read, threaded onto :class:`BindRequest`.

    Present only when the bind/init opens a COPY-FROM scan (``None`` otherwise —
    set by the VGI extension's ``copy_from_bind``). ``InitRequest`` embeds the same
    ``BindRequest`` as ``bind_call``, so process()/init also reach it via
    ``params.init_call.bind_call.copy_from``. The handler's options arrive through
    the normal ``BindRequest.arguments`` (built from the COPY options), so they are
    not duplicated here.

    Attributes:
        format: The ``FORMAT`` name resolved at COPY bind time.
        file_path: The source path from the ``COPY ... FROM 'path'`` statement.
        expected_schema: Serialized Arrow schema of the target table's columns
            (name + type, in target order, honoring column subsets such as
            ``COPY t(a, c) FROM ...``). The worker must bind its output to, and
            emit columns whose types match, this schema exactly — DuckDB inserts no
            cast between the scan and the INSERT.
    """

    format: str
    file_path: str
    expected_schema: Annotated[pa.Schema, ArrowType(pa.binary())]


@dataclass(frozen=True, slots=True, kw_only=True)
class CopyToContext(ArrowSerializableDataclass):
    """Context for a ``COPY ... TO`` write, threaded onto :class:`BindRequest`.

    Present only when the bind/init opens a COPY-TO sink (``None`` otherwise — set
    by the VGI extension's ``copy_to_bind``). ``InitRequest`` embeds the same
    ``BindRequest`` as ``bind_call``, so process()/combine() reach it via
    ``params.init_call.bind_call.copy_to``. The handler's options arrive through the
    normal ``BindRequest.arguments``; the **source** columns ride the existing
    ``BindRequest.input_schema`` (so they are not duplicated here).

    Attributes:
        format: The ``FORMAT`` name resolved at COPY bind time.
        file_path: The destination path from the ``COPY ... TO 'path'`` statement.
    """

    format: str
    file_path: str


#: Error kind and message for a ``BindRequest`` that does not set exactly one of
#: ``arguments`` and ``arguments_location`` (protocol 3.4, large-values spec §2).
INVALID_BIND_REQUEST_KIND = "invalid_bind_request"
INVALID_BIND_REQUEST_MESSAGE = "BindRequest must set exactly one of 'arguments' and 'arguments_location'"
#: Error kind for a malformed ``ArgumentsLocation`` (large-values spec §2, §5a).
INVALID_ARGUMENTS_REF_KIND = "invalid_arguments_ref"

_SHA256_HEX_DIGITS = frozenset("0123456789abcdef")


def _invalid_arguments_ref(message: str) -> StatusError:
    # The message names the kind too: some clients show only "<type>: <message>".
    return StatusError(
        f"{INVALID_ARGUMENTS_REF_KIND}: {message}", code=Code.INVALID_ARGUMENT, kind=INVALID_ARGUMENTS_REF_KIND
    )


@dataclass(frozen=True, slots=True, kw_only=True)
class ArgumentsLocation(ArrowSerializableDataclass):
    """Where a bind's externalized arguments live (protocol 3.4 argument references).

    Set on [`BindRequest`][vgi.protocol.BindRequest] instead of ``arguments``
    when the client uploaded the arguments once through the worker's
    ``__upload_url__/init`` grant. The uploaded object holds exactly the bytes
    ``arguments`` would have held (the one-row ``{args: struct}`` Arrow IPC
    stream). Field order is normative: ``{ref, size, sha256}``.

    Attributes:
        ref: The sealed reference returned by the worker's upload grant (opaque
            to the client; vgi-rpc ARGREF).
        size: Byte length of the uploaded arguments IPC stream, at least 1.
        sha256: SHA-256 of exactly those bytes, as 64 lowercase hex digits.
    """

    ref: bytes
    size: int
    sha256: str

    def __post_init__(self) -> None:
        """Reject a malformed size or digest with ``invalid_arguments_ref``."""
        if type(self.size) is not int or self.size < 1:
            raise _invalid_arguments_ref("arguments_location.size must be a positive byte count")
        if len(self.sha256) != 64 or not _SHA256_HEX_DIGITS.issuperset(self.sha256):
            raise _invalid_arguments_ref("arguments_location.sha256 must be 64 lowercase hex digits")


@dataclass(frozen=True, slots=True, kw_only=True)
class BindRequest(ArrowSerializableDataclass):
    """Consolidated bind request for all function types.

    For table functions (no input schema), ``input_schema`` is ``None``.
    For scalar and table-in-out functions, ``input_schema`` is set.

    Exactly one of ``arguments`` and ``arguments_location`` is set; anything
    else is refused as ``invalid_bind_request`` (``INVALID_ARGUMENT``).

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        arguments: The bound function [`Arguments`][]; ``None`` when they were
            externalized and ``arguments_location`` says where they live.
        function_type: Which kind of function is being bound ([`FunctionType`][]).
        input_schema: Serialized Arrow schema of the input table (``None`` for
            table functions with no input).
        settings: Serialized DuckDB session settings relevant to the function.
        secrets: Serialized resolved secret values the function declared it needs.
        attach_opaque_data: Opaque per-attach catalog session token (bytes) echoed
            back so the worker can scope catalog state to the attachment; ``None``
            outside a catalog context.
        transaction_opaque_data: Opaque DuckDB transaction handle (bytes); ``None``
            when not inside a transaction.
        resolved_secrets_provided: True when ``secrets`` carries already-resolved
            values, so the worker should not re-resolve them.
        at_unit: Unit of the time-travel ``AT (TIMESTAMP|VERSION ...)`` clause for
            this scan, threaded through from DuckDB's per-reference bind; ``None``
            when the scan has no AT clause. NOTE: for inline-bound (function-backed)
            tables the actual on_bind RPC runs once at attach with no AT, so this is
            ``None`` there; the per-scan AT is carried on the bind request embedded
            in each InitRequest, so functions should read it at init via
            ``params.init_call.bind_call.at_value`` (or the ``ProcessParams.at_value``
            accessor), not at on_bind.
        at_value: Value of the time-travel ``AT`` clause for this scan; ``None`` when
            the scan has no AT clause. See ``at_unit`` for the inline-bind caveat.
        copy_from: The ``COPY ... FROM`` context (source format + path); ``None``
            unless this bind/init opens a COPY-FROM scan.
        copy_to: The ``COPY ... TO`` context (destination format + path); ``None``
            unless this bind/init opens a COPY-TO sink.
        schema_path: Catalog schema that owns the function being bound. Set by the
            DuckDB extension from the schema entry the function was registered
            into, so a name registered in two schemas resolves to the right
            implementation. ``None`` for non-catalog callers (the legacy
            ``Worker.functions`` list), where lookup falls back to bare name.
        argument_names: Resolved name of each logical argument, aligned with the
            complete pre-execution argument order. Fixed parameters use their
            declared names, unnamed varargs contain ``None``, and named varargs
            retain the caller-provided name. ``None`` means names are unavailable.
        arguments_location: Where the externalized arguments live, when
            ``arguments`` is ``None`` (protocol 3.4 argument references). Always
            the last field.
    """

    function_name: str
    arguments: Annotated[Arguments | None, ArrowType(pa.binary())]
    function_type: FunctionType
    input_schema: Annotated[pa.Schema | None, ArrowType(pa.binary())] = None
    settings: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    secrets: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    attach_opaque_data: bytes | None = None
    transaction_opaque_data: bytes | None = None
    resolved_secrets_provided: bool = False

    at_unit: str | None = None
    at_value: str | None = None

    # COPY ... FROM context (None unless this bind/init opens a COPY-FROM scan)
    copy_from: CopyFromContext | None = None

    # COPY ... TO context (None unless this bind/init opens a COPY-TO sink)
    copy_to: CopyToContext | None = None

    # Catalog schema owning the function; disambiguates a name registered in
    # more than one schema. None for non-catalog callers.
    schema_path: SchemaPath | None = None

    argument_names: Annotated[list[str | None] | None, ArrowType(pa.list_(pa.string()))] = None

    # Externalized arguments (protocol 3.4). MUST stay the last field: vgi-csharp
    # decodes embedded records positionally.
    arguments_location: ArgumentsLocation | None = None

    # Raw preservation (large-values spec §3.3): a BindRequest decoded from bytes
    # keeps them and re-encodes as them verbatim, so a request embedding it as
    # ``bind_call`` re-emits exactly what the client sent. One built from fields,
    # or derived with dataclasses.replace(), serializes from its fields.
    #
    # The exact bytes this request was decoded from, re-emitted verbatim by
    # serialize_to_bytes(), as ``(id(owner), bytes)``. The owner id is what keeps
    # dataclasses.replace(), which copies every init field, from carrying the
    # bytes onto a request whose fields changed: the copy has another id.
    _wire: Annotated[tuple[int, bytes] | None, Transient()] = field(default=None, repr=False, compare=False)
    # The location a request resolved by with_resolved_arguments() arrived with,
    # as ``(id(owner), location)`` for the same reason as ``_wire``.
    _received_location: Annotated[tuple[int, ArgumentsLocation] | None, Transient()] = field(
        default=None, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        """Require exactly one of ``arguments`` and ``arguments_location``."""
        if (self.arguments is None) == (self.arguments_location is None):
            raise StatusError(
                INVALID_BIND_REQUEST_MESSAGE,
                code=Code.INVALID_ARGUMENT,
                kind=INVALID_BIND_REQUEST_KIND,
            )

    @classmethod
    def deserialize_from_bytes(cls, data: bytes, ipc_validation: IpcValidation = IpcValidation.FULL) -> BindRequest:
        """Decode a bind request and keep the bytes it was decoded from."""
        # Explicit super(): slots=True rebuilds the class, so on Python <= 3.13 the
        # zero-argument form names the pre-slots class and raises TypeError.
        request = super(BindRequest, cls).deserialize_from_bytes(data, ipc_validation)
        object.__setattr__(request, "_wire", (id(request), bytes(data)))
        return request

    def serialize_to_bytes(self) -> bytes:
        """The bytes this request was decoded from, else a fresh serialization."""
        held = self.wire_bytes
        return held if held is not None else ArrowSerializableDataclass.serialize_to_bytes(self)

    @property
    def wire_bytes(self) -> bytes | None:
        """The exact bytes this request was decoded from; ``None`` if built from fields."""
        wire = self._wire
        return wire[1] if wire is not None and wire[0] == id(self) else None

    def with_resolved_arguments(self, arguments: Arguments) -> BindRequest:
        """This request with ``arguments`` resolved in memory, re-encoding as the original bytes.

        For a request that arrived with ``arguments_location``: the result carries
        the resolved [`Arguments`][] (so code reading ``bind_call.arguments`` sees
        the value) but still serializes as the received bytes, so the reference,
        never the value, goes back on the wire or into stream state.
        """
        location = self.received_arguments_location
        resolved = dataclasses.replace(self, arguments=arguments, arguments_location=None)
        object.__setattr__(resolved, "_wire", (id(resolved), self.serialize_to_bytes()))
        if location is not None:
            object.__setattr__(resolved, "_received_location", (id(resolved), location))
        return resolved

    @property
    def received_arguments_location(self) -> ArgumentsLocation | None:
        """The ``arguments_location`` this request arrived with, even once resolved.

        ``arguments_location`` itself on an unresolved request; on one returned
        by ``with_resolved_arguments``,
        the location it was resolved from. ``None`` when the arguments came inline.
        """
        if self.arguments_location is not None:
            return self.arguments_location
        held = self._received_location
        return held[1] if held is not None and held[0] == id(self) else None


@dataclass(frozen=True, kw_only=True)
class TableFunctionProjectionRequest(_SqlRecord):
    """Propose pure scalar outputs after bind, before modifying an execution plan.

    Expressions address the complete original worker output schema. Their result
    fields are parallel by index; accepted fields append to that schema. Planning
    allocates no execution resources and cannot consume rows or produce effects.
    """

    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    bind_result: Annotated[BindResponse, ArrowType(pa.binary())]
    expressions: Annotated[list[bytes], ArrowType(pa.list_(pa.large_binary()))]
    result_schema: Annotated[pa.Schema, ArrowType(pa.binary())]

    def __post_init__(self) -> None:
        """Validate the source contract, offered profiles, owner and scalar records."""
        if not isinstance(self.bind_call, BindRequest) or self.bind_call.function_type != FunctionType.TABLE:
            raise ValueError("scalar projection requires an ordinary table bind")
        if self.bind_call.input_schema is not None or self.bind_call.schema_path is None:
            raise ValueError("scalar projection requires a source table and explicit owner schema")
        if not isinstance(self.bind_result, BindResponse):
            raise TypeError("scalar projection requires the original BindResponse")
        self.bind_result.__post_init__()
        if any((self.bind_result.lookup_secret_types, self.bind_result.lookup_scopes, self.bind_result.lookup_names)):
            raise ValueError("scalar projection cannot use a secret-scope bind response")
        if not isinstance(self.expressions, list) or not 1 <= len(self.expressions) <= 1024:
            raise ValueError("scalar projection requires between one and 1024 expressions")
        if not isinstance(self.result_schema, pa.Schema) or len(self.result_schema) != len(self.expressions):
            raise ValueError("scalar projection result fields must match its expressions")
        if self.result_schema.metadata:
            raise ValueError("scalar projection result schema cannot replace source schema metadata")
        source = self.bind_result.output_schema
        ascii_fold = str.maketrans("ABCDEFGHIJKLMNOPQRSTUVWXYZ", "abcdefghijklmnopqrstuvwxyz")
        names = [name.translate(ascii_fold) for name in [*source.names, *self.result_schema.names]]
        if any(not name or "\0" in name for name in names) or len(set(names)) != len(names):
            raise ValueError("scalar projection requires unique unambiguous source and result names")
        context = None
        for expression in self.expression_records():
            expression.validate_owner(self.bind_call.schema_path)
            if (
                expression.profile != ROW_SCALAR_EXPRESSION
                or expression.profile not in self.bind_result.projection_expression_profiles
            ):
                raise ValueError("scalar projection expression profile was not offered by this bind")
            if context is not None and context != expression.evaluation_context:
                raise ValueError("scalar projection expressions must share one evaluation context")
            context = expression.evaluation_context

    def expression_records(self) -> list[SqlExpression]:
        """Decode the canonical, bounded scalar records without interpreting SQL."""
        return [SqlExpression.deserialize_from_bytes(value) for value in self.expressions]


@dataclass(frozen=True, kw_only=True)
class TableFunctionProjectionResponse(_SqlRecord):
    """Accept an ordered subset of proposed outputs, or decline without effects."""

    accepted_indices: list[int] = field(default_factory=list)
    bind_result: Annotated[BindResponse | None, ArrowType(pa.binary())] = None

    def __post_init__(self) -> None:
        """Reject contradictory acceptance and malformed output indices."""
        indices = self.accepted_indices
        if (
            not isinstance(indices, list)
            or len(indices) > 1024
            or any(type(index) is not int or index < 0 for index in indices)
        ):
            raise ValueError("invalid accepted projection indices")
        if indices != sorted(set(indices)):
            raise ValueError("accepted projection indices must be strictly increasing")
        if bool(indices) != (self.bind_result is not None):
            raise ValueError("accepted projection indices and replacement bind result must occur together")
        if self.bind_result is not None:
            self.bind_result.__post_init__()
            if any(
                (self.bind_result.lookup_secret_types, self.bind_result.lookup_scopes, self.bind_result.lookup_names)
            ):
                raise ValueError("accepted scalar projection cannot request secret resolution")

    def validate_request(self, request: TableFunctionProjectionRequest) -> None:
        """Check the complete append-only replacement before optimizer changes."""
        self.__post_init__()
        request.__post_init__()
        if self.bind_result is None:
            return
        if any(index >= len(request.expressions) for index in self.accepted_indices):
            raise ValueError("accepted projection index is outside the proposal")
        if self.bind_result.projection_expression_profiles != request.bind_result.projection_expression_profiles:
            raise ValueError("accepted scalar projection cannot change the bind profile offer")
        if self.bind_result.repeatability != request.bind_result.repeatability:
            raise ValueError("accepted scalar projection cannot change bind repeatability")
        source = request.bind_result.output_schema
        expected = pa.schema(
            [*source, *(request.result_schema.field(index) for index in self.accepted_indices)],
            metadata=cast(Any, source.metadata),
        )
        if not self.bind_result.output_schema.equals(expected, check_metadata=True):
            raise ValueError("accepted scalar projection output schema differs from the requested append-only contract")


@dataclass(frozen=True, slots=True, kw_only=True)
class InitRequest(ArrowSerializableDataclass):
    """Consolidated init request for all function types.

    For secondary init requests, ``execution_id`` and ``init_opaque_data``
    are set; use :attr:`is_secondary` to distinguish.

    Attributes:
        bind_call: The originating [`BindRequest`][] (function name, arguments,
            schemas).
        output_schema: Serialized Arrow schema of the rows the function produces.
        bind_opaque_data: Opaque per-bind state the worker returned from bind(),
            threaded back into later calls. Wire-facing bytes the framework
            produced from the typed ``BindResult.opaque_data``; consumers
            reconstruct via ``MyConcreteDataclass.deserialize_from_bytes(raw)``.
            See ``BindResponse.opaque_data`` in vgi/invocation.py for the full
            contract rationale.
        projection_ids: Column indices DuckDB wants projected from the function's
            output; ``None`` for scalar functions or when no projection pushdown.
        pushdown_filters: Serialized filter predicates DuckDB pushed down to the
            scan; ``None`` when no filters apply.
        join_keys: Serialized join-key batches pushed down for join filtering;
            ``None`` when not applicable.
        split_tokens: Split tokens to redeem in this init, or None for an
            ordinary whole-scan init. Usually one; a client that bin-packs sends a
            whole group and expects them concatenated in the order given.
        row_limit: Plain fetch limit, or None. NOT ``order_by_limit``, which is a
            field of the Top-N hint. DuckDB cannot supply this; DataFusion can.
        phase: For table-in-out functions, which init phase (INPUT / FINALIZE /
            buffering) this request opens; ``None`` for other function types.
        finalize_state_id: For a buffered-table finalize stream, which state_id
            this stream serves. Required when ``phase=TABLE_BUFFERING_FINALIZE``,
            ``None`` otherwise. Opaque bytes — the worker chose the encoding when
            its combine() returned the finalize_state_ids list.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
            ``None`` for global init, set for secondary init.
        init_opaque_data: Opaque per-init state threaded back into the stream;
            same producer/wire/consumer contract as ``bind_opaque_data``.
        substream_id: Stable, client-owned identity of the streaming
            table-in-out substream this request opens (per DuckDB
            PipelineExecutor). Rides every InitRequest a substream's worker
            builds — INPUT and FINALIZE — so a worker can locate that
            substream's accumulated state even when an HTTP load balancer
            routes its init / process / finalize to different backends. ``None``
            for non-substream function types.
        order_by_column_name: Column name of the order-pushdown hint from DuckDB's
            RowGroupPruner optimizer; ``None`` when no hint.
        order_by_direction: Sort direction of the order-pushdown hint; ``None``
            when no hint.
        order_by_null_order: Null-ordering of the order-pushdown hint; ``None``
            when no hint.
        order_by_limit: Row limit of the order-pushdown hint; ``None`` when no hint.
        tablesample_percentage: Sample percentage of the TABLESAMPLE pushdown hint
            from DuckDB's SamplingPushdown optimizer; ``None`` when no hint.
        tablesample_seed: Sample seed of the TABLESAMPLE pushdown hint; ``None``
            when no hint.
    """

    # Core (always present)
    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    output_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    bind_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None

    # Table function extras (None for scalar)
    projection_ids: list[int] | None = None
    pushdown_filters: Annotated[pa.RecordBatch | None, ArrowType(pa.large_binary())] = None
    join_keys: Annotated[list[pa.RecordBatch] | None, ArrowType(pa.list_(pa.large_binary()))] = None

    # Table-in-out extras
    split_tokens: Annotated[list[bytes] | None, ArrowType(pa.list_(pa.large_binary()))] = None
    row_limit: int | None = None

    phase: TableInOutFunctionInitPhase | None = None
    finalize_state_id: bytes | None = None

    # Secondary init (None = global init, set = secondary)
    execution_id: bytes | None = None
    init_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None

    # Per-substream identity for parallel streaming table-in-out functions.
    # A streaming table-in-out is a per-substream map: under per-substream
    # worker fan-out the client (VGI extension) acquires an independent worker
    # per substream (per DuckDB PipelineExecutor). ``substream_id`` is a stable,
    # CLIENT-minted id for that substream, identical across this substream's
    # init / every process tick / finalize. Unlike a worker-minted
    # ``execution_id``, it survives an HTTP load balancer dispatching each
    # request to an arbitrary backend: a finalize that lands on a different
    # backend than the process() calls can still key the substream's
    # accumulated state (in shared storage) by ``substream_id``. It is folded
    # into ``_init_call`` (serialized into the HTTP state token) so it is
    # present on every rehydrated tick. ``None`` when the client did not
    # supply one (serial path, non-table-in-out functions, old clients).
    substream_id: bytes | None = None

    # Order pushdown hint from DuckDB's RowGroupPruner optimizer (all None when no hint)
    order_by_column_name: str | None = None
    order_by_direction: OrderByDirection | None = None
    order_by_null_order: OrderByNullOrder | None = None
    order_by_limit: int | None = None

    # TABLESAMPLE pushdown hint from DuckDB's SamplingPushdown optimizer (all None when no hint)
    tablesample_percentage: float | None = None
    tablesample_seed: int | None = None

    @property
    def is_secondary(self) -> bool:
        """True if this is a secondary init request."""
        return self.execution_id is not None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableFunctionCardinalityRequest(ArrowSerializableDataclass):
    """Consolidated request for table function cardinality.

    Attributes:
        bind_call: The originating [`BindRequest`][] (function name, arguments,
            schemas).
        bind_opaque_data: Opaque per-bind state the worker returned from bind(),
            threaded back into later calls (same contract as
            ``InitRequest.bind_opaque_data``).
    """

    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    bind_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableFunctionStatisticsRequest(ArrowSerializableDataclass):
    """Consolidated request for table function per-column statistics.

    Mirrors [`TableFunctionCardinalityRequest`][]: the worker receives a full
    copy of the original [`BindRequest`][] (including parsed [`Arguments`][]), so it
    can derive per-column stats from the user-supplied args.

    Attributes:
        bind_call: The originating [`BindRequest`][] (function name, arguments,
            schemas).
        bind_opaque_data: Opaque per-bind state the worker returned from bind(),
            threaded back into later calls (same contract as
            ``InitRequest.bind_opaque_data``).
    """

    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    bind_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class PartitionTransform(ArrowSerializableDataclass):
    """Deprecated protocol-2 partition-transform description.

    Protocol 3.1 producers should use :class:`TransformSpec` inside
    :class:`KeyGrouping` or :class:`RangePartitioning`. This record remains
    available so existing producers can continue to populate the deprecated
    :attr:`PlanResponse.partitioning` field while they migrate.
    """

    column: str
    transform: str
    param: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class FieldPath(ArrowSerializableDataclass):
    """One raw, component-preserving field reference used by a transform."""

    components: list[str]

    def __post_init__(self) -> None:
        if not self.components or any(not component for component in self.components):
            raise ValueError("field path must contain only non-empty components")


@dataclass(frozen=True, slots=True, kw_only=True)
class TransformSpec(ArrowSerializableDataclass):
    """A versioned, registry-defined partition transform.

    ``id`` identifies normative semantics (for example ``vgi.identity/1`` or
    ``iceberg.bucket/1``). ``inputs`` contains serialized :class:`FieldPath`
    records. ``parameters`` is either absent or a one-row Arrow batch, which
    permits any number of named, typed parameters without admitting arbitrary
    recursive expressions.
    """

    id: str
    inputs: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))] = field(default_factory=list)
    parameters: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None

    def __post_init__(self) -> None:
        if not self.id or "/" not in self.id:
            raise ValueError("transform id must be a non-empty, versioned name")
        if not self.inputs:
            raise ValueError("transform must reference at least one input field")
        for value in self.inputs:
            FieldPath.deserialize_from_bytes(value)
        if self.parameters is not None and self.parameters.num_rows != 1:
            raise ValueError("transform parameters must contain exactly one row")


@dataclass(frozen=True, slots=True, kw_only=True)
class KeyGrouping(ArrowSerializableDataclass):
    """Transforms whose exact result tuple is constant within every split."""

    keys: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]

    def __post_init__(self) -> None:
        if not self.keys:
            raise ValueError("key grouping must contain at least one transform")
        for value in self.keys:
            TransformSpec.deserialize_from_bytes(value)


@dataclass(frozen=True, slots=True, kw_only=True)
class RangeKey(ArrowSerializableDataclass):
    """One transform and comparator component of a range key."""

    transform: Annotated[bytes, ArrowType(pa.binary())]
    direction: OrderByDirection
    null_order: OrderByNullOrder

    def __post_init__(self) -> None:
        TransformSpec.deserialize_from_bytes(self.transform)
        OrderByDirection(self.direction)
        OrderByNullOrder(self.null_order)


@dataclass(frozen=True, slots=True, kw_only=True)
class RangePartitioning(ArrowSerializableDataclass):
    """Exact half-open range distribution shared by all splits in a plan.

    ``N`` split-point rows define ``N + 1`` ranges. Values equal to point ``i``
    belong to range ``i + 1``. Each split names its range with
    :attr:`ScanSplit.range_index`.
    """

    keys: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]
    split_points: Annotated[pa.RecordBatch, ArrowType(pa.binary())]

    def __post_init__(self) -> None:
        if not self.keys:
            raise ValueError("range partitioning must contain at least one key")
        decoded_keys = [RangeKey.deserialize_from_bytes(value) for value in self.keys]
        if self.split_points.num_columns != len(self.keys):
            raise ValueError("range split-point width must match the range key width")
        for row in range(1, self.split_points.num_rows):
            if _compare_range_rows(self.split_points, row - 1, row, decoded_keys) >= 0:
                raise ValueError("range split points must be strictly ordered by the declared comparator")


def _compare_range_rows(
    batch: pa.RecordBatch,
    left_row: int,
    right_row: int,
    keys: list[RangeKey],
) -> int:
    """Compare two split-point rows using the protocol's lexicographic order."""
    for column, key in zip(batch.columns, keys, strict=True):
        left = column[left_row]
        right = column[right_row]
        if not left.is_valid or not right.is_valid:
            if not left.is_valid and not right.is_valid:
                continue
            left_first = key.null_order == OrderByNullOrder.NULLS_FIRST
            return (-1 if left_first else 1) if not left.is_valid else (1 if left_first else -1)
        try:
            if pc.equal(left, right).as_py() is True:
                continue
            less = pc.less(left, right).as_py() is True
            greater = pc.greater(left, right).as_py() is True
        except (pa.ArrowInvalid, pa.ArrowNotImplementedError, TypeError) as error:
            raise ValueError("range split points contain values that cannot be ordered") from error
        if not less and not greater:
            raise ValueError("range split points contain unordered values")
        result = -1 if less else 1
        return -result if key.direction == OrderByDirection.DESC else result
    return 0


@dataclass(frozen=True, slots=True, kw_only=True)
class SortField(ArrowSerializableDataclass):
    """Ordering guaranteed *within* each split.

    Feeds DataFusion's ``EquivalenceProperties`` (SortExec elimination, streaming
    GROUP BY, merge joins without shuffle). This is NOT a claim about global order
    across splits — that is expressed by ``OrderPreservation.FIXED_ORDER`` plus the
    requirement that a fixed-order worker return splits in output order.

    Attributes:
        column: Name of the sort column.
        direction: Ascending or descending.
        nulls: Null ordering.

    """

    column: str
    direction: OrderByDirection
    nulls: OrderByNullOrder


@dataclass(frozen=True, slots=True, kw_only=True)
class ScanSplit(ArrowSerializableDataclass):
    """One named, independently redeemable unit of scan work.

    A split *names* work rather than describing it: "these three files at version 47"
    is retry-safe, "rows 0-999 of whatever this returns now" is not. Splits are
    redeemable by any worker instance (see the any-instance invariant) and may be
    redeemed more than once, so a worker must make them replayable.

    Workers populate ``payload`` only — the framework stamps and (when a signing key
    exists) seals the surrounding envelope, so an author cannot forget the
    consistency anchor or mis-bind the fingerprint.

    Attributes:
        payload: The worker's own opaque bytes naming this unit of work. Set this
            and nothing else; the framework stamps ``token`` from it.
        token: The framework-stamped (and, where a signing key exists, sealed)
            envelope around ``payload``. Populated by the framework — a worker must
            not set it, and the client sends THIS back, not the payload.
        estimated_rows: Row estimate, or ``None`` if unknown.
        rows_exact: True if ``estimated_rows`` is exact rather than an estimate.
            Unlocks ``Precision::Exact`` / COUNT(*) from statistics.
        estimated_bytes: Byte estimate. Load-bearing for engines that bin-pack
            (DataFusion weight, Trino SplitWeight); ``None`` degrades them to
            round-robin by count. DuckDB claims greedily and does not need it.
        key_value: One-row Arrow batch aligned with ``PlanResponse.key_grouping``.
            Every row emitted by this split evaluates to this exact transformed
            tuple under null-safe equality.
        range_index: Zero-based range owned by this split when
            ``PlanResponse.range_partitioning`` is present.
        column_bounds: 2-row (min, max) Arrow batch used only for containment and
            pruning. It is not an exact grouping key or a range assignment.
        partition_bounds: Deprecated compatibility spelling for older protocol-2
            producers. New protocol-3 producers use ``column_bounds``.
        column_statistics: Per-column statistics blob (same encoding as
            ``table_function_statistics``).
        location_ids: Indices into ``PlanResponse.locations`` naming hosts where
            this split is cheap to read.
        start_position: Exclusive lower bound of this split's range in the data.
        end_position: Inclusive upper bound; ``None`` means UNBOUNDED — a shard
            read forever. A bounded engine (Spark micro-batch) must refuse those.

    """

    # ``binary``, not ``large_binary``. Every one of these is a single value in a
    # ONE-ROW batch, and a split NAMES work rather than carrying it — 2 GB of
    # int32 offsets is not a constraint anyone can reach. large_binary bought
    # nothing and cost a great deal: the cpp/go/ts emitters have no case for it,
    # so ScanSplit could not be generated and every SDK wrote it by hand, which
    # is exactly how four of them ended up disagreeing on these types.
    payload: Annotated[bytes, ArrowType(pa.binary())] = b""
    token: Annotated[bytes, ArrowType(pa.binary())] = b""
    estimated_rows: int | None = None
    rows_exact: bool = False
    estimated_bytes: int | None = None
    key_value: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    range_index: int | None = None
    column_bounds: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    partition_bounds: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    column_statistics: Annotated[bytes | None, ArrowType(pa.binary())] = None
    location_ids: list[int] | None = None
    start_position: Annotated[bytes | None, ArrowType(pa.binary())] = None
    end_position: Annotated[bytes | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableFunctionPlanRequest(ArrowSerializableDataclass):
    """Request for the scan-planning phase that precedes per-split ``init()``.

    ``plan()`` runs once with the pushdown filters and returns named splits; each
    split is then redeemed by ``init()`` from any process or host. This is what makes
    the scan sound in a distributed engine, where a retried task must be able to
    re-request exactly the work it was given.

    Attributes:
        bind_call: The originating [`BindRequest`][].
        bind_opaque_data: Opaque per-bind state the worker returned from bind().
        projection_ids: Column indices the client wants projected.
        pushdown_filters: Serialized filter predicates.
        join_keys: Serialized join-key batches pushed down for join filtering.
        row_limit: Plain fetch limit. NOT ``order_by_limit`` (which is a field of
            the Top-N hint). DuckDB cannot supply this — ``TableFunctionInitInput``
            has no limit field — so it is always ``None`` from DuckDB; DataFusion
            supplies it from ``TableProvider::scan(limit)``.
        target_split_bytes: Requested split size. The primary sizing lever: a worker
            should emit splits of comparable cost, because the client cannot see
            per-split cost and will claim them as interchangeable units.
        min_splits: Parallelism floor — a small but expensive table still needs
            enough splits to occupy the client's readers.
        max_splits_per_response: Pagination cap (Trino ``getNextBatch(maxSize)``),
            NOT a sizing hint.
        cursor: Resume point in the *enumeration of splits*. Distinct from
            ``start_position``, which names a place in the *data*.
        refined_filters: Conjunctive narrowing on a continuation. Narrows future
            splits only; splits already emitted under a looser filter stay valid.
        filters_complete: False means more refinement may arrive, so the worker may
            hold back splits; True says stop waiting.
        start_position: Exclusive lower bound in the data; ``None`` = from the start.
        end_position: Inclusive upper bound; ``None`` = "as of now", and the worker
            reports the frontier it resolved in ``PlanResponse.end_position``.
        order_by_column_name: Column of the order-pushdown hint.
        order_by_direction: Direction of the order-pushdown hint.
        order_by_null_order: Null ordering of the order-pushdown hint.
        order_by_limit: Row limit of the Top-N order-pushdown hint.
        tablesample_percentage: TABLESAMPLE percentage hint.
        tablesample_seed: TABLESAMPLE seed hint.

    """

    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    bind_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None

    projection_ids: list[int] | None = None
    pushdown_filters: Annotated[pa.RecordBatch | None, ArrowType(pa.large_binary())] = None
    join_keys: Annotated[list[pa.RecordBatch] | None, ArrowType(pa.list_(pa.large_binary()))] = None

    row_limit: int | None = None

    target_split_bytes: int | None = None
    min_splits: int | None = None
    max_splits_per_response: int | None = None

    cursor: Annotated[bytes | None, ArrowType(pa.binary())] = None
    refined_filters: Annotated[pa.RecordBatch | None, ArrowType(pa.large_binary())] = None
    filters_complete: bool = True

    start_position: Annotated[bytes | None, ArrowType(pa.binary())] = None
    end_position: Annotated[bytes | None, ArrowType(pa.binary())] = None

    order_by_column_name: str | None = None
    order_by_direction: OrderByDirection | None = None
    order_by_null_order: OrderByNullOrder | None = None
    order_by_limit: int | None = None

    tablesample_percentage: float | None = None
    tablesample_seed: int | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class PlanResponse(ArrowSerializableDataclass):
    """Result of the scan-planning phase: named splits plus plan-level facts.

    Attributes:
        splits: One [`ScanSplit`][] per unit of work. Return the OBJECTS from
            ``on_plan``; the framework stamps each one's token and serializes it
            once. Handing back pre-serialized blobs instead makes the framework
            open and re-serialize each to carry its token — a full Arrow IPC
            stream both ways, measured at roughly two thirds of the cost of
            planning — so it is supported but never the right choice from Python.
            On the wire each split is its own IPC blob in a ``list<binary>``
            column (the ``ScanBranchesResult`` shape).
        next_cursors: Continuation cursors. Normally 0 or 1. More than one means
            parallel enumeration, which is only sound if the cursors partition the
            remaining enumeration **disjointly and exhaustively** — no split may be
            reachable from two cursors. No client checks this: a dedup was tried
            and removed — it needed a set holding a copy of every token (hundreds of
            MB on a large plan, paid by every scan), it compared token bytes so it
            could never work on a keyed worker where each mint uses a fresh nonce,
            and the most a client can do with a duplicate is refuse anyway.
            Violating it returns **duplicate rows**, silently.
        execution_id: Identifier for this scan, echoed on every split init. Scopes
            cross-process ``BoundStorage`` exactly as it does elsewhere.
        init_opaque_data: Opaque per-init state threaded into each split's stream.
        max_workers: Normative cap on how many splits may be in flight at once.
        estimated_total_splits: Estimate of the total split count.
        estimated_total_rows: Whole-scan row estimate, for CBO / estimateStatistics
            without forcing full enumeration.
        estimated_total_bytes: Whole-scan byte estimate.
        catalog_version: The catalog counter this plan is pinned to — the one that
            *moves* within an attach, unlike ``resolved_data_version`` which is fixed
            at attach.
        scope: Which consistency anchor the tokens bind — ``catalog`` or
            ``transaction`` (reuses the CACHE_SCOPE_* vocabulary). Transaction-scoped
            plans are not cacheable and are not redeemable after commit or rollback.
        locations: Hoisted host list; splits index into it via ``location_ids``.
        key_grouping: Serialized :class:`KeyGrouping` when each split has one
            exact transformed key tuple.
        range_partitioning: Serialized :class:`RangePartitioning` containing the
            exact ordered split points and comparator.
        partitioning: Deprecated protocol-2 partition-transform list. Protocol-3
            producers use ``key_grouping`` and/or ``range_partitioning``.
        sort_order: Serialized [`SortField`][] records describing ordering *within*
            each split.
        cache_max_age_seconds: How long this plan may be reused. Ignored for
            transaction-scoped plans.
        start_position: What the worker actually started from.
        end_position: The data frontier resolved at plan time — this is
            ``latestOffset()``. Checkpoint it and pass it back as the next
            ``start_position``.

    """

    # ``binary`` not ``large_binary``: this is a generated RESPONSE schema, and the
    # codegen emitters map only the scalar set in _SCALAR_MAP. 2 GB per serialized
    # ScanSplit is ample — a split names work, it does not carry data.
    # Typed as either: a worker returns ScanSplit objects (the framework stamps
    # and serializes them once), while the wire carries the serialized blobs.
    # Both inhabit this field across its lifetime, so the annotation says so
    # rather than making every author cast.
    splits: Annotated[list[ScanSplit] | list[bytes], ArrowType(pa.list_(pa.binary()))] = field(default_factory=list)
    next_cursors: Annotated[list[bytes] | None, ArrowType(pa.list_(pa.binary()))] = None

    execution_id: bytes | None = None
    init_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None

    max_workers: int | None = None

    estimated_total_splits: int | None = None
    estimated_total_rows: int | None = None
    estimated_total_bytes: int | None = None

    catalog_version: int | None = None
    scope: str = CACHE_SCOPE_CATALOG

    locations: list[str] | None = None
    key_grouping: Annotated[bytes | None, ArrowType(pa.binary())] = None
    range_partitioning: Annotated[bytes | None, ArrowType(pa.binary())] = None
    partitioning: Annotated[list[bytes] | None, ArrowType(pa.list_(pa.binary()))] = None
    sort_order: Annotated[list[bytes] | None, ArrowType(pa.list_(pa.binary()))] = None

    cache_max_age_seconds: int | None = None

    start_position: Annotated[bytes | None, ArrowType(pa.binary())] = None
    end_position: Annotated[bytes | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableFunctionDynamicToStringRequest(ArrowSerializableDataclass):
    """Post-execution profile-info request, fired once per scan thread.

    Carries ``global_execution_id`` so the function class can retrieve
    whatever diagnostics it persisted during ``process()`` (shared
    storage, external service, in-memory class state for single-worker
    setups, etc.). VGI does not serialize per-thread ``_user_state``
    across the boundary — the user owns persistence.

    Attributes:
        bind_call: The originating [`BindRequest`][] (function name, arguments,
            schemas).
        bind_opaque_data: Opaque per-bind state the worker returned from bind(),
            threaded back into later calls (same contract as
            ``InitRequest.bind_opaque_data``).
        global_execution_id: Query-wide execution id under which the function
            persisted the diagnostics this RPC retrieves.
    """

    bind_call: Annotated[BindRequest, ArrowType(pa.binary())]
    bind_opaque_data: Annotated[bytes | None, ArrowType(pa.binary())] = None
    global_execution_id: bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class TableFunctionDynamicToStringResponse(ArrowSerializableDataclass):
    """Ordered key/value pairs surfaced as Extra Info under EXPLAIN ANALYZE.

    Parallel ``keys``/``values`` lists keep insertion order explicit on
    the wire. The C++ side reassembles them into an
    ``InsertionOrderPreservingMap<string>``.

    Attributes:
        keys: Diagnostic labels, in insertion order, paired positionally with
            ``values``.
        values: Diagnostic values, in insertion order, paired positionally with
            ``keys``.
    """

    keys: Annotated[list[str], ArrowType(pa.list_(pa.string()))]
    values: Annotated[list[str], ArrowType(pa.list_(pa.string()))]


# ---------------------------------------------------------------------------
# Catalog request types (for methods with complex parameters)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class ClientCapabilities(ArrowSerializableDataclass):
    """Capabilities an engine client advertises while attaching a catalog.

    This record is serialized as IPC bytes inside
    [`CatalogAttachRequest.client_capabilities`][]. Naming the inner record
    keeps every SDK's schema and builder generated from the same definition.

    Attributes:
        engine: Engine family constructing the request.
        native_formats: File formats the client can scan without worker-side conversion.
        catalogs: Companion catalog types the client can attach.
        can_stream: Whether the client can consume an unbounded streaming scan.
        filter_encodings: Filter representations understood by the client.
        catalog: Optional offer of versioned catalog profiles. Absence selects none.
        query_pushdown: Optional query encoding and semantic profile offer. Absence disables query execution.
    """

    engine: str
    native_formats: list[str]
    catalogs: list[str]
    can_stream: bool
    filter_encodings: list[str]
    catalog: Annotated[CatalogCapabilities | None, ArrowType(pa.binary())] = None
    query_pushdown: ClientQueryCapabilities | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class CatalogAttachRequest(ArrowSerializableDataclass):
    """Request for catalog_attach. Uses `RecordBatch` for mixed-type options.

    ``data_version_spec`` and ``implementation_version`` carry semver
    strings the user supplied at ATTACH time (concrete or range). ``None``
    = unconstrained. The worker is responsible for interpreting and
    validating them.

    Attributes:
        name: Name of the target object/function.
        options: Caller-supplied ATTACH options (serialized mixed-type record).
        data_version_spec: Semver string (concrete or range) the user supplied at
            ATTACH time constraining the catalog data version; ``None`` =
            unconstrained.
        implementation_version: Semver string (concrete or range) constraining the
            catalog implementation version; ``None`` = unconstrained.
        client_capabilities: What the *client* can do, so the worker can tailor
            what it advertises instead of guessing. A serialized 1-row record
            carrying ``engine`` (duckdb / datafusion / spark / trino),
            ``native_formats`` (formats the client can read directly, so a worker
            may hand back a format branch instead of streaming rows),
            ``catalogs`` (companion catalog types the client can attach),
            ``can_stream``, and ``filter_encodings`` (so a future client can
            negotiate a different filter encoding rather than a fourth one being
            hand-written). ``None`` from a client that predates this field.
    """

    name: str
    options: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    data_version_spec: str | None
    implementation_version: str | None
    client_capabilities: Annotated[ClientCapabilities | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class CatalogCreateRequest(ArrowSerializableDataclass):
    """Request for catalog_create. Uses `RecordBatch` for mixed-type options.

    Attributes:
        name: Name of the target object/function.
        on_conflict: Behavior when the object already exists ([`OnConflict`][]:
            ERROR/IGNORE/REPLACE).
        options: Caller-supplied CREATE options (serialized mixed-type record).
    """

    name: str
    on_conflict: OnConflict
    options: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableCreateRequest(ArrowSerializableDataclass):
    """Request for catalog_table_create with complex constraint types.

    Attributes:
        attach_opaque_data: Opaque per-attach catalog session token (bytes) echoed
            back so the worker can scope catalog state to the attachment.
        schema_path: Raw identifier components of the schema containing the object.
        name: Name of the target object/function.
        columns: The columns of the table as a PyArrow schema serialized as bytes.
        on_conflict: Behavior when the object already exists ([`OnConflict`][]:
            ERROR/IGNORE/REPLACE).
        constraint_definitions: Required canonical ConstraintDefinition IPC list.
            Empty means no constraints; nonempty requests ENFORCED + ALL_ROWS.
        transaction_opaque_data: Opaque DuckDB transaction handle (bytes); ``None``
            when not inside a transaction.
        comment: Optional creation comment; requires the table metadata profile.
        tags: Optional creation tags; an empty map is an explicit request.
        options: Optional typed literal options; requires the table options profile.
        layout: Optional partition/sort policy; requires layout and expression profiles.
    """

    attach_opaque_data: bytes
    schema_path: SchemaPath
    name: str
    columns: bytes  # SerializedSchema
    on_conflict: OnConflict
    constraint_definitions: list[bytes]
    transaction_opaque_data: bytes | None = None

    comment: str | None = None
    tags: dict[str, str] | None = None
    options: Annotated[TypedValueBatch | None, ArrowType(pa.binary())] = None
    layout: Annotated[TableLayout | None, ArrowType(pa.binary())] = None

    def __post_init__(self) -> None:
        """Reject missing, malformed or conflicting canonical definitions."""
        validate_column_metadata(pa.ipc.read_schema(pa.py_buffer(self.columns)))
        constraint_definitions(
            self.constraint_definitions,
            CatalogObjectRef(kind="table", schema_path=self.schema_path, name=self.name),
        )

    def serialize_to_bytes(self) -> bytes:
        """Recheck column metadata before a CREATE request reaches a provider."""
        self.__post_init__()
        return ArrowSerializableDataclass.serialize_to_bytes(self)


# ---------------------------------------------------------------------------
# Catalog response types
# ---------------------------------------------------------------------------


# ``CatalogsResponse`` is generated below via ``_catalog_items_response`` once
# that factory is defined — it wraps a list of CatalogInfo records serialized
# as bytes, matching the pattern used for other list[Info] responses.


@dataclass(frozen=True, slots=True, kw_only=True)
class CatalogVersionResponse(ArrowSerializableDataclass):
    """Response wrapping int for catalog_version().

    Attributes:
        version: The catalog version integer.
    """

    version: int


@dataclass(frozen=True, slots=True, kw_only=True)
class TableCreateResponse(ArrowSerializableDataclass):
    """Response of ``catalog_table_create()`` (protocol 3.3).

    Attributes:
        created: ``True`` when this call created the table; ``False`` when
            ``on_conflict = IGNORE`` (``IF NOT EXISTS``) found an existing table
            and left it unchanged.
    """

    created: bool


@dataclass(frozen=True, slots=True, kw_only=True)
class TransactionBeginResponse(ArrowSerializableDataclass):
    """Response wrapping optional `TransactionOpaqueData` for `catalog_transaction_begin()`.

    Attributes:
        transaction_opaque_data: Opaque DuckDB transaction handle (bytes) for the
            newly begun transaction; ``None`` when the worker is non-transactional.
    """

    transaction_opaque_data: bytes | None = None


#: Instance attribute where `_item_ipc_bytes` keeps an item's encoding.
_ITEM_IPC_MEMO = "_vgi_item_ipc"


def _item_ipc_bytes(info: Any) -> bytes:
    """Return a catalog item's Arrow IPC encoding, encoded once per instance.

    A catalog item is a frozen dataclass, so its encoding cannot change, and
    encoding one costs about 0.8 ms (a one-row batch of some 40 columns, plus
    its schema). A catalog that returns the same instances on every listing,
    as ``CatalogInterface`` does for functions, therefore pays for the encoding
    once. The encoding is kept in the instance's ``__dict__``, as
    ``functools.cached_property`` does on a frozen dataclass. It is not a field,
    so it takes no part in equality, ``repr``, ``dataclasses.replace`` or
    serialization. An item without a ``__dict__`` is encoded on every call.

    Args:
        info: The catalog item (an ``ArrowSerializableDataclass``).

    Returns:
        The item's Arrow IPC stream bytes.
    """
    memo = getattr(info, "__dict__", None)
    if memo is None:
        return _with_sorted_maps(info).serialize_to_bytes()  # type: ignore[no-any-return]
    encoded = memo.get(_ITEM_IPC_MEMO)
    if encoded is None:
        encoded = memo[_ITEM_IPC_MEMO] = _with_sorted_maps(info).serialize_to_bytes()
    return encoded  # type: ignore[no-any-return]


def _with_sorted_maps(info: Any) -> Any:
    """Return *info* with every map-valued field in sorted key order.

    Arrow writes a map column in the dict's iteration order, so two equal
    items whose ``tags`` (or ``estimated_object_count``, ``column_comments``,
    ...) were filled in different orders would encode to different bytes.
    Catalog items must encode deterministically: catalog content hashes depend
    on stable bytes, and every VGI SDK sorts map keys the same way.

    Args:
        info: The catalog item (a frozen dataclass).

    Returns:
        *info* itself when no map field needs reordering, else a copy.
    """
    if not dataclasses.is_dataclass(info) or isinstance(info, type):
        return info
    changes: dict[str, dict[Any, Any]] = {}
    for f in dataclasses.fields(info):
        if not f.init:
            continue
        value = getattr(info, f.name, None)
        if isinstance(value, dict) and list(value) != sorted(value):
            changes[f.name] = dict(sorted(value.items()))
    return dataclasses.replace(info, **changes) if changes else info


def _catalog_items_response(item_type: type) -> type:
    """Generate a catalog items response class for the given `ArrowSerializableDataclass` type.

    Each generated class wraps a list of IPC-serialized items with helpers:
    - from_infos(items) / from_optional(item) — serialize into response
    - to_infos() / to_optional() — deserialize from response

    The item_type must have serialize_to_bytes() and deserialize_from_bytes() methods
    (i.e., be an `ArrowSerializableDataclass`).

    Args:
        item_type: The `ArrowSerializableDataclass` subtype whose instances the
            generated response class serializes and deserializes.

    Returns:
        A newly generated response dataclass wrapping ``list[bytes]`` of
        IPC-serialized ``item_type`` records.
    """
    type_name = item_type.__name__

    @dataclass(frozen=True, slots=True, kw_only=True)
    class _Response(ArrowSerializableDataclass):
        items: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]

        @staticmethod
        def from_infos(infos: list) -> _Response:  # type: ignore[type-arg]
            return _Response(items=[_item_ipc_bytes(info) for info in infos])

        @staticmethod
        def from_optional(info: object | None) -> _Response:
            if info is None:
                return _Response(items=[])
            return _Response(items=[_item_ipc_bytes(info)])

        def to_infos(self) -> list:  # type: ignore[type-arg]
            return [item_type.deserialize_from_bytes(b) for b in self.items]  # type: ignore[attr-defined]

        def to_optional(self) -> object | None:
            if not self.items:
                return None
            return item_type.deserialize_from_bytes(self.items[0])  # type: ignore[attr-defined,no-any-return]

    # Give the class a meaningful name for vgi_rpc introspection and repr
    # "TableInfo" -> "TablesResponse", "IndexInfo" -> "IndexesResponse"
    stem = type_name.removesuffix("Info")
    plural = f"{stem}es" if stem.endswith(("x", "s", "sh", "ch")) else f"{stem}s"
    class_name = f"{plural}Response"
    _Response.__name__ = class_name
    _Response.__qualname__ = class_name
    _Response.__doc__ = f"Response wrapping list of {type_name}."

    return _Response


if TYPE_CHECKING:
    from typing import Self

    # Provide mypy with explicit class shapes for the dynamically generated responses.
    class _CatalogItemsResponseStub(ArrowSerializableDataclass):
        """Type-check-only shape for the dynamically generated catalog responses.

        Attributes:
            items: IPC-serialized catalog ``Info`` records, one entry per item.
        """

        items: list[bytes]

        @classmethod
        def from_infos(cls, infos: list[Any]) -> Self: ...

        @classmethod
        def from_optional(cls, info: object | None) -> Self: ...

        def to_infos(self) -> list[Any]: ...

        def to_optional(self) -> Any: ...

    class CatalogsResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`CatalogInfo`][]."""

    class SchemasResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`SchemaInfo`][]."""

    class TablesResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`TableInfo`][]."""

    class ViewsResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`ViewInfo`][]."""

    class FunctionsResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`FunctionInfo`][]."""

    class MacrosResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`MacroInfo`][]."""

    class CopyFromFormatsResponse(_CatalogItemsResponseStub):
        """Response wrapping list of [`CopyFromFormatInfo`][]."""
else:
    CatalogsResponse = _catalog_items_response(CatalogInfo)
    SchemasResponse = _catalog_items_response(SchemaInfo)
    TablesResponse = _catalog_items_response(TableInfo)
    ViewsResponse = _catalog_items_response(ViewInfo)
    FunctionsResponse = _catalog_items_response(FunctionInfo)
    MacrosResponse = _catalog_items_response(MacroInfo)
    CopyFromFormatsResponse = _catalog_items_response(CopyFromFormatInfo)


@dataclass(frozen=True, slots=True, kw_only=True)
class MacroCreateRequest(ArrowSerializableDataclass):
    """Create one complete macro family; the provider resolves expression defaults."""

    attach_opaque_data: bytes
    schema_path: SchemaPath
    name: str
    macro_type: MacroType
    overloads: list[MacroOverload]
    on_conflict: OnConflict
    transaction_opaque_data: bytes | None = None

    def __post_init__(self) -> None:
        """Validate the mandatory complete replacement family."""
        validate_macro_family(macro_type=self.macro_type.value, schema_path=self.schema_path, overloads=self.overloads)

    def serialize_to_bytes(self) -> bytes:
        """Revalidate mutable overload families before sending a create request."""
        self.__post_init__()
        result = ArrowSerializableDataclass.serialize_to_bytes(self)
        if len(result) > MAX_MACRO_BYTES:
            raise ValueError("macro record is too large")
        return result


if TYPE_CHECKING:

    class IndexesResponse(_CatalogItemsResponseStub):  # noqa: E302
        """Response wrapping list of [`IndexInfo`][]."""
else:
    IndexesResponse = _catalog_items_response(IndexInfo)


_BinaryList = Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]


@dataclass(frozen=True, slots=True, kw_only=True)
class SchemaContents(ArrowSerializableDataclass):
    """One schema and everything in it: one struct row of ``CatalogContentsResponse.schemas``.

    Every item is byte-for-byte what the matching per-schema RPC returns in its
    ``items`` list, so a client decodes them with the decoders it already has.
    Each kind is complete: an empty list means the schema has none of that kind.

    Attributes:
        path: The schema path. Equals ``SchemaInfo.path`` inside ``schema``, so a
            client can name the schema without decoding it.
        schema: The schema's [`SchemaInfo`][] item (a ``catalog_schemas`` entry).
        tables: [`TableInfo`][] items (``catalog_schema_contents_tables``).
        views: [`ViewInfo`][] items (``catalog_schema_contents_views``).
        scalar_functions: [`FunctionInfo`][] items, ``SCALAR_FUNCTION``.
        aggregate_functions: [`FunctionInfo`][] items, ``AGGREGATE_FUNCTION``.
        table_functions: [`FunctionInfo`][] items, ``TABLE_FUNCTION``.
        scalar_macros: [`MacroInfo`][] items, ``SCALAR_MACRO``.
        table_macros: [`MacroInfo`][] items, ``TABLE_MACRO``.
        indexes: [`IndexInfo`][] items (``catalog_schema_contents_indexes``).
    """

    path: list[str]
    schema: bytes
    tables: _BinaryList = field(default_factory=list)
    views: _BinaryList = field(default_factory=list)
    scalar_functions: _BinaryList = field(default_factory=list)
    aggregate_functions: _BinaryList = field(default_factory=list)
    table_functions: _BinaryList = field(default_factory=list)
    scalar_macros: _BinaryList = field(default_factory=list)
    table_macros: _BinaryList = field(default_factory=list)
    indexes: _BinaryList = field(default_factory=list)


@dataclass(frozen=True, slots=True, kw_only=True)
class CatalogContentsResponse(ArrowSerializableDataclass):
    """Whole catalog as six nullable, typed Arrow IPC collection streams.

    Each non-null category contains every object of that type across schemas,
    potentially in multiple record batches. Null means empty. A not-modified
    answer has six null categories and an ETag matching the request.
    """

    catalog_version: int
    etag: str | None = None
    not_modified: bool = False
    schemas: bytes | None = None
    tables: bytes | None = None
    views: bytes | None = None
    functions: bytes | None = None
    macros: bytes | None = None
    indexes: bytes | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class IndexCreateRequest(ArrowSerializableDataclass):
    """Create a typed index under a negotiated provider algorithm profile."""

    attach_opaque_data: bytes
    schema_path: SchemaPath
    name: str
    definition: Annotated[IndexDefinition, ArrowType(pa.binary())]
    on_conflict: OnConflict = OnConflict.ERROR
    transaction_opaque_data: bytes | None = None

    def __post_init__(self) -> None:
        """Require the complete definition and a consistent owning schema."""
        self.definition.__post_init__()
        OnConflict(self.on_conflict)
        if not self.name or "\0" in self.name:
            raise ValueError("index name must be a nonempty raw identifier")

    def serialize_to_bytes(self) -> bytes:
        """Revalidate mutable nested records before dispatch."""
        self.__post_init__()
        return super(IndexCreateRequest, self).serialize_to_bytes()


# ---------------------------------------------------------------------------
# StreamState implementations
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class VgiStreamInit(ArrowSerializableDataclass):
    """The half of a VGI stream's state that is fixed for the whole call.

    Every VGI stream (scalar exchange, table producer, table-in-out) is
    parameterized by the init request that opened it and the worker's
    response to that init, and neither can change once the stream exists. The
    stream state carries them as one vgi-rpc ``StateRef`` field, ``init``
    (vgi ``docs/large-values-3.4.md`` §6): built while handling the init
    request, inline in the cursor when small, stored once and named by a
    ~130-byte sealed tag when large, and resolved at the entry of every later
    turn. VGI passes nothing in vgi-rpc's ``call_state`` slot.

    The bind call inside ``init_call`` serializes as the bytes the client sent
    (raw preservation), so with an argument reference it is the small
    ``arguments_location``, never the resolved argument, that goes into the
    ref. Each turn resolves the arguments again through vgi-rpc's object
    cache.

    The output schema is carried once. vgi-rpc's call token already holds the
    stream's output schema, so when that is the whole init output schema (no
    narrowing projection) ``init_call.output_schema`` is left empty here and
    ``output_schema_from_stream`` is set; the turn's entry restores it from
    the stream's own schema. A narrowing projection keeps it.

    The attach is deliberately **not** carried here in unwrapped form: the
    sealed envelope is already reachable at
    ``init_call.bind_call.attach_opaque_data``, and a decrypted copy would put
    catalog credentials into every state token. It is re-opened per turn
    (:meth:`_VgiStreamInitHolder._attach_plaintext`), which also restores the
    per-turn identity check.

    Attributes:
        init_call: The [`InitRequest`][] that opened this stream.
        init_response: The worker's [`GlobalInitResponse`][] for that init.
        output_schema_from_stream: ``init_call.output_schema`` was left out
            because it equals the stream's output schema.

    """

    init_call: Annotated[InitRequest, ArrowType(pa.binary())]
    init_response: Annotated[GlobalInitResponse, ArrowType(pa.binary())]
    output_schema_from_stream: bool = False

    @classmethod
    def for_stream(
        cls, init_call: InitRequest, init_response: GlobalInitResponse, stream_output_schema: pa.Schema
    ) -> VgiStreamInit:
        """The value to put in the stream's ``init`` ref, with the output schema carried once.

        Args:
            init_call: The (argument-resolved) init request.
            init_response: The worker's response to it.
            stream_output_schema: The output schema the stream is opened with.

        Returns:
            The record, with ``init_call.output_schema`` elided when the stream
            schema carries it.

        """
        if stream_output_schema.equals(init_call.output_schema, check_metadata=True):
            return cls(
                init_call=dataclasses.replace(init_call, output_schema=pa.schema([])),
                init_response=init_response,
                output_schema_from_stream=True,
            )
        return cls(init_call=init_call, init_response=init_response)

    def restored(self, stream_output_schema: pa.Schema | None) -> VgiStreamInit:
        """This record with an elided output schema put back from the stream's schema.

        Args:
            stream_output_schema: The stream's output schema, when the turn has
                it (``None`` on a cancel, which has no output collector).

        Returns:
            A record whose ``init_call.output_schema`` is the init output schema
            (left empty only when it was elided and no stream schema is known).

        """
        if not self.output_schema_from_stream or stream_output_schema is None:
            return self
        return VgiStreamInit(
            init_call=dataclasses.replace(self.init_call, output_schema=stream_output_schema),
            init_response=self.init_response,
        )


@dataclass
class _VgiStreamInitHolder:
    """Mixin giving a VGI stream state its ``init`` ref and the resolved init.

    ``init`` is the one serialized field: a vgi-rpc ``StateRef`` to a
    :class:`VgiStreamInit`, created with ``ctx.state_ref()`` in the worker's
    init handler and copied, never re-created, by every later turn.

    Under pipe the state never leaves the process and the worker constructs it
    with ``_init`` already set, so nothing is resolved per turn. Under HTTP
    each turn deserializes the state and vgi-rpc calls :meth:`rehydrate`,
    which has no call context, so the init (and the argument reference inside
    it) is resolved at the turn's entry instead: the first thing ``process``,
    ``exchange`` and ``on_cancel`` do is :meth:`_enter_turn`, which resolves
    ``init`` with ``ctx.resolve``, resolves the bind call's arguments, and
    then rebuilds the transient fields (:meth:`_hydrate`).
    """

    init: StateRef | None = field(default=None, repr=False)
    """The stream's :class:`VgiStreamInit`, by reference (vgi-rpc ``StateRef``)."""

    _init: Annotated[VgiStreamInit | None, Transient()] = field(default=None, repr=False)
    """The resolved init (output schema restored, arguments resolved), in memory only."""

    _attach_pt: Annotated[bytes | None, Transient()] = field(default=None, repr=False)
    """This call's attach plaintext (``uuid || catalog_bytes``), in memory only.

    ``Transient`` is the whole point: the worker needs the decrypted attach to
    shard storage, but these bytes must never reach the wire (see
    :class:`VgiStreamInit`). Populated at construction under pipe, where the
    worker already unwrapped it, and re-derived from the sealed envelope on
    each HTTP turn by :meth:`_attach_plaintext`.
    """

    _worker: Annotated[Any, Transient()] = field(default=None, repr=False)
    """The worker serving this HTTP turn, set by :meth:`rehydrate`."""

    def rehydrate(self, implementation: object) -> None:
        """Remember the worker; the init is resolved at the turn's entry (:meth:`_enter_turn`)."""
        self._worker = implementation
        self._init = None

    def _enter_turn(self, ctx: CallContext, stream_output_schema: pa.Schema | None) -> VgiStreamInit:
        """Resolve the init at the start of a turn, once; return it.

        Args:
            ctx: The turn's call context.
            stream_output_schema: The stream's output schema (from the turn's
                output collector), or ``None`` when the turn has none.

        Returns:
            The resolved init.

        """
        if self._init is not None:
            return self._init
        if self.init is None or self._worker is None:
            raise RuntimeError(f"{type(self).__name__} has no init state to resolve")
        value = ctx.resolve(self.init, VgiStreamInit).restored(stream_output_schema)
        init_call = resolve_request_arguments(value.init_call, ctx)
        init = VgiStreamInit(init_call=init_call, init_response=value.init_response)
        self._init = init
        self._attach_pt = self._attach_plaintext(self._worker)
        self._hydrate(
            self._worker, have_output_schema=stream_output_schema is not None or not value.output_schema_from_stream
        )
        return init

    def _hydrate(self, worker: Any, *, have_output_schema: bool) -> None:
        """Rebuild the transient fields from ``self._init`` (overridden per state)."""

    def _attach_plaintext(self, worker: Any) -> bytes | None:
        """Open this call's attach envelope, returning ``uuid || catalog_bytes``.

        Re-opened per turn from the sealed envelope rather than carried
        decrypted in :class:`VgiStreamInit`; see that class for why the
        decrypted form must not be serialized.

        Costs one AEAD open, and only for a stream that actually has an
        attach: outside a catalog context the envelope is ``None`` and this
        returns immediately, so the non-catalog path pays nothing.

        Args:
            worker: The :class:`~vgi.worker.Worker` serving this turn, whose
                signing key opens the envelope.

        Returns:
            The full framework plaintext, or ``None`` outside a catalog
            context.

        """
        assert self._init is not None
        sealed = self._init.init_call.bind_call.attach_opaque_data
        if sealed is None:
            return None
        return cast("bytes | None", worker._unwrap_attach_full(sealed))


@dataclass
class ScalarExchangeState(_VgiStreamInitHolder, ExchangeState):
    """Exchange state for scalar function streams.

    Calls ``ScalarFunctionGenerator.process()`` per batch. Each ``exchange()``
    call sends one input batch and receives one output batch.

    The init request and init response live in the ``init`` ref (see
    :class:`VgiStreamInit`); a scalar exchange is otherwise stateless between
    batches. ``_func_cls`` is transient and restored at the turn's entry.

    """

    _func_cls: Annotated[type[ScalarFunctionGenerator], Transient()] = field(default=None, repr=False)  # type: ignore[assignment]
    _vgi_tracer: Annotated[VgiTracer, Transient()] = field(default_factory=get_noop_tracer, repr=False)

    def _hydrate(self, worker: Any, *, have_output_schema: bool) -> None:
        """Restore ``_func_cls`` from the worker's function registry."""
        assert self._init is not None
        self._func_cls = worker._resolve_function(self._init.init_call.bind_call)
        self._vgi_tracer = worker._vgi_tracer

    def exchange(self, input: AnnotatedBatch, out: OutputCollector, ctx: CallContext) -> None:
        """Process one input batch through the scalar function."""
        init = self._enter_turn(ctx, out.output_schema)
        cls = self._func_cls
        batch = input.batch

        # Workaround: over HTTP, 0-column batches lose their row count because
        # Arrow IPC RecordBatch messages with no arrays default to length 0.
        # When a scalar function has no column inputs (e.g. "SELECT func()"),
        # the caller expects 1 output row but sends num_rows=0. Add a dummy
        # column so PyArrow preserves the row count, then strip it before
        # validation.
        inject_row = batch.num_columns == 0 and batch.num_rows == 0
        if inject_row:
            batch = pa.record_batch({"__row": pa.array([True])})

        timer = _timed_exchange(
            self._vgi_tracer,
            "vgi.execute.scalar",
            init.init_call.bind_call.function_name,
            init.init_call.bind_call.function_type.value,
            init.init_response.execution_id,
        )
        with timer:
            output = cls.process(
                batch=batch,
                init_call=init.init_call,
                init_response=init.init_response,
                # Shard on the UUID of the full attach plaintext persisted at init.
                storage=BoundStorage(
                    cls.storage,
                    init.init_response.execution_id,
                    attach_plaintext=self._attach_pt,
                ),
                auth_context=ctx.auth,
            )
            if inject_row:
                cls._validate_row_count(output, batch)
            else:
                cls._validate_row_count(output, input.batch)
            timer.record(
                input_rows=input.batch.num_rows,
                output_rows=output.num_rows,
                input_bytes=_batch_bytes(input.batch),
                output_bytes=_batch_bytes(output),
            )
        # Result-cache opt-in: a scalar declaring CACHE_CONTROL rides its vgi.cache.* keys on
        # the emit path's batch custom_metadata (per-batch — not the fixed IPC schema), so the
        # extension can memoize the output per distinct input value.
        cc_meta = cls.CACHE_CONTROL.to_metadata() if cls.CACHE_CONTROL is not None else None
        out.emit(output, metadata=cc_meta)


_log = logging.getLogger(__name__)


def _resolve_state_type(func_cls: type) -> type[StreamStateCodec] | None:
    """Extract the TState type parameter from a [`TableFunctionGenerator`][] or [`TableInOutGenerator`][].

    Walks the MRO looking for ``TableFunctionGenerator[TArgs, TState]`` or
    ``TableInOutGenerator[TArgs, TState]`` and returns ``TState`` if it can
    carry itself through the state token — i.e. if it satisfies
    [`StreamStateCodec`][]. ``ArrowSerializableDataclass`` does; so does any
    class that implements the two methods itself.

    Raises `TypeError` if the state type is a concrete class that cannot —
    this catches the problem early rather than silently falling back to
    initial_state() on each HTTP exchange, which looks like a stream that
    keeps restarting.
    """
    for klass in func_cls.__mro__:
        for base in getattr(klass, "__orig_bases__", ()):
            origin = get_origin(base)
            if origin is None:
                continue
            if issubclass(origin, (TableFunctionGenerator, TableInOutGenerator)):
                args = get_args(base)
                if len(args) >= 2:
                    state_type = args[1]
                    if isinstance(state_type, type) and _is_state_codec(state_type):
                        return state_type
                    if isinstance(state_type, type) and state_type is not type(None):
                        raise TypeError(
                            f"{func_cls.__name__}: TState type {state_type.__name__} cannot be "
                            f"carried through the HTTP state token; it needs serialize_to_bytes() "
                            f"and deserialize_from_bytes()."
                        )
    return None


def _partition_fields_from_schema(bind_schema: pa.Schema) -> list[pa.Field[Any]]:
    """Walk a bind schema and return fields annotated as partition columns.

    Recognises the ``vgi.partition_column = b"true"`` field metadata
    set by :func:`vgi.schema_utils.partition_field`. Used by the
    table-producer harness to precompute the list of partition fields
    once at wrapper construction, so per-emit validation only does an
    O(P) walk where P is the partition column count.
    """
    return list(_partition_fields_cached(_SchemaKey(bind_schema)))


class _SchemaKey:
    """Cache key for a schema whose *field metadata* is significant.

    ``pa.Schema.__eq__`` and ``__hash__`` ignore field metadata, so a schema
    annotated with partition columns is equal to — and hashes the same as — an
    unannotated schema of the same names and types. Keying a cache directly on
    a schema therefore conflates the two, and whichever was scanned first wins
    for both. That is not hypothetical: it made a function with no annotations
    inherit an annotated neighbour's partition fields, so the
    ``partition_values`` contract check silently passed where it had to raise,
    and it reproduced only on whichever transport happened to populate the
    cache in the losing order.

    The metadata-blind hash is kept deliberately — a hash may collide, it just
    may not lie — and equality does the discriminating via
    ``equals(check_metadata=True)``, measured at 0.042us.
    """

    __slots__ = ("schema",)

    def __init__(self, schema: pa.Schema) -> None:
        self.schema = schema

    def __hash__(self) -> int:
        return hash(self.schema)

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, _SchemaKey):
            return NotImplemented
        return bool(self.schema.equals(other.schema, check_metadata=True))


@lru_cache(maxsize=512)
def _partition_fields_cached(key: _SchemaKey) -> tuple[pa.Field[Any], ...]:
    """Memoized partition-field scan, keyed on the schema *including* metadata.

    Which columns are partition columns is a pure function of the schema's
    field metadata, and the schema is fixed for a stream -- but this ran on
    every turn, walking every field. Cost scales with width: 0.9us for one
    column, 6.5us for twelve.

    Returns a tuple so a caller cannot mutate the cached value; the public
    wrapper copies it into a list to keep its existing signature.

    Bounded because projection pushdown derives fresh schemas per query
    shape, so the key space is not closed the way a class-keyed cache is.
    """
    from vgi.schema_utils import VGI_PARTITION_COLUMN_KEY

    return tuple(
        f for f in key.schema if f.metadata is not None and f.metadata.get(VGI_PARTITION_COLUMN_KEY) == b"true"
    )


def _resolve_partition_min_max(
    field: pa.Field[Any],
    partition_kind: PartitionKind,
    batch: pa.RecordBatch,
    explicit: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] | None,
) -> tuple[pa.Scalar[Any], pa.Scalar[Any]]:
    """Resolve ``(min, max)`` for one partition column.

    Two paths:
    * Explicit: ``explicit[field.name]`` is a ``(pa.Scalar, pa.Scalar)``
      tuple with both elements typed to ``field.type``.
    * Auto-extract: read the column from the batch, derive
      ``(min, max)``. For SINGLE_VALUE, also validate single distinct
      non-null value.
    """
    if explicit is not None and field.name in explicit:
        pair = explicit[field.name]
        if not isinstance(pair, tuple) or len(pair) != 2:
            raise RuntimeError(f"partition_values[{field.name!r}] must be (min, max) tuple; got {pair!r}")
        min_s, max_s = pair
        if not isinstance(min_s, pa.Scalar) or not isinstance(max_s, pa.Scalar):
            raise RuntimeError(
                f"partition_values[{field.name!r}] elements must be pa.Scalar; "
                f"got ({type(min_s).__name__}, {type(max_s).__name__})"
            )
        if min_s.type != field.type:
            raise RuntimeError(
                f"partition_values[{field.name!r}] min type mismatch: declared {field.type}, got {min_s.type}"
            )
        if max_s.type != field.type:
            raise RuntimeError(
                f"partition_values[{field.name!r}] max type mismatch: declared {field.type}, got {max_s.type}"
            )
        return min_s, max_s

    # Auto-extract path.
    try:
        column = batch.column(field.name)
    except KeyError as exc:
        raise RuntimeError(
            f"column {field.name!r} is partition-annotated but absent from emitted batch; "
            f"pass partition_values={{{field.name!r}: (pa.scalar(...), pa.scalar(...))}}"
        ) from exc

    if partition_kind == PartitionKind.SINGLE_VALUE_PARTITIONS:
        # Count distinct non-null values; SINGLE_VALUE requires <= 1.
        # All-NULL columns are accepted: DuckDB routes NULL as its own
        # partition (Value::NotDistinctFrom(NULL, NULL) is true).
        non_null = pc.drop_null(column)
        if len(non_null) > 0:
            unique = pc.unique(non_null)
            if len(unique) > 1:
                raise RuntimeError(
                    f"column {field.name!r} has {len(unique)} distinct values; "
                    f"partition_kind=SINGLE_VALUE_PARTITIONS requires 1"
                )

    # ``pa.compute.min_max`` returns a scalar struct with min/max fields.
    # For all-null columns it returns null/null of the column's type,
    # which is exactly what we want.
    mm_struct = pc.min_max(column)
    return mm_struct["min"], mm_struct["max"]


def _build_partition_values_batch(
    partition_fields: list[pa.Field[Any]],
    resolved: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]],
) -> pa.RecordBatch:
    """Build the 2-row ``(min, max)`` `RecordBatch` from resolved scalars."""
    arrays: list[pa.Array[Any]] = []
    fields: list[pa.Field[Any]] = []
    for pf in partition_fields:
        min_s, max_s = resolved[pf.name]
        # pa.array([scalar, scalar]) infers the same type as the scalars;
        # the resolve step already validated those match field.type, so a
        # direct cast is a no-op except for any storage-layout normalisation.
        arr = pa.array([min_s, max_s], type=pf.type)
        arrays.append(arr)
        fields.append(pf)
    return pa.RecordBatch.from_arrays(arrays, schema=pa.schema(fields))


def _serialize_partition_values_batch(batch: pa.RecordBatch) -> str:
    """Serialize via Arrow IPC stream + base64.

    Matches the ``vgi_rpc.stream_state#b64`` convention used elsewhere.
    """
    sink = pa.BufferOutputStream()
    with pa.ipc.new_stream(sink, batch.schema) as writer:
        writer.write_batch(batch)
    # b64encode accepts buffer-protocol objects — no need to copy the
    # pa.Buffer into an intermediate bytes first.
    return base64.b64encode(sink.getvalue()).decode("ascii")


def _merge_partition_values(
    *,
    partition_fields: list[pa.Field[Any]],
    partition_kind: PartitionKind,
    batch: pa.RecordBatch,
    partition_values: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] | None,
    metadata: dict[str, str] | None,
) -> dict[str, str] | None:
    """Validate the partition_values kwarg and fold it into the emit metadata.

    Folds the resulting Arrow IPC bytes into the emit metadata dict under
    ``vgi_partition_values#b64``.

    Contract:

    * If ``partition_fields`` is empty (function did not annotate any
      partition column), then ``partition_values`` MUST be None —
      catches "I forgot to mark fields" bugs that would otherwise
      silently drop the kwarg.
    * If ``partition_fields`` is non-empty AND ``batch.num_rows == 0``:
      no metadata is emitted (empty-batch exemption — the C++ extension
      skips its requirement check on 0-row batches).
    * Otherwise: for each partition field, resolve ``(min, max)`` via
      :func:`_resolve_partition_min_max`. Build a 2-row IPC batch,
      serialize, base64-encode, set
      ``metadata["vgi_partition_values#b64"]``.
    """
    if not partition_fields:
        if partition_values is not None:
            raise RuntimeError(
                "out.emit(partition_values=...) requires partition-annotated fields "
                "in the bind schema. Use vgi.schema_utils.partition_field() to mark "
                "the column(s) and set Meta.partition_kind to a non-default value."
            )
        return metadata

    if batch.num_rows == 0:
        # Empty batches are exempt from partition-values; the C++ side
        # skips its requirement check for 0-row batches. Leave metadata
        # untouched so callers don't pay base64+IPC overhead for nothing.
        return metadata

    resolved: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] = {}
    for pf in partition_fields:
        resolved[pf.name] = _resolve_partition_min_max(
            pf,
            partition_kind,
            batch,
            partition_values,
        )

    values_batch = _build_partition_values_batch(partition_fields, resolved)
    b64 = _serialize_partition_values_batch(values_batch)

    merged: dict[str, str] = dict(metadata) if metadata else {}
    merged["vgi_partition_values#b64"] = b64
    return merged


def _merge_batch_index(
    *,
    supports_batch_index: bool,
    batch_index: int | None,
    metadata: dict[str, str] | None,
) -> dict[str, str] | None:
    """Validate the batch_index kwarg and fold it into the emit metadata dict.

    Contract:
      * If ``supports_batch_index`` is True, ``batch_index`` MUST be supplied.
        Forgetting the kwarg on an opted-in function is a programming error
        that would otherwise produce a data batch with no
        ``vgi_batch_index`` metadata — the C++ extension would raise an
        IOException at scan time; raising here gives the worker author a
        clearer line number.
      * If ``supports_batch_index`` is False, ``batch_index`` MUST NOT be
        supplied — catches "I forgot to set the Meta flag" bugs.
      * The merged value is a decimal-string of the int (matches the wire
        convention used by ``vgi_filter_version`` / ``vgi_join_keys_version``
        elsewhere in the codebase).
    """
    if supports_batch_index:
        if batch_index is None:
            raise RuntimeError("out.emit() requires batch_index= on a function with Meta.supports_batch_index = True")
    else:
        if batch_index is not None:
            raise RuntimeError("out.emit(batch_index=...) requires Meta.supports_batch_index = True")
    if batch_index is None:
        return metadata
    merged: dict[str, str] = dict(metadata) if metadata else {}
    merged["vgi_batch_index"] = str(batch_index)
    return merged


def _merge_parent_rows(
    *,
    parent_rows: list[int] | None,
    batch: pa.RecordBatch,
    metadata: dict[str, str] | None,
) -> dict[str, str] | None:
    """Fold per-output-row provenance into the emit metadata dict.

    Used by the **batched correlated LATERAL** operator (blended
    ``RowTransformFunction`` under ``FROM t, f(t.x, t.y)`` / ``LATERAL``): the
    C++ extension ships a whole input chunk to the worker in ONE exchange and
    reads ONE output batch, then maps each output row back to the input row
    that produced it via this array — so a 1->N fan-out or 1->0 filter can be
    batched instead of driven row-by-row.

    ``parent_rows[i]`` is the 0-based index (into the input batch) of the row
    that produced output row ``i``. Encoded as a raw little-endian ``int32``
    array (NOT Arrow IPC), base64-encoded, under ``vgi_rpc.parent_row#b64`` —
    the C++ side reinterprets the bytes directly. Absent metadata means an
    identity 1->1 map (the common case: the extension assumes it, and requires
    output rows == input rows).

    Contract: ``len(parent_rows)`` MUST equal ``batch.num_rows`` (a mismatch is
    a worker bug that would corrupt the stamping). Values are range-checked
    against the input width on the C++ side (which knows it authoritatively).
    """
    if parent_rows is None:
        return metadata
    if len(parent_rows) != batch.num_rows:
        raise RuntimeError(
            f"out.emit(parent_rows=...) length {len(parent_rows)} != batch.num_rows {batch.num_rows}; "
            "parent_rows must carry exactly one input-row index per emitted output row"
        )
    if batch.num_rows == 0:
        # Nothing to map; skip the base64+pack for an empty emit.
        return metadata
    raw = struct.pack(f"<{len(parent_rows)}i", *parent_rows)
    merged: dict[str, str] = dict(metadata) if metadata else {}
    merged["vgi_rpc.parent_row#b64"] = base64.b64encode(raw).decode("ascii")
    return merged


# Continued output (table-in-out exchange). A reply carrying
# ``vgi.status: HAVE_MORE_OUTPUT`` has more output for the same input batch: the
# client sends a *tick* -- a zero-row input batch carrying ``vgi.status: CONTINUE``
# -- and the worker answers it with the next batch, through ``resume()``. Every
# reply's ``parent_rows`` index the last real (non-tick) input batch.
STATUS_KEY = b"vgi.status"
HAVE_MORE_OUTPUT = b"HAVE_MORE_OUTPUT"
CONTINUE = b"CONTINUE"


def _merge_more_output(*, more: bool, metadata: dict[str, str] | None) -> dict[str, str] | None:
    """Fold ``more=True`` into the emit metadata as ``vgi.status: HAVE_MORE_OUTPUT``."""
    if not more:
        return metadata
    merged: dict[str, str] = dict(metadata) if metadata else {}
    merged[STATUS_KEY.decode()] = HAVE_MORE_OUTPUT.decode()
    return merged


def _is_tick(metadata: pa.KeyValueMetadata | None) -> bool:
    """Whether an exchange input batch is a continuation tick, not real input."""
    return metadata is not None and metadata.get(STATUS_KEY) == CONTINUE


def _decode_parent_rows(
    metadata: pa.KeyValueMetadata | None,
    *,
    output_rows: int,
    input_rows: int,
) -> list[int]:
    """Decode ``vgi_rpc.parent_row#b64`` from an exchange output batch's metadata.

    The client-side counterpart to :func:`_merge_parent_rows` above — ported
    from the VGI DuckDB extension's own reference decoder
    (``vgi_lateral_batch_operator.cpp``'s ``DecodeParentRow``) byte-for-byte,
    since a wrong or malformed ``parent_row`` array is not a missed
    optimization the way most other worker-declared metadata is: the caller
    has no independent way to recompute which output row came from which
    input row, so an unvalidated value here would produce silent data
    corruption (or an out-of-bounds read) rather than a merely suboptimal
    result. Every check below is load-bearing, not defensive polish.

    Args:
        metadata: The output batch's ``custom_metadata``, or ``None``.
        output_rows: Row count of the output batch this metadata came with.
        input_rows: Row count of the input batch shipped for this call.

    Returns:
        ``parent_rows[i]`` = the 0-based index into the input batch that
        produced output row ``i``. Always a concrete list — absent metadata
        synthesizes the identity map (only valid when ``output_rows ==
        input_rows``, else it's a raise, not a ``None``; see below).

    Raises:
        RuntimeError: If the metadata is malformed, or if it's absent but
            the row counts don't match (a worker emitting a different row
            count without provenance is a worker bug, not something to
            silently paper over).

    """
    if output_rows == 0:
        # Unambiguous regardless of input_rows or whether metadata is present:
        # a 0-row emit is a legitimate 1->0 filter (every input row dropped),
        # and _merge_parent_rows never encodes vgi_rpc.parent_row for an empty
        # emit in the first place (see its own `batch.num_rows == 0` branch) --
        # so this must be checked BEFORE the absent-metadata row-count-mismatch
        # check below, or a fully-filtered batch would wrongly look like a
        # worker bug.
        return []

    raw_b64 = metadata.get(b"vgi_rpc.parent_row#b64") if metadata else None
    if raw_b64 is None:
        if output_rows != input_rows:
            raise RuntimeError(
                f"worker returned {output_rows} output row(s) for {input_rows} input row(s) "
                "without vgi_rpc.parent_row provenance; a fan-out (1->N) or filtering (1->0) "
                "blended row-transform emit must carry per-output-row parent indices"
            )
        return list(range(output_rows))

    try:
        raw = base64.b64decode(raw_b64, validate=True)
    except (binascii.Error, ValueError) as e:
        raise RuntimeError(f"vgi_rpc.parent_row#b64 is not valid base64: {e}") from e

    expected_len = output_rows * 4
    if len(raw) != expected_len:
        raise RuntimeError(
            f"vgi_rpc.parent_row is {len(raw)} byte(s) for {output_rows} output row(s) (expected {expected_len})"
        )

    values = struct.unpack(f"<{output_rows}i", raw)
    for i, v in enumerate(values):
        if v < 0 or v >= input_rows:
            raise RuntimeError(f"parent_row[{i}] = {v} is out of range [0, {input_rows})")
    return list(values)


def _merge_cache_control(
    *,
    cache_control: CacheControl | None,
    metadata: dict[str, str] | None,
    is_first_batch: bool,
) -> dict[str, str] | None:
    """Fold a worker-provided :class:`CacheControl` into the emit metadata dict.

    The cache-control keys ride on the **first** emitted data batch only (the
    client reads them once per result). Passing ``cache_control`` on a later
    batch is a programming error — raising here gives the worker author a
    clearer line number than a silently-ignored advertisement.

    Explicit ``metadata={"vgi.cache.ttl": ...}`` keys already flow through the
    ``metadata`` kwarg unchanged; this helper only applies the typed
    :class:`CacheControl` object. When both are supplied the rendered
    ``CacheControl`` keys win (``dict.update`` last-write).
    """
    if cache_control is None:
        return metadata
    if not is_first_batch:
        raise RuntimeError("out.emit(cache_control=...) is only valid on the first emitted batch")
    merged: dict[str, str] = dict(metadata) if metadata else {}
    merged.update(cache_control.to_metadata())
    return merged


class VgiOutputCollector(Protocol):
    """Structural type for the ``out`` handed to a table function's body.

    VGI's emit-path wrappers (:class:`_TrackingOutputCollector`,
    :class:`_FilteringOutputCollector`) extend vgi-rpc's
    ``OutputCollector.emit`` with ``batch_index=`` and ``partition_values=``
    kwargs. Function bodies that opt into those features ``cast`` the
    framework-supplied ``out`` to this protocol before calling ``emit``:
    the base ``OutputCollector`` type cannot carry the wider signature
    without breaking ``process()`` override compatibility across every
    fixture.

    ``more=True`` (table-in-out only) says this input batch has more output:
    the framework calls the function's ``resume()`` for the next batch.
    """

    def emit(
        self,
        batch: pa.RecordBatch,
        batch_index: int | None = None,
        partition_values: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] | None = None,
        metadata: dict[str, str] | None = None,
        cache_control: CacheControl | None = None,
        parent_rows: list[int] | None = None,
        more: bool = False,
    ) -> None: ...

    def finish(self) -> None: ...

    def client_log(self, level: Any, message: str, **extra: str) -> None: ...


class _FilteringOutputCollector:
    """Wrapper that applies pushdown filters to emitted data batches.

    Intercepts emit() calls and applies the pushdown filter before
    delegating to the real `OutputCollector`. Threads ``batch_index=`` and
    ``metadata=`` kwargs through unchanged — validation lives on the
    innermost wrapper (``_TrackingOutputCollector``) so it happens exactly
    once regardless of which wrappers are stacked.
    """

    __slots__ = ("_inner", "_func_cls", "_filters")

    def __init__(
        self,
        inner: _TrackingOutputCollector,
        func_cls: type[TableFunctionBase[Any]],
        filters: Any,
    ) -> None:
        self._inner = inner
        self._func_cls = func_cls
        self._filters = filters

    def emit(
        self,
        batch: pa.RecordBatch,
        batch_index: int | None = None,
        partition_values: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] | None = None,
        metadata: dict[str, str] | None = None,
        cache_control: CacheControl | None = None,
        parent_rows: list[int] | None = None,
        more: bool = False,
    ) -> None:
        if parent_rows is not None and batch.num_rows > 0 and self._filters:
            # Provenance is per output row, so it must lose the rows the filter does.
            mask = self._filters.evaluate(batch)
            filtered: pa.RecordBatch = pc.filter(batch, mask)  # type: ignore[call-overload]
            parent_rows = cast("list[int]", pc.filter(pa.array(parent_rows, type=pa.int32()), mask).to_pylist())
        else:
            filtered = self._func_cls._apply_pushdown_filter(batch, self._filters)
        self._inner.emit(
            filtered,
            batch_index=batch_index,
            partition_values=partition_values,
            metadata=metadata,
            cache_control=cache_control,
            parent_rows=parent_rows,
            more=more,
        )

    def emit_pydict(self, data: dict[str, Any], schema: pa.Schema | None = None) -> None:
        batch = pa.RecordBatch.from_pydict(data, schema=schema or self._inner.output_schema)
        self.emit(batch)

    def finish(self) -> None:
        self._inner.finish()

    @property
    def finished(self) -> bool:
        return self._inner.finished

    def emit_client_log_message(self, msg: Any) -> None:
        self._inner.emit_client_log_message(msg)

    def client_log(self, level: Any, message: str, **extra: str) -> None:
        self._inner.client_log(level, message, **extra)

    def propagate(self) -> None:
        """No-op: state already propagated to inner collector."""

    @property
    def output_schema(self) -> pa.Schema:
        return self._inner.output_schema


class _TrackingOutputCollector:
    """Wrapper that tracks total rows and bytes emitted, delegating all else.

    Also the validation point for the ``batch_index=`` and
    ``partition_values=`` kwargs on ``out.emit()`` (see
    :func:`_merge_batch_index` and :func:`_merge_partition_values`). This
    wrapper is always the innermost wrapper in the table-function emit
    path, so validating here happens exactly once per emit regardless of
    whether :class:`_FilteringOutputCollector` is also in the stack.
    """

    __slots__ = (
        "_inner",
        "_supports_batch_index",
        "_partition_fields",
        "_partition_kind",
        "_batches_emitted",
        "_continuation",
        "_allows_more",
        "more",
        "total_rows",
        "total_bytes",
    )

    def __init__(
        self,
        inner: OutputCollector,
        supports_batch_index: bool = False,
        partition_fields: list[pa.Field[Any]] | None = None,
        partition_kind: PartitionKind = PartitionKind.NOT_PARTITIONED,
        continuation: bool = False,
        allows_more: bool = False,
    ) -> None:
        self._inner = inner
        self._supports_batch_index = supports_batch_index
        # Pre-computed list of partition-annotated fields from the bind
        # schema; empty when the function did not opt in to PartitionColumns.
        self._partition_fields = partition_fields or []
        self._partition_kind = partition_kind
        self._batches_emitted = 0
        # True when this collector answers a tick: its batch continues an earlier
        # reply, so it is never the input's first batch.
        self._continuation = continuation
        # Only a table-in-out exchange can continue its output; anywhere else the
        # client would never send the tick.
        self._allows_more = allows_more
        self.more = False
        self.total_rows = 0
        self.total_bytes = 0

    def emit(
        self,
        batch: pa.RecordBatch,
        batch_index: int | None = None,
        partition_values: dict[str, tuple[pa.Scalar[Any], pa.Scalar[Any]]] | None = None,
        metadata: dict[str, str] | None = None,
        cache_control: CacheControl | None = None,
        parent_rows: list[int] | None = None,
        more: bool = False,
    ) -> None:
        if more and not self._allows_more:
            raise ValueError("emit(more=True) is only valid in a table-in-out function's process() or resume()")
        merged_metadata = _merge_batch_index(
            supports_batch_index=self._supports_batch_index,
            batch_index=batch_index,
            metadata=metadata,
        )
        merged_metadata = _merge_partition_values(
            partition_fields=self._partition_fields,
            partition_kind=self._partition_kind,
            batch=batch,
            partition_values=partition_values,
            metadata=merged_metadata,
        )
        merged_metadata = _merge_parent_rows(
            parent_rows=parent_rows,
            batch=batch,
            metadata=merged_metadata,
        )
        merged_metadata = _merge_cache_control(
            cache_control=cache_control,
            metadata=merged_metadata,
            is_first_batch=(self._batches_emitted == 0 and not self._continuation),
        )
        merged_metadata = _merge_more_output(more=more, metadata=merged_metadata)
        self.more = more
        self._batches_emitted += 1
        self.total_rows += batch.num_rows
        self.total_bytes += _batch_bytes(batch)
        if merged_metadata is None:
            self._inner.emit(batch)
        else:
            self._inner.emit(batch, metadata=merged_metadata)

    @property
    def finished(self) -> bool:
        return self._inner.finished

    @property
    def output_schema(self) -> pa.Schema:
        return self._inner.output_schema

    def __getattr__(self, name: str) -> Any:
        return getattr(self._inner, name)


def _decode_filter_delta(filter_bytes: bytes) -> pa.RecordBatch:
    """Decode one IPC dynamic-filter delta into its single document batch."""
    if len(filter_bytes) > (17 << 20):
        raise ValueError("dynamic filter IPC payload exceeds the encoded-size limit")
    table = pa.ipc.open_stream(filter_bytes).read_all()
    batches = table.to_batches()
    if len(batches) != 1:
        raise ValueError("dynamic filter metadata must contain exactly one RecordBatch")
    return batches[0]


def _apply_filter_delta_bytes(current: Any, filter_bytes: bytes) -> Any:
    """Decode one IPC delta and apply it to existing immutable filter state."""
    if current is None:
        raise ValueError("dynamic filter delta received without an initial snapshot")
    return current.apply_delta(_decode_filter_delta(filter_bytes))


def _record_filter_delta(current: Any, history: list[bytes], filter_bytes: bytes) -> tuple[Any, list[bytes], list[str]]:
    """Apply one tick's dynamic-filter delta; return the new filters and what a cursor must carry.

    An HTTP stream cannot keep parsed filters between turns, so its cursor
    carries the deltas it has applied and :func:`_replay_filter_history` rebuilds
    the state from them on the next turn. Carrying *every* delta made each turn
    replay all of its predecessors -- quadratic in the tick count, and a Top-N
    scan gets a delta on nearly every tick (``dynamic_filter.test`` took ~200 s).

    So the history is compacted to the deltas that installed some predicate's
    *current* revision, tombstones included: for each ``(id, revision)`` of the
    live state, the first delta carrying it. Replaying just those reproduces the
    same predicates, values and revisions -- earlier updates to an ID are
    overwritten by its current revision, later ones were stale and stay stale --
    and the history stays bounded by the number of predicate IDs instead of
    growing per tick. Replay cannot always reproduce predicate *order* (an ID
    removed and later re-added moves to the end), so the order is returned
    alongside to be restored explicitly.

    Args:
        current: The stream's current ``PushdownFilters``.
        history: The compacted deltas applied so far.
        filter_bytes: The IPC bytes of the delta this tick carried.

    Returns:
        ``(filters, history, order)``: the updated filters, the compacted
        history including this delta if it is still needed, and the live
        predicate IDs in order.

    """
    updated = _apply_filter_delta_bytes(current, filter_bytes)
    wanted = set(updated._revision_map().items())
    kept: list[bytes] = []
    for delta in [*history, filter_bytes]:
        carried = set(delta_revisions(_decode_filter_delta(delta))) & wanted
        if carried:
            kept.append(delta)
            wanted -= carried
    return updated, kept, [p.id for p in updated.predicates]


def _replay_filter_history(filters: Any, history: list[bytes], order: list[str]) -> Any:
    """Rebuild a turn's filters from the init snapshot plus the carried deltas.

    Runs inside :func:`vgi.filter_v2.replaying_accepted_state` (see the call
    sites): every document here was validated when it first arrived, and both
    tokens are sealed by the worker.

    Args:
        filters: The ``PushdownFilters`` parsed from the init snapshot.
        history: The compacted deltas from :func:`_record_filter_delta`.
        order: The live predicate order recorded alongside them.

    Returns:
        The stream's current ``PushdownFilters``.

    """
    for filter_bytes in history:
        filters = _apply_filter_delta_bytes(filters, filter_bytes)
    return filters._with_predicate_order(order) if history else filters


@dataclass
class TableProducerState(_VgiStreamInitHolder, ProducerState):
    """Producer state for table function streams.

    Calls ``TableFunctionGenerator.process()`` per tick. Each ``produce()``
    call delegates to the function's process method which uses ``out`` directly.

    When ``auto_apply_filters`` is enabled on the function class, pushdown
    filters from the init request are automatically applied to each output
    batch after ``process()`` produces it.

    The init request and init response live in the ``init`` ref (see
    :class:`VgiStreamInit`). What remains here is the cursor:
    ``_user_state_bytes`` and the dynamic-filter history. Transient fields are
    restored at the turn's entry.

    ``_user_state`` is serialized when it is an ``ArrowSerializableDataclass``,
    allowing iteration state to survive HTTP round-trips.  When the state type
    is not serializable, it falls back to ``initial_state()`` on rehydration.

    """

    _user_state_bytes: bytes | None = field(default=None, repr=False)
    _func_cls: Annotated[type[TableFunctionGenerator[Any]], Transient()] = field(default=None, repr=False)  # type: ignore[assignment]
    _params: Annotated[ProcessParams[Any], Transient()] = field(default=None, repr=False)  # type: ignore[arg-type]
    _user_state: Annotated[Any, Transient()] = field(default=None, repr=False)
    _pushdown_filters: Annotated[Any, Transient()] = field(default=None, repr=False)  # PushdownFilters | None
    _auto_apply: Annotated[bool, Transient()] = field(default=False, repr=False)
    # The dynamic-filter deltas this stream must replay on an HTTP turn, compacted by
    # _record_filter_delta, and the live predicate order they rebuild.
    _filter_delta_history: list[bytes] = field(default_factory=list, repr=False)
    _filter_predicate_order: list[str] = field(default_factory=list, repr=False)
    _vgi_tracer: Annotated[VgiTracer, Transient()] = field(default_factory=get_noop_tracer, repr=False)
    # Conditional-revalidation validators read off the first tick's custom_metadata
    # and surfaced to the generator via ProcessParams (M6). None on a normal call.
    _if_none_match: Annotated[str | None, Transient()] = field(default=None, repr=False)
    _if_modified_since: Annotated[str | None, Transient()] = field(default=None, repr=False)

    def __post_init__(self) -> None:
        """Resolve pushdown filters for both manual and automatic consumers."""
        if self._func_cls is not None:
            self._auto_apply = self._func_cls._should_auto_apply_filters()
            init_call = self._params.init_call if self._params is not None else None
            if init_call is not None and init_call.pushdown_filters is not None:
                self._pushdown_filters = self._func_cls.pushdown_filters(
                    init_call.pushdown_filters,
                    join_keys=init_call.join_keys,
                    output_schema=init_call.output_schema,
                )

    def _to_row_dict(self) -> dict[str, object]:
        """Serialize _user_state into _user_state_bytes before standard serialization."""
        if self._user_state is not None and _is_state_codec(type(self._user_state)):
            self._user_state_bytes = self._user_state.serialize_to_bytes()
        return super()._to_row_dict()

    def _hydrate(self, worker: Any, *, have_output_schema: bool) -> None:
        """Restore transient fields from the resolved init (an HTTP turn's entry)."""
        init = self._init
        assert init is not None
        func_cls = worker._resolve_function(init.init_call.bind_call)
        assert issubclass(func_cls, TableFunctionGenerator)
        self._func_cls = func_cls
        self._vgi_tracer = worker._vgi_tracer
        proj_ids = _effective_projection_ids(func_cls, init.init_call.projection_ids)
        # A cancel turn of a stream whose init carries no output schema (it is
        # the stream's) has no schema to narrow; on_cancel gets an empty one.
        output_schema = project_schema(proj_ids, init.init_call.output_schema) if have_output_schema else pa.schema([])
        self._params = ProcessParams(
            args=func_cls._parse_arguments(
                func_cls.FunctionArguments,
                resolved_arguments(init.init_call.bind_call),
                blended=func_cls._is_blended(),
            ),
            init_call=init.init_call,
            init_response=init.init_response,
            output_schema=output_schema,
            settings=_batch_to_scalar_dict(init.init_call.bind_call.settings),
            secrets=SecretsAccessor(init.init_call.bind_call.secrets).to_dict(),
            # The worker's key, or split_payloads refuses on every continuation.
            # Over HTTP the params are rebuilt per tick, so omitting it here made
            # a rehydrated split scan reject tokens this same process had sealed
            # — the bug already fixed at init, one call site along.
            signing_key=worker._signing_key,
            # Storage shards on the full plaintext (uuid||catalog_bytes); the
            # body sees only the stripped catalog bytes. Re-opened from the
            # sealed envelope rather than carried decrypted -- see VgiStreamInit.
            storage=BoundStorage(
                func_cls.storage,
                init.init_response.execution_id,
                attach_plaintext=self._attach_pt,
            ),
            attach_opaque_data=attach_catalog_bytes(self._attach_pt),
            transaction_opaque_data=worker._unwrap_transaction_for(init.init_call),
        )
        # Re-derive pushdown filters before any fallback initial_state() call so
        # manual consumers see the same required/current state after HTTP rehydrate.
        self._auto_apply = func_cls._should_auto_apply_filters()
        if init.init_call.pushdown_filters is not None and have_output_schema:
            # Everything re-parsed here was validated when it first arrived.
            with replaying_accepted_state():
                self._pushdown_filters = _replay_filter_history(
                    func_cls.pushdown_filters(
                        init.init_call.pushdown_filters,
                        join_keys=init.init_call.join_keys,
                        output_schema=init.init_call.output_schema,
                    ),
                    self._filter_delta_history,
                    self._filter_predicate_order,
                )
            self._params = dataclasses.replace(self._params, current_pushdown_filters=self._pushdown_filters)
        # Restore _user_state from serialized bytes if available
        if self._user_state_bytes is not None:
            state_type = _resolve_state_type(func_cls)
            if state_type is not None:
                self._user_state = state_type.deserialize_from_bytes(self._user_state_bytes)
                _log.debug("Restored user state from token: %s", type(self._user_state).__name__)
            else:
                _log.debug("State type not serializable, falling back to initial_state()")
                self._user_state = func_cls.initial_state(self._params)
        else:
            self._user_state = func_cls.initial_state(self._params)

    def process(self, input: AnnotatedBatch, out: OutputCollector, ctx: CallContext) -> None:
        """Process tick batch — check for dynamic filter updates, then produce."""
        self._enter_turn(ctx, out.output_schema)
        if input.custom_metadata is not None:
            encoded = input.custom_metadata.get(b"vgi_pushdown_filters")
            if encoded is not None:
                self._update_filters_from_metadata(encoded)
            # Conditional-revalidation validators (M6): the client holds a stale
            # cached result and asks the worker to confirm freshness cheaply.
            inm = input.custom_metadata.get(b"vgi.cache.if_none_match")
            ims = input.custom_metadata.get(b"vgi.cache.if_modified_since")
            if inm is not None:
                self._if_none_match = inm.decode("utf-8")
            if ims is not None:
                self._if_modified_since = ims.decode("utf-8")
        self.produce(out, ctx)

    def _update_filters_from_metadata(self, encoded_filters: bytes) -> None:
        """Decode and apply dynamic filter update from tick metadata."""
        import base64

        if len(encoded_filters) > (24 << 20):
            raise ValueError("base64 dynamic filter metadata exceeds the encoded-size limit")
        filter_bytes = base64.b64decode(encoded_filters, validate=True)
        self._pushdown_filters, self._filter_delta_history, self._filter_predicate_order = _record_filter_delta(
            self._pushdown_filters, self._filter_delta_history, filter_bytes
        )

    def produce(self, out: OutputCollector, ctx: CallContext) -> None:
        """Produce the next output batch from the table function."""
        init = self._enter_turn(ctx, out.output_schema)
        params = dataclasses.replace(
            self._params,
            auth_context=ctx.auth,
            current_pushdown_filters=self._pushdown_filters,
            if_none_match=self._if_none_match,
            if_modified_since=self._if_modified_since,
        )
        timer = _timed_exchange(
            self._vgi_tracer,
            "vgi.execute.table",
            init.init_call.bind_call.function_name,
            init.init_call.bind_call.function_type.value,
            init.init_response.execution_id,
        )
        with timer:
            tracking_out = _TrackingOutputCollector(
                out,
                supports_batch_index=self._func_cls._supports_batch_index(),
                partition_fields=_partition_fields_from_schema(init.init_call.output_schema),
                partition_kind=self._func_cls._partition_kind(),
            )
            if self._auto_apply and self._pushdown_filters is not None:
                filtered_out = _FilteringOutputCollector(tracking_out, self._func_cls, self._pushdown_filters)
                self._func_cls.process(params, self._user_state, filtered_out)  # type: ignore[arg-type]
                filtered_out.propagate()
            else:
                self._func_cls.process(params, self._user_state, tracking_out)  # type: ignore[arg-type]
            timer.record(
                output_rows=tracking_out.total_rows,
                output_bytes=tracking_out.total_bytes,
            )

    def on_cancel(self, ctx: CallContext) -> None:
        """Forward cancel signal to the user function's classmethod."""
        try:
            self._enter_turn(ctx, None)
        except Exception:
            _log.debug("on_cancel: init state did not resolve", exc_info=True)
            return
        if self._func_cls is None or self._params is None:
            return
        params = dataclasses.replace(self._params, auth_context=ctx.auth)
        try:
            self._func_cls.on_cancel(params, self._user_state)
        except Exception:
            _log.debug("on_cancel hook raised", exc_info=True)


@dataclass
class TableInOutExchangeState(_VgiStreamInitHolder, ExchangeState):
    """Exchange state for table-in-out function streams (INPUT phase).

    Calls ``TableInOutGenerator.process()`` per input batch. Each
    ``exchange()`` call sends one input batch and receives one output batch.

    When ``auto_apply_filters`` is enabled, pushdown filters from the init
    request are automatically applied to each output batch.

    The init request and init response live in the ``init`` ref (see
    :class:`VgiStreamInit`). What remains here is the cursor:
    ``_user_state_bytes``, ``_more_pending`` (whether the last reply said more,
    so the next input must be a tick), and the dynamic-filter history.
    Transient fields are restored at the turn's entry.

    ``_user_state`` is serialized when it is an ``ArrowSerializableDataclass``,
    allowing iteration state to survive HTTP round-trips.

    """

    _user_state_bytes: bytes | None = field(default=None, repr=False)
    _func_cls: Annotated[type[TableInOutGenerator[Any]], Transient()] = field(default=None, repr=False)  # type: ignore[assignment]
    _params: Annotated[ProcessParams[Any], Transient()] = field(default=None, repr=False)  # type: ignore[arg-type]
    _user_state: Annotated[Any, Transient()] = field(default=None, repr=False)
    _pushdown_filters: Annotated[Any, Transient()] = field(default=None, repr=False)  # PushdownFilters | None
    _auto_apply: Annotated[bool, Transient()] = field(default=False, repr=False)
    # The dynamic-filter deltas this stream must replay on an HTTP turn, compacted by
    # _record_filter_delta, and the live predicate order they rebuild.
    _filter_delta_history: list[bytes] = field(default_factory=list, repr=False)
    _filter_predicate_order: list[str] = field(default_factory=list, repr=False)
    # Whether the last reply said HAVE_MORE_OUTPUT, so a continuation tick is valid.
    _more_pending: bool = field(default=False, repr=False)
    _vgi_tracer: Annotated[VgiTracer, Transient()] = field(default_factory=get_noop_tracer, repr=False)

    def __post_init__(self) -> None:
        """Resolve pushdown filters for both manual and automatic consumers."""
        if self._func_cls is not None:
            self._auto_apply = self._func_cls._should_auto_apply_filters()
            init_call = self._params.init_call if self._params is not None else None
            if init_call is not None and init_call.pushdown_filters is not None:
                self._pushdown_filters = self._func_cls.pushdown_filters(
                    init_call.pushdown_filters,
                    join_keys=init_call.join_keys,
                    output_schema=init_call.output_schema,
                )

    def _to_row_dict(self) -> dict[str, object]:
        """Serialize _user_state into _user_state_bytes before standard serialization."""
        if self._user_state is not None and _is_state_codec(type(self._user_state)):
            self._user_state_bytes = self._user_state.serialize_to_bytes()
        return super()._to_row_dict()

    def _hydrate(self, worker: Any, *, have_output_schema: bool) -> None:
        """Restore transient fields from the resolved init (an HTTP turn's entry)."""
        init = self._init
        assert init is not None
        func_cls = worker._resolve_function(init.init_call.bind_call)
        assert issubclass(func_cls, TableInOutGenerator)
        self._func_cls = func_cls
        self._vgi_tracer = worker._vgi_tracer
        proj_ids = _effective_projection_ids(func_cls, init.init_call.projection_ids)
        # A cancel turn of a stream whose init carries no output schema (it is
        # the stream's) has no schema to narrow; on_cancel gets an empty one.
        output_schema = project_schema(proj_ids, init.init_call.output_schema) if have_output_schema else pa.schema([])
        self._params = ProcessParams(
            args=func_cls._parse_arguments(
                func_cls.FunctionArguments,
                resolved_arguments(init.init_call.bind_call),
                blended=func_cls._is_blended(),
            ),
            init_call=init.init_call,
            init_response=init.init_response,
            output_schema=output_schema,
            settings=_batch_to_scalar_dict(init.init_call.bind_call.settings),
            secrets=SecretsAccessor(init.init_call.bind_call.secrets).to_dict(),
            # The worker's key, or split_payloads refuses on every continuation.
            # Over HTTP the params are rebuilt per tick, so omitting it here made
            # a rehydrated split scan reject tokens this same process had sealed
            # — the bug already fixed at init, one call site along.
            signing_key=worker._signing_key,
            # Storage shards on the full plaintext (uuid||catalog_bytes); the
            # body sees only the stripped catalog bytes. Re-opened from the
            # sealed envelope rather than carried decrypted -- see VgiStreamInit.
            storage=BoundStorage(
                func_cls.storage,
                init.init_response.execution_id,
                attach_plaintext=self._attach_pt,
            ),
            attach_opaque_data=attach_catalog_bytes(self._attach_pt),
            transaction_opaque_data=worker._unwrap_transaction_for(init.init_call),
        )
        self._auto_apply = func_cls._should_auto_apply_filters()
        if init.init_call.pushdown_filters is not None and have_output_schema:
            # Everything re-parsed here was validated when it first arrived.
            with replaying_accepted_state():
                self._pushdown_filters = _replay_filter_history(
                    func_cls.pushdown_filters(
                        init.init_call.pushdown_filters,
                        join_keys=init.init_call.join_keys,
                        output_schema=init.init_call.output_schema,
                    ),
                    self._filter_delta_history,
                    self._filter_predicate_order,
                )
            self._params = dataclasses.replace(self._params, current_pushdown_filters=self._pushdown_filters)
        # Restore _user_state from serialized bytes if available
        if self._user_state_bytes is not None:
            state_type = _resolve_state_type(func_cls)
            if state_type is not None:
                self._user_state = state_type.deserialize_from_bytes(self._user_state_bytes)
            else:
                self._user_state = func_cls.initial_state(self._params)
        else:
            self._user_state = func_cls.initial_state(self._params)

    def exchange(self, input: AnnotatedBatch, out: OutputCollector, ctx: CallContext) -> None:
        """Process one input batch through the table-in-out function."""
        init = self._enter_turn(ctx, out.output_schema)
        if input.custom_metadata is not None:
            encoded = input.custom_metadata.get(b"vgi_pushdown_filters")
            if encoded is not None:
                import base64

                if len(encoded) > (24 << 20):
                    raise ValueError("base64 dynamic filter metadata exceeds the encoded-size limit")
                filter_bytes = base64.b64decode(encoded, validate=True)
                self._pushdown_filters, self._filter_delta_history, self._filter_predicate_order = _record_filter_delta(
                    self._pushdown_filters, self._filter_delta_history, filter_bytes
                )
        params = dataclasses.replace(
            self._params,
            auth_context=ctx.auth,
            current_pushdown_filters=self._pushdown_filters,
        )
        # Conditional-revalidation validators (exchange-mode result cache): the client
        # holds a stale cached result for THIS input unit and asks the worker to confirm
        # freshness cheaply. Surfaced on params so process() can answer with a 0-row
        # CacheControl(not_modified=True) instead of recomputing. Ride the input batch's
        # custom_metadata (attached by the C++ WriteInputBatch).
        if input.custom_metadata is not None:
            inm = input.custom_metadata.get(b"vgi.cache.if_none_match")
            ims = input.custom_metadata.get(b"vgi.cache.if_modified_since")
            if inm is not None or ims is not None:
                params = dataclasses.replace(
                    params,
                    if_none_match=inm.decode("utf-8") if inm is not None else None,
                    if_modified_since=ims.decode("utf-8") if ims is not None else None,
                )
        timer = _timed_exchange(
            self._vgi_tracer,
            "vgi.execute.table_in_out",
            init.init_call.bind_call.function_name,
            init.init_call.bind_call.function_type.value,
            init.init_response.execution_id,
        )
        # A tick asks for the next batch of the last input's output (see STATUS_KEY),
        # and is the only valid input while that output is pending.
        tick = _is_tick(input.custom_metadata)
        name = init.init_call.bind_call.function_name
        if tick and not self._more_pending:
            raise RuntimeError(f"{name}: continuation tick received, but no output is pending")
        if tick and input.batch.num_rows != 0:
            raise RuntimeError(f"{name}: a continuation tick must have no rows, got {input.batch.num_rows}")
        if not tick and self._more_pending:
            raise RuntimeError(f"{name}: input received while output is pending; expected a continuation tick")
        with timer:
            tracking_out = _TrackingOutputCollector(
                out,
                supports_batch_index=self._func_cls._supports_batch_index(),
                partition_fields=_partition_fields_from_schema(init.init_call.output_schema),
                partition_kind=self._func_cls._partition_kind(),
                continuation=tick,
                allows_more=True,
            )
            target: Any = tracking_out
            if self._auto_apply and self._pushdown_filters is not None:
                target = _FilteringOutputCollector(tracking_out, self._func_cls, self._pushdown_filters)
            if tick:
                self._func_cls.resume(params, self._user_state, target)
            else:
                self._func_cls.process(params, self._user_state, input.batch, target)
            self._more_pending = tracking_out.more
            timer.record(
                input_rows=input.batch.num_rows,
                output_rows=tracking_out.total_rows,
                input_bytes=_batch_bytes(input.batch),
                output_bytes=tracking_out.total_bytes,
            )

    def on_cancel(self, ctx: CallContext) -> None:
        """Forward cancel signal to the user function's classmethod."""
        try:
            self._enter_turn(ctx, None)
        except Exception:
            _log.debug("on_cancel: init state did not resolve", exc_info=True)
            return
        if self._func_cls is None or self._params is None:
            return
        params = dataclasses.replace(self._params, auth_context=ctx.auth)
        try:
            self._func_cls.on_cancel(params, self._user_state)
        except Exception:
            _log.debug("on_cancel hook raised", exc_info=True)


@dataclass
class BufferedFinalizeState(ProducerState):
    """Cursor-driven streaming finalize. Drains a state_log via cursor.

    Used by the streaming-shape `[`TableInOutGenerator`][]` FINALIZE phase
    (not the new ``TableBufferingFunction`` path — that has its own
    `[`TableBufferingFinalizeState`][]`). Wire-serializable end-to-end:
    nothing here is Transient, nothing holds object references. Each
    ``produce()`` tick: cold-build `BoundedStorage` from
    (execution_id + attach), scan the next page of log rows past
    ``cursor``, emit, advance cursor. No per-tick user code — the
    worker's init handler materializes the user's
    ``finalize() -> list[batch]`` return into `BoundedStorage` at init
    time, and produce() drains it.

    Attributes:
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys the worker-owned state log
            this stream drains.
        ns: Namespace component of the state-log key the cursor scans within.
        key: Key component of the state-log entry the cursor scans within.
        cursor: Opaque pagination cursor into the state log; ``b""`` means
            before-first (start of the log).
        attach_opaque_data: Opaque per-attach catalog session token (bytes) used to
            rebuild `BoundStorage`; ``None`` outside a catalog context.
    """

    execution_id: bytes = b""
    # Declared as the enum, not as ``bytes``, even though FrameworkNS *is* a
    # bytes subclass and both callers pass a member. The annotation is what
    # the codecs serialize against: under ``bytes`` an Enum is written as its
    # ``.name`` and read back as raw bytes, so FrameworkNS.STREAMING_FINALIZE
    # returned from an HTTP round trip as b"STREAMING_FINALIZE" instead of its
    # real value b"_vgi/streaming_finalize". Since ``ns`` keys the state-log
    # scan in produce(), that silently scanned a namespace nothing was written
    # to — no rows, an early finish, a finalize that emits short rather than
    # erroring. Declaring the enum makes both codecs round-trip the member
    # itself, and keeps the reserved-prefix guard in _coerce_ns working, which
    # accepts the b"_vgi/" prefix ONLY from a FrameworkNS member.
    ns: FrameworkNS = FrameworkNS.STREAMING_FINALIZE
    key: bytes = b""
    cursor: bytes = b""  # opaque, b"" = before-first
    attach_opaque_data: bytes | None = None

    def produce(self, out: OutputCollector, ctx: CallContext) -> None:
        """Drain the next page of (ns, key) past cursor; finish at EOL."""
        # Local imports keep the protocol module's import graph minimal
        # and avoid a circular dependency on vgi.worker.
        from vgi.table_in_out_function import pack_int_cursor, unpack_int_cursor
        from vgi.worker import (
            _build_bound_storage_from_fields,
            _decode_ipc_batch,
        )

        storage = _build_bound_storage_from_fields(
            self.execution_id,
            self.attach_opaque_data,
            ctx,
        )
        last_id = unpack_int_cursor(self.cursor)
        # OutputCollector enforces one data batch per produce() tick, so
        # we read exactly one row per call. Framework loops the ticks
        # until out.finish() is called on EOS.
        rows = storage.state_log_scan(
            self.ns,
            self.key,
            after_id=last_id,
            limit=1,
        )
        if not rows:
            out.finish()
            return
        log_id, value = rows[0]
        out.emit(_decode_ipc_batch(value))
        self.cursor = pack_int_cursor(log_id)


@dataclass
class TableBufferingFinalizeState(ProducerState):
    """Streaming finalize state for ``TableBufferingFunction.finalize``.

    Producer-mode stream parameterized by (execution_id, finalize_state_id).
    One streaming RPC per finalize_state_id; framework calls user's
    ``cls.finalize(params, finalize_state_id, state, out)`` per tick,
    serializing the user's ``state_blob`` between ticks so the stream
    survives worker-process boundaries (HTTP transport).

    Attributes:
        function_name: Registered name of the VGI function this stream targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        transaction_id: Hex-encoded VGI transaction id when inside a transaction,
            ``None`` otherwise.
        finalize_state_id: Opaque id of the finalize partition this stream serves
            (chosen by the worker's combine()).
        state_blob: Serialized form of the user's TFinalizeState
            (ArrowSerializableDataclass bytes), or ``b""`` on the first tick before
            initial_finalize_state() runs.
        state_initialized: True after the user's initial_finalize_state() has been
            invoked and ``state_blob`` is populated; distinguishes first tick
            (build initial) from subsequent tick (deserialize existing).
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        projection_ids: Column indices to project, carried from the InitRequest and
            wire-serialized on every tick so an HTTP rehydration on a different
            worker still knows which columns to project; ``None`` when no projection.
        pushdown_filters: Serialized filter predicates carried from the InitRequest,
            wire-serialized on every tick so a rehydrated worker still applies them;
            ``None`` when no filters apply.
        output_schema: Unprojected bind output schema used to validate v2 filter
            column references on every rehydrated finalize tick.
        join_keys: Exact external IN key batches carried with the filter state.
    """

    function_name: str = ""
    execution_id: bytes = b""
    transaction_id: bytes | None = None
    finalize_state_id: bytes = b""
    state_blob: bytes = b""
    state_initialized: bool = False
    attach_opaque_data: bytes | None = None
    projection_ids: list[int] | None = None
    pushdown_filters: Annotated[pa.RecordBatch | None, ArrowType(pa.large_binary())] = None
    output_schema: Annotated[pa.Schema | None, ArrowType(pa.binary())] = None
    join_keys: Annotated[list[pa.RecordBatch] | None, ArrowType(pa.list_(pa.large_binary()))] = None

    def produce(self, out: OutputCollector, ctx: CallContext) -> None:
        """Drive one tick of the user's finalize() callback."""
        # Local import: keeps the protocol module's import graph minimal
        # and avoids a circular dependency on vgi.worker.
        from vgi.worker import run_table_buffering_finalize_tick

        run_table_buffering_finalize_tick(self, out, ctx)

    def on_cancel(self, ctx: CallContext) -> None:
        """Forward the framework's cancel signal to ``cls.on_cancel``.

        Fired by vgi-rpc when the consumer abandons the stream before EOS
        (DuckDB LIMIT, exception unwind, user break). Resolves func_cls
        + params the same way ``produce()`` does (cold-load from storage)
        and deserializes the user's last-emitted finalize state from
        ``self.state_blob``. Anything raised inside the user hook is
        swallowed — we're already on a teardown path; don't mask the
        original cancel.

        Idempotent: if ``state_initialized`` is False we haven't yet run
        ``initial_finalize_state``, so there's no user state worth
        forwarding — skip rather than build a fresh one just to discard it.
        """
        if not self.state_initialized:
            return
        # Local imports: same reason as produce(); the worker module pulls
        # in heavy dependencies (FunctionStorage backends, etc.) that we
        # don't want eager-loaded on protocol import.
        from dataclasses import dataclass as _dc

        from vgi.worker import _deserialize_finalize_state

        @_dc
        class _CancelStubRequest:
            function_name: str
            execution_id: bytes
            attach_opaque_data: bytes | None
            transaction_id: bytes | None

        stub = _CancelStubRequest(
            function_name=self.function_name,
            execution_id=self.execution_id,
            attach_opaque_data=self.attach_opaque_data,
            transaction_id=self.transaction_id,
        )
        worker = ctx.implementation
        if worker is None:
            # produce() raises in this case; on_cancel is teardown so we
            # silently skip — better than crashing during pipeline unwind.
            return
        try:
            func_cls, params = worker._load_table_buffering_params(
                stub,
                ctx,
                attach_already_unwrapped=True,
            )
        except Exception:  # noqa: BLE001 — teardown path, swallow
            return
        user_state = _deserialize_finalize_state(func_cls, self.state_blob) if self.state_blob else None
        with contextlib.suppress(Exception):
            func_cls.on_cancel(params, self.finalize_state_id, user_state)


# Type alias for the union of all stream state variants produced by init().
# vgi-rpc resolves this union using a method-local numeric tag in HTTP state
# tokens, so state recovery does not depend on Python class names.
ProcessState = (
    ScalarExchangeState
    | TableProducerState
    | TableInOutExchangeState
    | BufferedFinalizeState
    | TableBufferingFinalizeState
)


# ---------------------------------------------------------------------------
# Aggregate Function RPC Types (all unary request/response)
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateBindRequest(ArrowSerializableDataclass):
    """Request for aggregate_bind — resolve output schema.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        arguments: The bound function [`Arguments`][].
        input_schema: Serialized Arrow schema of the input table; ``None`` when the
            aggregate has no value inputs.
        settings: Serialized DuckDB session settings relevant to the function.
        secrets: Serialized resolved secret values the function declared it needs.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
        argument_names: Resolved names aligned with the complete logical
            argument order; ``None`` when the engine cannot provide them.
    """

    function_name: str
    arguments: Annotated[Arguments, ArrowType(pa.binary())]
    input_schema: Annotated[pa.Schema | None, ArrowType(pa.binary())] = None
    settings: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    secrets: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None
    argument_names: Annotated[list[str | None] | None, ArrowType(pa.list_(pa.string()))] = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateBindResponse(ArrowSerializableDataclass):
    """Response from aggregate_bind.

    Attributes:
        output_schema: Serialized Arrow schema of the rows the function produces.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
    """

    output_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    execution_id: bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateUpdateRequest(ArrowSerializableDataclass):
    """Request for aggregate_update — accumulate rows into per-group state.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        input_batch: An input Arrow ``RecordBatch`` for this call, as full IPC
            stream bytes (schema + data + EOS).
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    input_batch: bytes  # Full IPC stream bytes (schema + data + EOS)
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateUpdateResponse(ArrowSerializableDataclass):
    """Response from aggregate_update — empty ack."""

    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateCombineRequest(ArrowSerializableDataclass):
    """Request for aggregate_combine — merge source states into targets.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        merge_batch: Serialized partial aggregate states to combine, as full IPC
            stream bytes.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    merge_batch: bytes  # Full IPC stream bytes
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateCombineResponse(ArrowSerializableDataclass):
    """Response from aggregate_combine — empty ack."""

    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateFinalizeRequest(ArrowSerializableDataclass):
    """Request for aggregate_finalize — produce results for group_ids.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        group_ids_batch: Serialized batch of aggregate group ids this call
            addresses, as full IPC stream bytes.
        output_schema: Serialized Arrow schema of the rows the function produces.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    group_ids_batch: bytes  # Full IPC stream bytes
    output_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateFinalizeResponse(ArrowSerializableDataclass):
    """Response from aggregate_finalize — result batch as IPC stream bytes.

    Attributes:
        result_batch: The Arrow ``RecordBatch`` the call produced, as full IPC
            stream bytes.
    """

    result_batch: bytes  # Full IPC stream bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateDestructorRequest(ArrowSerializableDataclass):
    """Request for aggregate_destructor — best-effort state cleanup.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        group_ids_batch: Serialized batch of aggregate group ids whose state should
            be released, as full IPC stream bytes.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    group_ids_batch: bytes  # Full IPC stream bytes
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateDestructorResponse(ArrowSerializableDataclass):
    """Response from aggregate_destructor — empty ack."""

    pass


# ---------------------------------------------------------------------------
# Table Sink+Source RPC Types
# ---------------------------------------------------------------------------
# Sink+Source PhysicalOperator path for TableBufferingFunction subclasses.
# Contract:
#   * process() is UNARY; the worker-chosen state_id rides on the response
#     as opaque bytes.
#   * state_ids / finalize_state_ids are opaque bytes throughout.
#   * finalize is the existing streaming-init path with new
#     TableBufferingFinalizeState driving user finalize() per tick.


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingProcessRequest(ArrowSerializableDataclass):
    """Request for table_buffering_process — sink one batch (unary).

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        input_batch: An input Arrow ``RecordBatch`` for this call, as full IPC
            stream bytes.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        transaction_id: Hex-encoded VGI transaction id when inside a transaction,
            ``None`` otherwise.
        batch_index: Ordinal of this batch within the input stream when the function
            opts into batch-index tracking; ``None`` otherwise.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    input_batch: bytes  # Full IPC stream bytes
    attach_opaque_data: bytes | None = None
    transaction_id: bytes | None = None
    batch_index: int | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingProcessResponse(ArrowSerializableDataclass):
    """Response from table_buffering_process — the worker-chosen state_id.

    Attributes:
        state_id: Opaque worker-chosen identifier for the buffered state this sink
            call produced; passed back in a later combine().
    """

    state_id: bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingCombineRequest(ArrowSerializableDataclass):
    """Request for table_buffering_combine — once-per-query end-of-input.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        state_ids: Opaque worker-chosen state identifiers from every prior
            process() call, to be merged at end-of-input.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        transaction_id: Hex-encoded VGI transaction id when inside a transaction,
            ``None`` otherwise.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    state_ids: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]
    attach_opaque_data: bytes | None = None
    transaction_id: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingCombineResponse(ArrowSerializableDataclass):
    """Response from table_buffering_combine — opaque finalize partition keys.

    Attributes:
        finalize_state_ids: Opaque worker-chosen identifiers, one per finalize
            partition; each opens a finalize stream via [`InitRequest`][].
    """

    finalize_state_ids: Annotated[list[bytes], ArrowType(pa.list_(pa.binary()))]


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingDestructorRequest(ArrowSerializableDataclass):
    """Request for table_buffering_destructor — best-effort cleanup.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        transaction_id: Hex-encoded VGI transaction id when inside a transaction,
            ``None`` otherwise.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    attach_opaque_data: bytes | None = None
    transaction_id: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class TableBufferingDestructorResponse(ArrowSerializableDataclass):
    """Response from table_buffering_destructor — empty ack."""

    pass


# ---------------------------------------------------------------------------
# Aggregate Window Function RPC Types
# ---------------------------------------------------------------------------
# Optional windowed-aggregate protocol: ``aggregate_window_init`` ships the
# partition once, ``aggregate_window`` evaluates one output row at a time
# (per-call flushing — DuckDB's window callback API has no per-Evaluate hook),
# ``aggregate_window_destructor`` evicts the partition from storage.


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowInitRequest(ArrowSerializableDataclass):
    """Request for aggregate_window_init — ship a partition to the worker.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        partition_id: Identifier of the window partition this call addresses.
        row_count: Total number of rows in the partition.
        partition_batch: The partition's input `RecordBatch` (all input columns, all
            rows), as full IPC stream bytes.
        output_schema: Serialized Arrow schema of the rows the function produces.
        filter_mask: Boolean mask from an optional ``FILTER (WHERE ...)`` clause,
            packed-bit, length equals ``row_count``.
        frame_stats: DuckDB's per-partition frame statistics, as 4× int64
            ``((begin_delta, end_delta), (begin_delta, end_delta))``.
        all_valid: Per-input-column validity flag (1 byte per column; True if no
            nulls in the column).
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    partition_id: int
    row_count: int
    partition_batch: bytes  # Full IPC stream bytes (partition's input columns)
    output_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    filter_mask: bytes  # Packed-bit bool array, length == row_count
    frame_stats: bytes  # 4× int64: ((begin_delta,end_delta),(begin_delta,end_delta))
    all_valid: bytes  # 1 byte per input column
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowInitResponse(ArrowSerializableDataclass):
    """Response from aggregate_window_init — empty ack."""

    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowRequest(ArrowSerializableDataclass):
    """Request for aggregate_window — compute the aggregate for one output row.

    ``frame_starts`` and ``frame_ends`` are parallel arrays of length 1–3
    (one entry per subframe; 3 only for EXCLUDE TIES / EXCLUDE GROUP).

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        partition_id: Identifier of the window partition this call addresses.
        rid: Which output row this call fills, as DuckDB's per-row window callback
            reports it: the row's index within the current output chunk
            (``0 <= rid < STANDARD_VECTOR_SIZE``), NOT its row in the partition.
            The frames below are partition-relative; use them to find the rows.
        frame_starts: Subframe start offsets (inclusive) within the partition, one
            per subframe.
        frame_ends: Subframe end offsets (exclusive) within the partition, parallel
            to ``frame_starts``.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    partition_id: int
    rid: int
    frame_starts: list[int]
    frame_ends: list[int]
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowResponse(ArrowSerializableDataclass):
    """Response from aggregate_window — one row `RecordBatch` with the scalar result.

    Attributes:
        result_batch: The Arrow ``RecordBatch`` the call produced (one row, output
            schema), as full IPC stream bytes.
    """

    result_batch: bytes  # Full IPC stream bytes (one row, output schema)


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowDestructorRequest(ArrowSerializableDataclass):
    """Request for aggregate_window_destructor — evict a partition from storage.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        partition_id: Identifier of the window partition to evict from storage.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    partition_id: int
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowDestructorResponse(ArrowSerializableDataclass):
    """Response from aggregate_window_destructor — empty ack."""

    pass


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowBatchRequest(ArrowSerializableDataclass):
    """Request for aggregate_window_batch — compute ``count`` output rows in one RPC.

    ``frames_per_row[i]`` gives the subframe cardinality for output row ``i``
    (1 normally, 2–3 for EXCLUDE TIES / EXCLUDE GROUP). ``frame_starts`` and
    ``frame_ends`` are flat arrays of length ``sum(frames_per_row)``.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        partition_id: Identifier of the window partition this call addresses.
        row_idx: Index of the first output row (within the partition) this batch
            computes.
        count: Number of output rows to compute in this batched RPC.
        frames_per_row: Subframe cardinality for each output row (1 normally, 2–3
            for EXCLUDE TIES / EXCLUDE GROUP).
        frame_starts: Flat subframe start offsets (inclusive), length
            ``sum(frames_per_row)``.
        frame_ends: Flat subframe end offsets (exclusive), parallel to
            ``frame_starts``.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    partition_id: int
    row_idx: int
    count: int
    frames_per_row: list[int]
    frame_starts: list[int]
    frame_ends: list[int]
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateWindowBatchResponse(ArrowSerializableDataclass):
    """Response from aggregate_window_batch — count-row `RecordBatch`.

    Attributes:
        result_batch: The Arrow ``RecordBatch`` the call produced (``count`` rows,
            output schema), as full IPC stream bytes.
    """

    result_batch: bytes  # Full IPC stream bytes (count rows, output schema)


# ---------------------------------------------------------------------------
# Aggregate Streaming-Partitioned RPC Types
# ---------------------------------------------------------------------------
# Streaming protocol for partitioned aggregates whose state compresses
# heavily relative to input rows (e.g. portfolio_agg's positions dict vs
# millions of fills). DuckDB streams input chunks to the worker; the worker
# maintains concurrent per-partition state in a hash map keyed by partition
# key, dispatches each row to its partition's state, and emits one snapshot
# per input row. No DuckDB-side partition materialisation. Cumulative
# semantics only (UNBOUNDED PRECEDING -> CURRENT ROW); other frame shapes
# fall back to the non-streaming path.


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingOpenRequest(ArrowSerializableDataclass):
    """Request for aggregate_streaming_open — start a streaming session.

    The worker resolves the function, calls ``streaming_open`` to build the
    cross-partition global state, and returns an ``execution_id`` that
    subsequent chunk/close calls reference.

    ``input_schema`` is the schema of every chunk shipped via
    ``streaming_chunk``. The first ``partition_key_count`` columns are
    partition-key columns (used by the worker to dispatch rows to the right
    per-partition state). The next ``order_key_count`` columns are
    order-key columns (informational; the worker may verify monotonicity).
    Remaining columns are the function's value arguments, in declaration
    order.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        arguments: The bound function [`Arguments`][].
        input_schema: Serialized Arrow schema of every chunk shipped via
            ``streaming_chunk``.
        partition_key_count: Number of leading ``input_schema`` columns that are
            partition-key columns (used to dispatch rows to per-partition state).
        order_key_count: Number of columns after the partition keys that are
            order-key columns (informational; the worker may verify monotonicity).
        output_schema: Serialized Arrow schema of the rows the function produces.
        settings: Serialized DuckDB session settings relevant to the function.
        secrets: Serialized resolved secret values the function declared it needs.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    arguments: Annotated[Arguments, ArrowType(pa.binary())]
    input_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    partition_key_count: int
    order_key_count: int
    output_schema: Annotated[pa.Schema, ArrowType(pa.binary())]
    settings: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    secrets: Annotated[pa.RecordBatch | None, ArrowType(pa.binary())] = None
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingOpenResponse(ArrowSerializableDataclass):
    """Response from aggregate_streaming_open — session token.

    Attributes:
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; subsequent chunk/close calls
            reference it.
    """

    execution_id: bytes


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingChunkRequest(ArrowSerializableDataclass):
    """Request for aggregate_streaming_chunk — process one input chunk.

    ``input_batch`` schema must match the ``input_schema`` agreed at
    ``streaming_open``. The worker iterates rows, dispatches to per-partition
    state by the partition-key columns, applies the function's update logic,
    and returns a same-length output array.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; keys worker-owned state.
        input_batch: An input Arrow ``RecordBatch`` for this call, as full IPC
            stream bytes; schema must match the ``input_schema`` agreed at
            ``streaming_open``.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    input_batch: bytes  # Full IPC stream bytes
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingChunkResponse(ArrowSerializableDataclass):
    """Response from aggregate_streaming_chunk — same-length output batch.

    Attributes:
        result_batch: The Arrow ``RecordBatch`` the call produced (one row per input
            row), as full IPC stream bytes.
    """

    result_batch: bytes  # Full IPC stream bytes (one row per input row)


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingCloseRequest(ArrowSerializableDataclass):
    """Request for aggregate_streaming_close — end the session, free state.

    Attributes:
        function_name: Registered name of the VGI function this message targets.
        execution_id: Identifier for one query execution, stable across the
            coordinator and any secondary workers; identifies the session to close.
        attach_opaque_data: Opaque per-attach catalog session token (bytes); ``None``
            outside a catalog context.
        schema_path: Catalog schema that declares the function. A name is unique
            only within a schema, so this is what lets the worker resolve
            (schema, name); ``None`` when the caller names no schema.
    """

    function_name: str
    execution_id: bytes
    attach_opaque_data: bytes | None = None
    schema_path: SchemaPath | None = None


@dataclass(frozen=True, slots=True, kw_only=True)
class AggregateStreamingCloseResponse(ArrowSerializableDataclass):
    """Response from aggregate_streaming_close — empty ack."""

    pass


# ---------------------------------------------------------------------------
# VGI Protocol
# ---------------------------------------------------------------------------


class VgiProtocol(Protocol):
    """VGI wire protocol definition for vgi_rpc.

    Method families: ``bind()`` / ``init()`` (scalar/table function invocation),
    ``aggregate_*`` (aggregate RPC methods, all unary), and ``catalog_*`` (~35
    typed catalog interface methods).

    ``vgi_rpc.RpcServer(VgiProtocol, worker)`` handles serialization,
    dispatching, error propagation, and stream lifecycle.

    Application protocol surface version
    ------------------------------------
    ``protocol_version`` is the canonical semver (MAJOR.MINOR.PATCH) of the
    method-and-schema contract this Protocol declares. The vgi-rpc framework
    enforces an exact major+minor match (patch ignored) on every dispatched
    request: when a client sends a mismatched version, the server raises
    ``ProtocolVersionError`` at the dispatch boundary with a directional
    "upgrade the client" / "upgrade the worker" message.

    Bump rules:

    - **Major** — a new routing namespace and migration boundary.
    - **Minor** — a coordinated wire-contract revision, including additive or
      breaking method and schema changes. Exact major/minor matching protects
      incompatible consumers; clients and workers must be upgraded together.
    - **Patch** — fixes that do not change the wire contract.

    Never publish different wire contracts under the same major/minor pair.
    A minor revision retains the protocol route; separate deployment URLs are
    needed to serve incompatible minor revisions during migration.

    Cross-language consumers (Rust / Go workers) read ``vgi/protocol_version.txt``
    (generated, committed). The C++ DuckDB extension reads
    ``VGI_PROTOCOL_VERSION`` from ``vgi/src/generated/vgi_protocol_version.hpp``
    (also generated; sibling of ``vgi_protocol_constants.hpp`` but produced by
    a dedicated generator so this version doesn't pollute the byte-key constants).

    Attributes:
        protocol_name: Wire name used as the ``vgi_rpc.protocol`` routing key
            and as the ``{protocol}`` HTTP path segment. Carries the major
            version, so an incompatible major is a different name and therefore
            a 404 rather than a confusing dispatch.
        protocol_version: The VGI protocol version integer, declared as the
            canonical semver (MAJOR.MINOR.PATCH) of the method-and-schema contract.
    """

    # The wire name carries the major version, so an incompatible major is a
    # *different* protocol and therefore a 404 -- an answer every proxy, WAF and
    # load balancer understands without an Arrow parser, and one that lets
    # ``vgi.v2`` and ``vgi.v3`` be served side by side while clients
    # migrate. That matters here specifically: the DuckDB extension ships to
    # users and cannot be flag-dayed.
    #
    # Declared rather than derived. Without it the name defaults to the class
    # name, which left the six implementations disagreeing four ways -- Python
    # ``VgiProtocol``, Java and C# ``VgiService``, Go the framework default
    # ``Service``, TypeScript ``vgi`` -- so no client could address them all.
    protocol_name: ClassVar[str] = "vgi.v3"
    protocol_version: ClassVar[str] = "3.4.0"

    def bind(self, request: BindRequest) -> BindResponse:
        """Resolve output schema and validate arguments."""
        ...

    def table_function_projection(self, request: TableFunctionProjectionRequest) -> TableFunctionProjectionResponse:
        """Accept optional scalar outputs before optimizer rewrite, or decline normally."""
        ...

    def init(self, request: InitRequest) -> Stream[ProcessState, GlobalInitResponse]:
        """Initialize a function execution and return a processing stream."""
        ...

    def table_function_plan(self, request: TableFunctionPlanRequest) -> PlanResponse:
        """Plan a table-function scan into named, independently redeemable splits.

        Runs once with the pushdown filters; each returned split is then redeemed
        by ``init()`` from any process or host. Workers that do not opt in via
        ``supports_splits`` inherit a framework default.
        """
        ...

    def table_function_cardinality(self, request: TableFunctionCardinalityRequest) -> TableCardinality:
        """Estimate the cardinality of a table function's output."""
        ...

    def table_function_statistics(self, request: TableFunctionStatisticsRequest) -> bytes | None:
        """Return per-column statistics for a table function's output.

        Returns IPC bytes of a `RecordBatch` with sparse-union min/max columns
        (same shape as `catalog_table_column_statistics_get`), or None if no
        statistics are available.
        """
        ...

    def table_function_dynamic_to_string(
        self, request: TableFunctionDynamicToStringRequest
    ) -> TableFunctionDynamicToStringResponse:
        """Return user-defined diagnostics for EXPLAIN ANALYZE Extra Info.

        Fired once per parallel scan thread at end-of-stream. The function
        class is responsible for persisting any diagnostics it wants to
        report and retrieving them by ``global_execution_id`` here.

        Best-effort: must not raise. The dispatcher catches exceptions and
        returns an empty response so EXPLAIN ANALYZE never breaks the query.
        """
        ...

    # ========== Aggregate Function Methods (all unary) ==========

    def aggregate_bind(self, request: AggregateBindRequest) -> AggregateBindResponse:
        """Bind an aggregate function, return output schema and execution_id."""
        ...

    def aggregate_update(self, request: AggregateUpdateRequest) -> AggregateUpdateResponse:
        """Accumulate rows from a `DataChunk` into per-group state."""
        ...

    def aggregate_combine(self, request: AggregateCombineRequest) -> AggregateCombineResponse:
        """Merge source states into target states."""
        ...

    def aggregate_finalize(self, request: AggregateFinalizeRequest) -> AggregateFinalizeResponse:
        """Produce results for a chunk of group_ids."""
        ...

    def aggregate_destructor(self, request: AggregateDestructorRequest) -> AggregateDestructorResponse:
        """Best-effort cleanup of aggregate states. Must not raise."""
        ...

    # ========== Table Sink+Source Function Methods ==========

    def table_buffering_process(
        self,
        request: TableBufferingProcessRequest,
    ) -> TableBufferingProcessResponse:
        """Sink one input batch; return the worker-chosen state_id."""
        ...

    def table_buffering_combine(
        self,
        request: TableBufferingCombineRequest,
    ) -> TableBufferingCombineResponse:
        """Once-per-query end-of-input signal. Returns finalize_state_ids."""
        ...

    def table_buffering_destructor(
        self,
        request: TableBufferingDestructorRequest,
    ) -> TableBufferingDestructorResponse:
        """Best-effort end-of-query cleanup. Must not raise."""
        ...

    # ========== Aggregate Window Function Methods (optional, all unary) ==========

    def aggregate_window_init(self, request: AggregateWindowInitRequest) -> AggregateWindowInitResponse:
        """Ship a partition to the worker for windowed aggregation."""
        ...

    def aggregate_window(self, request: AggregateWindowRequest) -> AggregateWindowResponse:
        """Compute an aggregate value for one output row of the window."""
        ...

    def aggregate_window_destructor(
        self, request: AggregateWindowDestructorRequest
    ) -> AggregateWindowDestructorResponse:
        """Evict a cached partition from storage."""
        ...

    def aggregate_window_batch(self, request: AggregateWindowBatchRequest) -> AggregateWindowBatchResponse:
        """Compute ``count`` window output rows in one batched RPC."""
        ...

    # ========== Aggregate Streaming-Partitioned Methods (optional, all unary) ==========

    def aggregate_streaming_open(self, request: AggregateStreamingOpenRequest) -> AggregateStreamingOpenResponse:
        """Start a streaming-partitioned aggregate session."""
        ...

    def aggregate_streaming_chunk(self, request: AggregateStreamingChunkRequest) -> AggregateStreamingChunkResponse:
        """Process one input chunk; returns one output row per input row."""
        ...

    def aggregate_streaming_close(self, request: AggregateStreamingCloseRequest) -> AggregateStreamingCloseResponse:
        """End the streaming session, free per-session state."""
        ...

    # ========== Catalog - Discovery ==========

    def catalog_catalogs(self) -> CatalogsResponse:
        """List available catalog names."""
        ...

    # ========== Catalog - Lifecycle ==========

    def catalog_attach(self, request: CatalogAttachRequest) -> CatalogAttachResult:
        """Attach to a catalog with options."""
        ...

    def catalog_detach(self, attach_opaque_data: bytes) -> None:
        """Detach from a catalog."""
        ...

    def catalog_create(self, request: CatalogCreateRequest) -> None:
        """Create a new catalog."""
        ...

    def catalog_drop(self, name: str) -> None:
        """Drop a catalog."""
        ...

    def catalog_version(
        self, attach_opaque_data: bytes, transaction_opaque_data: bytes | None = None
    ) -> CatalogVersionResponse:
        """Get the current catalog version."""
        ...

    # ========== Catalog - Transactions ==========

    def catalog_transaction_begin(self, attach_opaque_data: bytes) -> TransactionBeginResponse:
        """Begin a new transaction."""
        ...

    def catalog_transaction_commit(self, attach_opaque_data: bytes, transaction_opaque_data: bytes) -> None:
        """Commit a transaction."""
        ...

    def catalog_transaction_rollback(self, attach_opaque_data: bytes, transaction_opaque_data: bytes) -> None:
        """Rollback a transaction."""
        ...

    def catalog_query_prepare(self, request: CatalogQueryPrepareRequest) -> CatalogQueryPrepareResult:
        """Authorize and describe the negotiated query or statement without executing it."""
        ...

    def catalog_query_release(
        self, attach_opaque_data: bytes, prepared_query_token: bytes, transaction_opaque_data: bytes | None = None
    ) -> None:
        """Idempotently release an owned preparation; existing executions retain their lifetime."""
        ...

    # ========== Catalog - Schemas ==========

    def catalog_schemas(
        self, attach_opaque_data: bytes, transaction_opaque_data: bytes | None = None
    ) -> SchemasResponse:
        """List schemas in the catalog."""
        ...

    def catalog_schema_get(
        self, attach_opaque_data: bytes, path: SchemaPath, transaction_opaque_data: bytes | None = None
    ) -> SchemasResponse:
        """Get information about a schema. Returns 0 or 1 items."""
        ...

    def catalog_schema_create(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        on_conflict: OnConflict = OnConflict.ERROR,
        comment: str | None = None,
        tags: dict[str, str] | None = None,
        transaction_opaque_data: bytes | None = None,
        options: bytes | None = None,
    ) -> None:
        """Create a new schema."""
        ...

    def catalog_schema_option_definitions(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        transaction_opaque_data: bytes | None = None,
    ) -> OptionDefinitions:
        """Discover literal option definitions for an existing or proposed schema."""
        ...

    def catalog_schema_alter_metadata(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        changes: bytes,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Atomically apply a CatalogMetadataChanges patch under the selected DDL profile."""
        ...

    def catalog_schema_alter_options(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        changes: bytes,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Atomically SET/RESET schema options under the selected capability."""
        ...

    def catalog_dependencies(
        self, attach_opaque_data: bytes, transaction_opaque_data: bytes | None = None
    ) -> DependencySnapshot:
        """Read a complete dependency graph under vgi.catalog.dependencies.read.v1."""
        ...

    def catalog_schema_drop(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        ignore_not_found: bool = False,
        cascade: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop a schema."""
        ...

    def catalog_schema_contents_tables(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        transaction_opaque_data: bytes | None = None,
    ) -> TablesResponse:
        """List tables in a schema."""
        ...

    def catalog_schema_contents_views(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        transaction_opaque_data: bytes | None = None,
    ) -> ViewsResponse:
        """List views in a schema."""
        ...

    def catalog_schema_contents_functions(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        type: SchemaObjectType,
        transaction_opaque_data: bytes | None = None,
    ) -> FunctionsResponse:
        """List functions in a schema (scalar or table)."""
        ...

    def catalog_contents(self, attach_opaque_data: bytes, if_none_match: str | None = None) -> CatalogContentsResponse:
        """Return every schema and all of its contents in one result.

        Only called when the attach result sets ``supports_catalog_contents``.
        Replaces ``catalog_schemas`` plus every ``catalog_schema_contents_*`` call
        for a client that wants the whole catalog. Takes no transaction: the
        client caches the answer catalog-wide, so it is the committed catalog
        at ``catalog_version``.

        ``if_none_match`` is the ``etag`` of a snapshot the client holds. When it
        equals the current etag the response is ``not_modified`` with no
        schemas. A worker that returns ``etag = None`` ignores it.
        """
        ...

    def catalog_copy_from_formats(
        self,
        attach_opaque_data: bytes,
        transaction_opaque_data: bytes | None = None,
    ) -> CopyFromFormatsResponse:
        """List custom ``COPY ... FROM`` formats advertised by this catalog.

        Catalog-level (not schema-scoped). Returns an empty list for catalogs with
        no custom formats. Additive: workers that don't implement this method
        return ``MethodNotImplementedError``, which the VGI extension treats as
        "this catalog advertises no COPY formats" and continues the ATTACH normally.
        """
        ...

    # ========== Catalog - Tables ==========

    def catalog_table_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        at_unit: str | None = None,
        at_value: str | None = None,
        transaction_opaque_data: bytes | None = None,
    ) -> TablesResponse:
        """Get information about a table. Returns 0 or 1 items."""
        ...

    def catalog_table_create(self, request: TableCreateRequest) -> TableCreateResponse:
        """Create a new table.

        Protocol 3.3: the reply says whether this call created the table
        (``created = false`` when ``IF NOT EXISTS`` found an existing one), so
        ``CREATE TABLE IF NOT EXISTS ... AS SELECT`` does not append into it.
        """
        ...

    def catalog_table_constraints_apply(self, request: ConstraintsApplyRequest) -> ConstraintSnapshot:
        """Atomically apply canonical changes at the expected table revision."""
        ...

    def catalog_table_option_definitions(
        self,
        attach_opaque_data: bytes,
        schema_path: list[str],
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> OptionDefinitions:
        """Discover provider table-option definitions under the read profile."""
        ...

    def catalog_table_alter_options(
        self,
        attach_opaque_data: bytes,
        schema_path: list[str],
        name: str,
        changes: bytes,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Apply an IPC OptionChanges record atomically."""
        ...

    def catalog_table_alter_layout(
        self,
        attach_opaque_data: bytes,
        schema_path: list[str],
        name: str,
        changes: bytes,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Apply an IPC TableLayoutChange under its explicit existing-data mode."""
        ...

    def catalog_table_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        ignore_not_found: bool = False,
        cascade: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop a table."""
        ...

    def catalog_table_scan_branches_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        at_unit: str | None = None,
        at_value: str | None = None,
        transaction_opaque_data: bytes | None = None,
        pushdown_filters: bytes | None = None,
    ) -> bytes:
        """Get the list of scan branches for a multi-branch table. Returns `ScanBranchesResult` as IPC bytes.

        Protocol 3.2: ``pushdown_filters`` carries the query's predicates on the
        table (an Arrow IPC stream holding one VGI Filter Encoding v2 snapshot
        batch; column indexes refer to ``TableInfo.columns``) when the table
        declares ``scan_planning = "filtered"``. Every predicate is advisory.
        ``None`` means none were collected. See ``docs/protocol/scan-planning.md``.

        Protocol 3.3: this is the only scan-discovery method; the single-function
        ``catalog_table_scan_function_get`` was removed. Every worker must answer
        it (a single-source table returns one branch). A worker answering
        ``MethodNotImplemented`` is a protocol error, not a fallback.

        Multi-branch tables compose a logical scan from N physical sources
        (canonical case: Kafka hot tier + Iceberg cold tier). The extension's
        optimizer rewrite stitches the branches together via
        ``LogicalSetOperation(UNION_ALL, ...)``, one arm per branch.
        """
        ...

    def catalog_table_column_statistics_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> bytes | None:
        """Get column statistics for a table.

        Returns IPC bytes of a `RecordBatch` with sparse-union min/max columns,
        or None if statistics are not available.
        """
        ...

    def catalog_table_insert_function_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
        writable_branch_function_name: str | None = None,
    ) -> bytes:
        """Get the insert function for a table. Returns `WriteFunctionResult` as IPC bytes.

        ``writable_branch_function_name`` is set by the C++ extension when the
        table is multi-branch and a branch declared ``writable=True``: the value
        is the writable arm's ``ScanBranch.function_name``. The worker uses it
        to disambiguate which physical arm to dispatch the INSERT to without
        re-resolving the writable arm internally. For single-branch tables (the
        common case) this is None and the worker dispatches as today.
        """
        ...

    def catalog_table_update_function_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> bytes:
        """Get the update function for a table. Returns `WriteFunctionResult` as IPC bytes."""
        ...

    def catalog_table_delete_function_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> bytes:
        """Get the delete function for a table. Returns `WriteFunctionResult` as IPC bytes."""
        ...

    def catalog_table_comment_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        comment: str | None = None,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Set or clear the comment on a table."""
        ...

    def catalog_table_column_comment_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        comment: str | None = None,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Set or clear the comment on a table column."""
        ...

    def catalog_table_rename(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        new_name: str,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Rename a table."""
        ...

    def catalog_table_column_add(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        column_definition: bytes,
        ignore_not_found: bool = False,
        if_column_not_exists: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Add a new column to a table."""
        ...

    def catalog_table_column_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        ignore_not_found: bool = False,
        if_column_exists: bool = False,
        cascade: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop a column from a table."""
        ...

    def catalog_table_column_rename(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        new_column_name: str,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Rename a column."""
        ...

    def catalog_table_column_default_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        expression: bytes,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Set a column default using one canonical SqlExpression IPC record."""
        ...

    def catalog_table_column_default_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Remove the default value from a column."""
        ...

    def catalog_table_column_type_change(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        column_definition: bytes,
        expression: bytes | None = None,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Change a column type, optionally using canonical SqlExpression IPC."""
        ...

    def catalog_table_not_null_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Remove NOT NULL constraint from a column."""
        ...

    def catalog_table_not_null_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Add NOT NULL constraint to a column."""
        ...

    # ========== Catalog - Views ==========

    def catalog_view_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> ViewsResponse:
        """Get information about a view. Returns 0 or 1 items."""
        ...

    def catalog_view_create(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        definition: str,
        on_conflict: OnConflict,
        transaction_opaque_data: bytes | None = None,
        aliases: list[str] | None = None,
        security: str = "regular",
        comment: str | None = None,
        tags: dict[str, str] | None = None,
        column_comments: dict[str, str] | None = None,
    ) -> None:
        """Create a new view."""
        ...

    def catalog_view_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        ignore_not_found: bool = False,
        cascade: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop a view."""
        ...

    def catalog_view_rename(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        new_name: str,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Rename a view."""
        ...

    def catalog_view_comment_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        comment: str | None = None,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Set or clear the comment on a view."""
        ...

    def catalog_view_column_comment_set(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        column_path: list[str],
        comment: str | None = None,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Set or clear a view output comment; column_path has one raw component."""
        ...

    # ========== Catalog - Macros ===========

    def catalog_macro_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> MacrosResponse:
        """Get information about a macro. Returns 0 or 1 items."""
        ...

    def catalog_macro_create(self, request: MacroCreateRequest) -> None:
        """Create a new macro."""
        ...

    def catalog_macro_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        ignore_not_found: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop a macro."""
        ...

    def catalog_schema_contents_macros(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        type: SchemaObjectType,
        transaction_opaque_data: bytes | None = None,
    ) -> MacrosResponse:
        """List macros in a schema (scalar or table)."""
        ...

    # ========== Catalog - Indexes ==========

    def catalog_index_get(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        transaction_opaque_data: bytes | None = None,
    ) -> IndexesResponse:
        """Get information about an index. Returns 0 or 1 items."""
        ...

    def catalog_index_option_definitions(
        self,
        attach_opaque_data: bytes,
        table: bytes,
        algorithm: str,
        transaction_opaque_data: bytes | None = None,
    ) -> OptionDefinitions:
        """Discover typed option definitions for an exact table and algorithm."""
        ...

    def catalog_index_create(self, request: IndexCreateRequest) -> None:
        """Create a new index."""
        ...

    def catalog_index_drop(
        self,
        attach_opaque_data: bytes,
        schema_path: SchemaPath,
        name: str,
        ignore_not_found: bool = False,
        cascade: bool = False,
        transaction_opaque_data: bytes | None = None,
    ) -> None:
        """Drop an index."""
        ...

    def catalog_schema_contents_indexes(
        self,
        attach_opaque_data: bytes,
        path: SchemaPath,
        transaction_opaque_data: bytes | None = None,
    ) -> IndexesResponse:
        """List indexes in a schema."""
        ...
