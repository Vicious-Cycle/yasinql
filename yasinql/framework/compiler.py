from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime
import re
from types import UnionType
from typing import Any, Callable, Generic, TypeVar, Union, get_args, get_origin

import msgspec

from yasinql.exceptions import SchemaError
from yasinql.framework.model import BaseModel, Index

T = TypeVar("T", bound=BaseModel)

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")


def _unwrap_optional(tp: Any) -> Any:
    origin = get_origin(tp)
    if origin is Union or origin is UnionType:
        non_none = [a for a in get_args(tp) if a is not type(None)]
        if len(non_none) == 1:
            return non_none[0]
    return tp


def _build_converters(tp: Any) -> tuple[Callable[[Any], Any] | None, Callable[[Any], Any] | None]:
    base = _unwrap_optional(tp)
    origin = get_origin(base) or base
    if origin is bool:
        return (
            lambda v: None if v is None else int(v),
            lambda v: None if v is None else bool(v),
        )
    if origin is datetime:
        return (
            lambda v: None if v is None else v.isoformat(),
            lambda v: datetime.fromisoformat(v) if isinstance(v, str) else v,
        )
    if origin is date:
        return (
            lambda v: None if v is None else v.isoformat(),
            lambda v: date.fromisoformat(v) if isinstance(v, str) else v,
        )
    if origin in (dict, list):
        return (
            lambda v: None if v is None else msgspec.json.encode(v).decode("utf-8"),
            lambda v: msgspec.json.decode(v) if isinstance(v, (str, bytes)) else v,
        )
    return None, None


def validate_identifier(name: str, kind: str = "identifier") -> str:
    if not name or not _IDENT_RE.match(name):
        raise SchemaError(
            f"Invalid SQL {kind} {name!r}: must match ^[A-Za-z_][A-Za-z0-9_]*$."
        )
    return name


def _python_type_to_sqlite(tp: Any) -> tuple[str, bool]:
    """Map a Python annotation to (SQLITE_TYPE, is_nullable)."""
    origin = get_origin(tp)
    nullable = False
    base = tp

    if origin is Union or origin is UnionType:
        args = [a for a in get_args(tp) if a is not type(None)]
        nullable = len(args) < len(get_args(tp))
        if len(args) != 1:
            return ("TEXT", nullable)
        base = args[0]

    if base is bool or base is int:
        return ("INTEGER", nullable)
    if base is float:
        return ("REAL", nullable)
    if base is bytes:
        return ("BLOB", nullable)
    return ("TEXT", nullable)


@dataclass(frozen=True, slots=True)
class CompiledModel(Generic[T]):
    model_cls: type[T]
    table: str
    pk: str
    shard_key: str
    columns: tuple[str, ...]
    shard_key_idx: int
    create_table_sql: str
    create_index_sqls: tuple[str, ...]
    insert_sql: str
    upsert_sql: str
    select_by_pk_sql: str
    delete_by_pk_sql: str
    select_cols_sql: str
    serializers: tuple[Callable[[Any], Any] | None, ...] = ()
    deserializers: tuple[Callable[[Any], Any] | None, ...] = ()

    def extract_params(self, item: T) -> tuple[Any, ...]:
        if not self.serializers:
            return tuple(getattr(item, col) for col in self.columns)
        return tuple(
            ser(getattr(item, col)) if ser is not None else getattr(item, col)
            for col, ser in zip(self.columns, self.serializers)
        )

    def shard_key_of(self, item: T) -> Any:
        return getattr(item, self.shard_key)

    def hydrate(self, row: tuple[Any, ...]) -> T:
        if not self.deserializers:
            return self.model_cls(*row)
        return self.model_cls(
            *(
                des(val) if des is not None else val
                for val, des in zip(row, self.deserializers)
            )
        )


class QueryCompiler:
    """Compiles all DDL and CRUD SQL statements once at startup (zero runtime reflection)."""

    @staticmethod
    def compile(model_cls: type[T], *, num_shards: int) -> CompiledModel[T]:
        if not issubclass(model_cls, BaseModel):
            raise SchemaError(f"{model_cls!r} must inherit from BaseModel.")

        table = validate_identifier(model_cls.__table__, "table name")
        pk = validate_identifier(model_cls.__pk__, "primary key")

        struct_fields = msgspec.structs.fields(model_cls)
        if not struct_fields:
            raise SchemaError(f"Model {model_cls.__name__} has no fields.")

        columns = tuple(validate_identifier(f.name, "column name") for f in struct_fields)
        if pk not in columns:
            raise SchemaError(
                f"Primary key {pk!r} not found in {model_cls.__name__} fields {columns}."
            )

        shard_key = model_cls.__shard_key__
        if num_shards > 1:
            if not shard_key:
                raise SchemaError(
                    f"Model {model_cls.__name__} must define __shard_key__ when num_shards > 1."
                )
            validate_identifier(shard_key, "shard_key")
            if shard_key not in columns:
                raise SchemaError(
                    f"Shard key {shard_key!r} not found in {model_cls.__name__} fields."
                )
        elif not shard_key:
            shard_key = pk
        else:
            validate_identifier(shard_key, "shard_key")
            if shard_key not in columns:
                raise SchemaError(
                    f"Shard key {shard_key!r} not found in {model_cls.__name__} fields."
                )

        col_defs: list[str] = []
        sers: list[Callable[[Any], Any] | None] = []
        dess: list[Callable[[Any], Any] | None] = []
        for f in struct_fields:
            sql_type, nullable = _python_type_to_sqlite(f.type)
            ser, des = _build_converters(f.type)
            sers.append(ser)
            dess.append(des)
            parts = [f'"{f.name}"', sql_type]
            if f.name == pk:
                parts.append("PRIMARY KEY")
            elif not nullable:
                parts.append("NOT NULL")
            col_defs.append(" ".join(parts))

        create_table_sql = (
            f'CREATE TABLE IF NOT EXISTS "{table}" ({", ".join(col_defs)})'
        )

        index_sqls: list[str] = []
        for idx in model_cls.__indexes__:
            if not isinstance(idx, Index):
                raise SchemaError(f"Invalid index entry {idx!r} on {model_cls.__name__}.")
            idx_name = validate_identifier(idx.name, "index name")
            if not idx.columns:
                raise SchemaError(f"Index {idx_name!r} must have at least one column.")
            idx_cols = []
            for c in idx.columns:
                validate_identifier(c, "index column")
                if c not in columns:
                    raise SchemaError(
                        f"Index {idx_name!r} references unknown column {c!r}."
                    )
                idx_cols.append(f'"{c}"')
            uniq = "UNIQUE " if idx.unique else ""
            index_sqls.append(
                f'CREATE {uniq}INDEX IF NOT EXISTS "{idx_name}" '
                f'ON "{table}" ({", ".join(idx_cols)})'
            )

        quoted_cols = ", ".join(f'"{c}"' for c in columns)
        placeholders = ", ".join("?" for _ in columns)
        non_pk_cols = [c for c in columns if c != pk]
        if non_pk_cols:
            updates = ", ".join(f'"{c}" = excluded."{c}"' for c in non_pk_cols)
            upsert_sql = (
                f'INSERT INTO "{table}" ({quoted_cols}) VALUES ({placeholders}) '
                f'ON CONFLICT("{pk}") DO UPDATE SET {updates}'
            )
        else:
            upsert_sql = (
                f'INSERT INTO "{table}" ({quoted_cols}) VALUES ({placeholders}) '
                f'ON CONFLICT("{pk}") DO NOTHING'
            )

        return CompiledModel(
            model_cls=model_cls,
            table=table,
            pk=pk,
            shard_key=shard_key,
            columns=columns,
            shard_key_idx=columns.index(shard_key),
            create_table_sql=create_table_sql,
            create_index_sqls=tuple(index_sqls),
            insert_sql=f'INSERT INTO "{table}" ({quoted_cols}) VALUES ({placeholders})',
            upsert_sql=upsert_sql,
            select_by_pk_sql=f'SELECT {quoted_cols} FROM "{table}" WHERE "{pk}" = ?',
            delete_by_pk_sql=f'DELETE FROM "{table}" WHERE "{pk}" = ?',
            select_cols_sql=quoted_cols,
            serializers=tuple(sers) if any(sers) else (),
            deserializers=tuple(dess) if any(dess) else (),
        )
