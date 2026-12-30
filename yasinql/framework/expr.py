from __future__ import annotations

from dataclasses import dataclass
import re
from typing import Any, Callable, Mapping, Sequence

from yasinql.exceptions import SchemaError

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*\Z")


def _quote_col(name: str) -> str:
    if not name or not _IDENT_RE.match(name):
        raise SchemaError(
            f"Invalid SQL column name {name!r}: must match ^[A-Za-z_][A-Za-z0-9_]*$."
        )
    return f'"{name}"'


@dataclass(frozen=True, slots=True)
class OrderBy:
    """Typed ORDER BY clause generated from `Column.asc()` / `Column.desc()`."""

    column: str
    desc: bool = False

    def to_sql(self) -> str:
        direction = "DESC" if self.desc else "ASC"
        return f"{_quote_col(self.column)} {direction}"


@dataclass(frozen=True, slots=True)
class Expr:
    """Parameterized SQL boolean expression with zero runtime ORM overhead.

    Combine expressions using `&` (AND), `|` (OR), and `~` (NOT), or the
    `and_`, `or_`, `not_` helpers.
    """

    sql: str
    params: tuple[Any, ...] = ()
    param_cols: tuple[str | None, ...] = ()
    columns: frozenset[str] = frozenset()

    def _effective_param_cols(self) -> tuple[str | None, ...]:
        if self.param_cols:
            return self.param_cols
        return (None,) * len(self.params)

    def __and__(self, other: Expr) -> Expr:
        if not isinstance(other, Expr):
            return NotImplemented
        return Expr(
            sql=f"({self.sql} AND {other.sql})",
            params=self.params + other.params,
            param_cols=self._effective_param_cols() + other._effective_param_cols(),
            columns=self.columns | other.columns,
        )

    def __or__(self, other: Expr) -> Expr:
        if not isinstance(other, Expr):
            return NotImplemented
        return Expr(
            sql=f"({self.sql} OR {other.sql})",
            params=self.params + other.params,
            param_cols=self._effective_param_cols() + other._effective_param_cols(),
            columns=self.columns | other.columns,
        )

    def __invert__(self) -> Expr:
        return Expr(
            sql=f"(NOT {self.sql})",
            params=self.params,
            param_cols=self._effective_param_cols(),
            columns=self.columns,
        )

    def __bool__(self) -> bool:
        raise TypeError(
            "Boolean value of Expr is not defined. Use '&', '|', '~' (or and_/or_/not_) "
            "instead of Python 'and', 'or', 'not'."
        )

    def to_sql(
        self,
        serializers: Mapping[str, Callable[[Any], Any] | None] | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        """Return `(sql, params)`, applying optional column serializers."""
        if not serializers or not self.params or not self.param_cols:
            return self.sql, self.params
        out: list[Any] = []
        for val, col_name in zip(self.params, self.param_cols):
            ser = serializers.get(col_name) if col_name is not None else None
            out.append(ser(val) if ser is not None else val)
        return self.sql, tuple(out)


@dataclass(frozen=True, slots=True)
class Column:
    """Lightweight column descriptor returned when accessing fields on a BaseModel class.

    Example:
        `User.score > 10` -> `Expr('"score" > ?', (10,))`
    """

    name: str
    model_cls: type[Any] | None = None

    def _binary(self, op: str, value: Any) -> Expr:
        return Expr(
            sql=f"{_quote_col(self.name)} {op} ?",
            params=(value,),
            param_cols=(self.name,),
            columns=frozenset((self.name,)),
        )

    def __eq__(self, other: object) -> Expr:  # type: ignore[override]
        if other is None:
            return self.is_null()
        return self._binary("=", other)

    def __ne__(self, other: object) -> Expr:  # type: ignore[override]
        if other is None:
            return self.is_not_null()
        return self._binary("!=", other)

    def __lt__(self, other: Any) -> Expr:
        return self._binary("<", other)

    def __le__(self, other: Any) -> Expr:
        return self._binary("<=", other)

    def __gt__(self, other: Any) -> Expr:
        return self._binary(">", other)

    def __ge__(self, other: Any) -> Expr:
        return self._binary(">=", other)

    def __bool__(self) -> bool:
        raise TypeError(
            "Boolean value of Column is not defined. Use comparisons like "
            "Model.field == value."
        )

    def is_null(self) -> Expr:
        return Expr(
            sql=f"{_quote_col(self.name)} IS NULL",
            columns=frozenset((self.name,)),
        )

    def is_not_null(self) -> Expr:
        return Expr(
            sql=f"{_quote_col(self.name)} IS NOT NULL",
            columns=frozenset((self.name,)),
        )

    def in_(self, values: Sequence[Any]) -> Expr:
        vals = tuple(values)
        if not vals:
            return Expr(sql="1 = 0", columns=frozenset((self.name,)))
        placeholders = ", ".join("?" for _ in vals)
        return Expr(
            sql=f"{_quote_col(self.name)} IN ({placeholders})",
            params=vals,
            param_cols=(self.name,) * len(vals),
            columns=frozenset((self.name,)),
        )

    def not_in(self, values: Sequence[Any]) -> Expr:
        vals = tuple(values)
        if not vals:
            return Expr(sql="1 = 1", columns=frozenset((self.name,)))
        placeholders = ", ".join("?" for _ in vals)
        return Expr(
            sql=f"{_quote_col(self.name)} NOT IN ({placeholders})",
            params=vals,
            param_cols=(self.name,) * len(vals),
            columns=frozenset((self.name,)),
        )

    def like(self, pattern: str) -> Expr:
        return self._binary("LIKE", pattern)

    def between(self, low: Any, high: Any) -> Expr:
        return Expr(
            sql=f"{_quote_col(self.name)} BETWEEN ? AND ?",
            params=(low, high),
            param_cols=(self.name, self.name),
            columns=frozenset((self.name,)),
        )

    def asc(self) -> OrderBy:
        return OrderBy(column=self.name, desc=False)

    def desc(self) -> OrderBy:
        return OrderBy(column=self.name, desc=True)


def col(name: str) -> Column:
    """Create a standalone Column reference for dynamic expressions."""
    _quote_col(name)
    return Column(name=name)


def and_(*exprs: Expr) -> Expr:
    """Combine one or more expressions with logical AND."""
    if not exprs:
        raise ValueError("and_() requires at least one Expr.")
    for e in exprs:
        if not isinstance(e, Expr):
            raise TypeError(f"Expected Expr, got {type(e).__name__}.")
    if len(exprs) == 1:
        return exprs[0]
    sql = "(" + " AND ".join(e.sql for e in exprs) + ")"
    params: list[Any] = []
    param_cols: list[str | None] = []
    cols: set[str] = set()
    for e in exprs:
        params.extend(e.params)
        param_cols.extend(e._effective_param_cols())
        cols.update(e.columns)
    return Expr(
        sql=sql,
        params=tuple(params),
        param_cols=tuple(param_cols),
        columns=frozenset(cols),
    )


def or_(*exprs: Expr) -> Expr:
    """Combine one or more expressions with logical OR."""
    if not exprs:
        raise ValueError("or_() requires at least one Expr.")
    for e in exprs:
        if not isinstance(e, Expr):
            raise TypeError(f"Expected Expr, got {type(e).__name__}.")
    if len(exprs) == 1:
        return exprs[0]
    sql = "(" + " OR ".join(e.sql for e in exprs) + ")"
    params: list[Any] = []
    param_cols: list[str | None] = []
    cols: set[str] = set()
    for e in exprs:
        params.extend(e.params)
        param_cols.extend(e._effective_param_cols())
        cols.update(e.columns)
    return Expr(
        sql=sql,
        params=tuple(params),
        param_cols=tuple(param_cols),
        columns=frozenset(cols),
    )


def not_(expr: Expr) -> Expr:
    """Negate an expression with logical NOT."""
    if not isinstance(expr, Expr):
        raise TypeError(f"Expected Expr, got {type(expr).__name__}.")
    return ~expr
