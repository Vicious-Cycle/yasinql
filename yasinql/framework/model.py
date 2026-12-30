from dataclasses import dataclass
from typing import Any, ClassVar
import msgspec

from yasinql.framework.expr import Column

_StructMeta = type(msgspec.Struct)


class BaseModelMeta(_StructMeta):  # type: ignore[misc,valid-type]
    """Metaclass that exposes typed Column descriptors on class access (e.g. `User.score`).

    Instance attribute access (`user.score`) bypasses this metaclass completely and
    keeps native C-speed `msgspec.Struct` slot lookup.
    """

    def __new__(
        mcls,
        name: str,
        bases: tuple[type[Any], ...],
        namespace: dict[str, Any],
        **kwargs: Any,
    ) -> Any:
        cls = super().__new__(mcls, name, bases, namespace, **kwargs)
        field_names = getattr(cls, "__struct_fields__", ())
        cols = {fname: Column(name=fname, model_cls=cls) for fname in field_names}
        super().__setattr__(cls, "_yql_columns", cols)
        return cls

    def __getattribute__(cls, name: str) -> Any:
        if not name.startswith("_"):
            cls_dict = super().__getattribute__("__dict__")
            cols = cls_dict.get("_yql_columns")
            if cols is not None:
                c = cols.get(name)
                if c is not None:
                    return c
        return super().__getattribute__(name)


@dataclass(frozen=True, slots=True)
class Index:
    name: str
    columns: tuple[str, ...]
    unique: bool = False


class BaseModel(msgspec.Struct, metaclass=BaseModelMeta):
    """Base model backed by C-accelerated msgspec.Struct.

    Metadata attributes MUST remain ClassVar so msgspec does not treat them
    as database columns.
    """

    __table__: ClassVar[str] = ""
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = ""
    __indexes__: ClassVar[tuple[Index, ...]] = ()
