from dataclasses import dataclass
from typing import ClassVar
import msgspec


@dataclass(frozen=True, slots=True)
class Index:
    name: str
    columns: tuple[str, ...]
    unique: bool = False


class BaseModel(msgspec.Struct):
    """Base model backed by C-accelerated msgspec.Struct.

    Metadata attributes MUST remain ClassVar so msgspec does not treat them
    as database columns.
    """

    __table__: ClassVar[str] = ""
    __pk__: ClassVar[str] = "id"
    __shard_key__: ClassVar[str] = ""
    __indexes__: ClassVar[tuple[Index, ...]] = ()
