"""Parsing and formatting for landed GHCN-Daily files.

A format is a tuple of fields: the record attribute, a parser for the text,
and a renderer for writing it back. ``DelimitedCodec`` and
``FixedWidthCodec`` interpret those definitions, and ``read_batches`` is the
only loop: it numbers lines, records issues, drops duplicate keys, and
yields fixed-size batches. A fixed-width segment with no name is a column we
parse past. Codecs never fail a file; ingest decides what an unusable file
means.
"""

from __future__ import annotations

from collections.abc import Callable, Hashable, Iterable, Iterator
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any, Protocol

from .station_ids import legacy_station_id, normalize_station_id

PARSER_VERSION = 2


@dataclass(frozen=True)
class Observation:
    station_id: str
    date: date
    element: str
    value: int
    mflag: str
    qflag: str
    sflag: str
    obs_time: str


@dataclass(frozen=True)
class Station:
    station_id: str
    latitude: float
    longitude: float
    elevation: float
    state: str
    name: str
    gsn_flag: str
    wmo_id: str


@dataclass(frozen=True)
class InventoryEntry:
    station_id: str
    element: str
    first_year: int
    last_year: int


@dataclass(frozen=True)
class Country:
    code: str
    name: str


@dataclass(frozen=True)
class Issue:
    line_number: int
    rule: str
    detail: str


class ParseError(ValueError):
    def __init__(self, rule: str, detail: str) -> None:
        self.rule = rule
        super().__init__(detail)


class Codec[T](Protocol):
    def deserialize(self, line: str) -> T: ...

    def serialize(self, record: T) -> str: ...


@dataclass(frozen=True)
class Field:
    name: str
    parse: Callable[[str], Any]
    render: Callable[[Any], str]


@dataclass(frozen=True)
class Segment:
    """One fixed-width field. A segment with no name is read past and
    written back as blanks."""

    name: str | None
    start: int
    end: int | None
    parse: Callable[[str], Any] | None = None
    render: Callable[[Any], str] | None = None


class DelimitedCodec[T]:
    def __init__(self, fields: tuple[Field, ...], factory: Callable[..., T]) -> None:
        self.fields = fields
        self.factory = factory

    def deserialize(self, line: str) -> T:
        tokens = line.split(",")
        if len(tokens) != len(self.fields):
            raise ParseError(
                "malformed_line", f"expected {len(self.fields)} fields, got {len(tokens)}"
            )
        try:
            values = {
                field.name: field.parse(token)
                for field, token in zip(self.fields, tokens, strict=True)
            }
        except ParseError:
            raise
        except ValueError as exc:
            raise ParseError("malformed_line", str(exc)) from exc
        return self.factory(**values)

    def serialize(self, record: T) -> str:
        return ",".join(field.render(getattr(record, field.name)) for field in self.fields)


class FixedWidthCodec[T]:
    def __init__(self, segments: tuple[Segment, ...], factory: Callable[..., T]) -> None:
        self.segments = segments
        self.factory = factory

    def deserialize(self, line: str) -> T:
        try:
            values = {
                segment.name: segment.parse(line[segment.start : segment.end])
                for segment in self.segments
                if segment.name is not None
            }
        except ParseError:
            raise
        except ValueError as exc:
            raise ParseError("malformed_line", str(exc)) from exc
        return self.factory(**values)

    def serialize(self, record: T) -> str:
        parts = [
            segment.render(getattr(record, segment.name))
            if segment.name is not None
            else " " * (segment.end - segment.start)
            for segment in self.segments
        ]
        return " ".join(parts)


def read_batches[T](
    lines: Iterable[str],
    codec: Codec[T],
    *,
    batch_size: int = 10_000,
    key: Callable[[T], Hashable] | None = None,
) -> Iterator[tuple[list[T], list[Issue]]]:
    rows: list[T] = []
    issues: list[Issue] = []
    seen: set[Hashable] = set()

    for number, raw in enumerate(lines, start=1):
        if len(rows) + len(issues) >= batch_size:
            yield rows, issues
            rows, issues = [], []

        line = raw.rstrip("\r\n")
        if not line.strip():
            continue
        try:
            row = codec.deserialize(line)
        except ParseError as exc:
            issues.append(Issue(number, exc.rule, str(exc)))
            continue
        if key is not None:
            identifier = key(row)
            if identifier in seen:
                issues.append(Issue(number, "duplicate", str(identifier)))
                continue
            seen.add(identifier)
        rows.append(row)

    if rows or issues:
        yield rows, issues


def read_lines[T](
    lines: Iterable[str],
    codec: Codec[T],
    *,
    key: Callable[[T], Hashable] | None = None,
) -> tuple[list[T], list[Issue]]:
    rows: list[T] = []
    issues: list[Issue] = []
    for batch_rows, batch_issues in read_batches(lines, codec, key=key):
        rows.extend(batch_rows)
        issues.extend(batch_issues)
    return rows, issues


def _text(token: str) -> str:
    return token.strip()


def _required_text(token: str) -> str:
    text = token.strip()
    if not text:
        raise ValueError("empty field")
    return text


def _station_id(token: str) -> str:
    station = normalize_station_id(token.strip())
    if not station:
        raise ValueError("empty station id")
    return station


def _element(token: str) -> str:
    element = token.strip()
    if not element:
        raise ParseError("invalid_element", "empty element")
    return element


def _parse_day(token: str) -> date:
    token = token.strip()
    if len(token) != 8 or not token.isdigit():
        raise ParseError("invalid_date", token)
    try:
        return datetime.strptime(token, "%Y%m%d").date()
    except ValueError as exc:
        raise ParseError("invalid_date", token) from exc


def _parse_value(token: str) -> int:
    try:
        return int(token.strip())
    except ValueError as exc:
        raise ParseError("invalid_value", token.strip()) from exc


def _format_day(value: date) -> str:
    return value.strftime("%Y%m%d")


def _format_text(width: int) -> Callable[[Any], str]:
    return lambda value: f"{value:<{width}}"


def _format_number(width: int, digits: int = 0) -> Callable[[Any], str]:
    if digits:
        return lambda value: f"{value:>{width}.{digits}f}"
    return lambda value: f"{value:>{width}}"


def observation_codec(station_id: str) -> DelimitedCodec[Observation]:
    def parse_station(token: str) -> str:
        station = normalize_station_id(token.strip())
        if station != station_id:
            raise ParseError("station_mismatch", token.strip())
        return station

    return DelimitedCodec(
        (
            Field("station_id", parse_station, legacy_station_id),
            Field("date", _parse_day, _format_day),
            Field("element", _element, str),
            Field("value", _parse_value, str),
            Field("mflag", _text, str),
            Field("qflag", _text, str),
            Field("sflag", _text, str),
            Field("obs_time", _text, str),
        ),
        Observation,
    )


STATION_CODEC = FixedWidthCodec(
    (
        Segment("station_id", 0, 11, _station_id, legacy_station_id),
        Segment("latitude", 12, 20, float, _format_number(8, 4)),
        Segment("longitude", 21, 30, float, _format_number(9, 4)),
        Segment("elevation", 31, 37, float, _format_number(6, 1)),
        Segment("state", 38, 40, _text, _format_text(2)),
        Segment("name", 41, 71, _text, _format_text(30)),
        Segment("gsn_flag", 72, 75, _text, _format_text(3)),
        Segment(None, 76, 79),
        Segment("wmo_id", 80, 85, _text, _format_text(5)),
    ),
    Station,
)

INVENTORY_CODEC = FixedWidthCodec(
    (
        Segment("station_id", 0, 11, _station_id, legacy_station_id),
        Segment(None, 12, 20),
        Segment(None, 21, 30),
        Segment("element", 31, 35, _required_text, _format_text(4)),
        Segment("first_year", 36, 40, int, _format_number(4)),
        Segment("last_year", 41, 45, int, _format_number(4)),
    ),
    InventoryEntry,
)

COUNTRY_CODEC = FixedWidthCodec(
    (
        Segment("code", 0, 2, _required_text, _format_text(2)),
        Segment("name", 3, None, _required_text, str),
    ),
    Country,
)


def observation_key(observation: Observation) -> str:
    return f"{observation.date.isoformat()} {observation.element}"


def parse_observations(
    lines: Iterable[str], station_id: str
) -> tuple[list[Observation], list[Issue]]:
    return read_lines(lines, observation_codec(station_id), key=observation_key)


def parse_stations(lines: Iterable[str]) -> tuple[list[Station], list[Issue]]:
    return read_lines(lines, STATION_CODEC)


def parse_inventory(lines: Iterable[str]) -> tuple[list[InventoryEntry], list[Issue]]:
    return read_lines(lines, INVENTORY_CODEC)


def parse_countries(lines: Iterable[str]) -> tuple[list[Country], list[Issue]]:
    return read_lines(lines, COUNTRY_CODEC)
