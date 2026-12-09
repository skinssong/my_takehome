# Python style

The house style follows four references, in this order of authority.

- [PEP 8](https://peps.python.org/pep-0008/) for layout, naming, and imports.
- [PEP 20](https://peps.python.org/pep-0020/) for judgement calls: simple over complex, flat over nested, explicit over implicit.
- [Google Python Style Guide](https://google.github.io/styleguide/pyguide.html) for exceptions and typing.
- [The Hitchhiker's Guide to Python, Code Style](https://docs.python-guide.org/writing/style/) for the Pythonic idioms.

The governing sentence comes from the Hitchhiker's Guide: "We are all responsible users." Code trusts its own contracts. It does not re-prove what the caller or the type already guarantees.

## Rules

1. Trust internal contracts. A function annotated `dict[str, Any]` does not check whether its argument is a dict. A dataclass field typed `date` is a date.
2. Validate at the edges only: the config file, the HTTP response, and source rows. Everywhere else, take the value and use it.
3. At a boundary, use one `try` that covers the whole parse and converts the few exceptions that boundary can raise into one domain error. The Google guide asks for small `try` bodies and no catch-all.
4. Use `.get(key, default)` for optional keys and truthiness for emptiness. Do not write `if key in d` when a default is what you mean, and do not write `len(seq) > 0`.
5. Prefer EAFP for I/O. Read the file inside the `try` instead of checking `exists()` first, so the error describes the operation that failed.
6. Do not add `isinstance` guards to internal code. If the shape is wrong, the resulting `KeyError`, `TypeError`, or `ValueError` is the honest failure, and the boundary catch reports it once.
7. Raise domain errors for domain problems (`ConfigError`, `FetchError`, `LandingError`). Never use a bare `except`, and never catch `Exception` except to re-raise.
8. Type every signature. Use `X | None`, built-in generics, and `Protocol` for injected collaborators. `Any` is for parsed YAML and JSON, where the shape is genuinely dynamic.
9. Reach for the standard idioms: dataclasses, comprehensions, `enumerate`, `pathlib`, f-strings, `set` for uniqueness.
10. Fail loudly. Required fields have no silent default, and a partial fetch raises after recording what succeeded.

## The shape this produces

At the config boundary, one parse and one catch:

```python
def load_config(path: str | Path) -> PipelineConfig:
    path = Path(path)
    try:
        raw = yaml.safe_load(path.read_text())
        return PipelineConfig(
            source=_source(raw["source"]),
            window=_window(raw["window"]),
            targets=_targets(raw["targets"]),
            landing=Landing(Path((raw.get("landing") or {}).get("root", "/data/landing"))),
        )
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except (yaml.YAMLError, ValueError, KeyError, TypeError) as exc:
        raise ConfigError(f"invalid config: {exc}") from exc
```

Inside the parse helpers there is no membership test and no `isinstance`. A missing key raises `KeyError`, which the boundary turns into `ConfigError`. Optional settings use `.get`:

```python
return Source(
    base_url=raw["base_url"],
    station_path=raw["station_path"],
    reference_files=tuple(raw["reference_files"]),
    timeout_seconds=float(raw.get("timeout_seconds", 30)),
    attempts=int(raw.get("attempts", 3)),
    backoff_seconds=float(raw.get("backoff_seconds", 0.5)),
)
```

Domain rules still raise. Duplicate stations and an inverted window are real errors, not shape checks:

```python
if not raw:
    raise ConfigError("targets must be a non-empty list")
ids = [target.station_id for target in targets]
if len(ids) != len(set(ids)):
    raise ConfigError("duplicate station_id in targets")
```

## Tooling

`ruff` enforces the mechanical part. Configuration lives in `python/pyproject.toml`.

```bash
make lint
make test
```

`make lint` runs `ruff check` and `ruff format --check`. `make test` runs pytest. Both run on the host, not in the runtime image.
