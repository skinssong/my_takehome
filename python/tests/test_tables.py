from weather_platform.domain.tables import (
    LEDGER,
    OBSERVATIONS,
    STATIONS,
    WATERMARK,
    Column,
    Table,
)


def test_tables_generate_their_sql_from_the_single_definition():
    table = Table(
        "raw.example",
        (Column("id", "VARCHAR"), Column("n", "INTEGER"), Column("seen", "TIMESTAMP")),
        key=("id",),
    )

    assert table.ddl == (
        "CREATE TABLE IF NOT EXISTS raw.example (\n"
        "  id VARCHAR,\n"
        "  n INTEGER,\n"
        "  seen TIMESTAMP,\n"
        "  PRIMARY KEY (id)\n"
        ")"
    )
    assert table.insert == "INSERT INTO raw.example (id, n, seen) VALUES (?, ?, ?)"
    assert table.upsert == (
        "INSERT INTO raw.example (id, n, seen) VALUES (?, ?, ?)"
        " ON CONFLICT (id) DO UPDATE SET n = excluded.n, seen = excluded.seen"
    )
    assert table.row({"seen": "now", "id": "a", "n": 1, "extra": True}) == ("a", 1, "now")

    assert [(column.name, column.type) for column in OBSERVATIONS.columns] == [
        ("station_id", "VARCHAR"),
        ("date", "DATE"),
        ("element", "VARCHAR"),
        ("value", "INTEGER"),
        ("mflag", "VARCHAR"),
        ("qflag", "VARCHAR"),
        ("sflag", "VARCHAR"),
        ("obs_time", "VARCHAR"),
        ("file_sha256", "VARCHAR"),
        ("ingested_at", "TIMESTAMP"),
    ]
    assert [column.name for column in STATIONS.columns] == [
        "station_id",
        "latitude",
        "longitude",
        "elevation",
        "state",
        "name",
        "gsn_flag",
        "wmo_id",
        "file_sha256",
        "ingested_at",
    ]

    assert "PRIMARY KEY (station_id)" in WATERMARK.ddl
    assert "PRIMARY KEY (logical_name, sha256, parser_version)" in LEDGER.ddl
