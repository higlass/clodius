"""Counts of the beddb intervals that a tile doesn't show.

Lower zoom levels only keep the most important intervals (``max_per_tile`` per
tile), so a stretch that looks empty when zoomed out can hold intervals that only
appear further in. For each tile with such hidden intervals, a beddb file can
store how many there are in each of ``HIDDEN_DENSITY_BINS`` equal bins across the
tile, so a track can mark where zooming in shows more.

The counts live in the ``tile_density`` table, one zlib-compressed little-endian
uint32 array per tile. Tiles with nothing hidden have no row.
"""

import zlib

import numpy as np

HIDDEN_DENSITY_BINS = 256

# An interval wider than this many bins only counts toward the first ones, which
# keeps the work per interval bounded for very long intervals
MAX_BINS_PER_INTERVAL = HIDDEN_DENSITY_BINS


def create_table(conn):
    conn.execute(
        """
        CREATE TABLE IF NOT EXISTS tile_density
        (
            zoomLevel int,
            tilePos int,
            counts blob,
            PRIMARY KEY (zoomLevel, tilePos)
        )
        """
    )


def hidden_counts(starts, ends, placed_zooms, max_zoom, max_width,
                  bins=HIDDEN_DENSITY_BINS):
    """Yield ``(zoom, tile_pos, counts)`` for every tile that hides intervals.

    Parameters
    ----------
    starts, ends: array-like of int
        Interval positions in genome coordinates. Zero-length intervals count
        toward the bin holding their start.
    placed_zooms: array-like of int
        The zoom level at which each interval first appears. Intervals that never
        appear should have a value above ``max_zoom``.
    max_zoom: int
        The highest zoom level of the tileset.
    max_width: float
        The width, in genome coordinates, of the tile at zoom level 0.
    """
    starts = np.asarray(starts, dtype=np.int64)
    ends = np.maximum(np.asarray(ends, dtype=np.int64), starts + 1)
    placed_zooms = np.asarray(placed_zooms, dtype=np.int64)

    for zoom in range(max_zoom + 1):
        hidden = placed_zooms > zoom
        if not hidden.any():
            # intervals only appear at deeper zoom levels, never shallower ones,
            # so nothing is hidden further in either
            break

        bin_width = max_width / 2**zoom / bins
        first = np.floor(starts[hidden] / bin_width).astype(np.int64)
        last = np.floor((ends[hidden] - 1) / bin_width).astype(np.int64)
        span = np.minimum(last - first + 1, MAX_BINS_PER_INTERVAL)

        # every bin each hidden interval overlaps
        offsets = np.arange(span.sum()) - np.repeat(np.cumsum(span) - span, span)
        all_bins = np.repeat(first, span) + offsets

        uniq_bins, counts = np.unique(all_bins, return_counts=True)
        tile_pos = uniq_bins // bins
        tiles, tile_starts = np.unique(tile_pos, return_index=True)
        tile_ends = np.append(tile_starts[1:], len(uniq_bins))

        for tile, s, e in zip(tiles, tile_starts, tile_ends):
            tile_counts = np.zeros(bins, dtype=np.uint32)
            tile_counts[uniq_bins[s:e] % bins] = counts[s:e]
            yield zoom, int(tile), tile_counts


def store(conn, starts, ends, placed_zooms, max_zoom, max_width,
          bins=HIDDEN_DENSITY_BINS):
    """Compute the hidden counts and write them to the ``tile_density`` table."""
    create_table(conn)
    conn.executemany(
        "INSERT INTO tile_density VALUES (?,?,?)",
        (
            (zoom, tile, zlib.compress(counts.astype("<u4").tobytes()))
            for zoom, tile, counts in hidden_counts(
                starts, ends, placed_zooms, max_zoom, max_width, bins
            )
        ),
    )


def decode(blob):
    """The counts stored for one tile, as a list of ints."""
    return np.frombuffer(zlib.decompress(blob), dtype="<u4").tolist()


def has_table(conn):
    return bool(
        conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tile_density'"
        ).fetchone()
    )


def add_to_beddb(db_file, overwrite=False):
    """Add hidden counts to an existing beddb file, in place.

    The counts come from the zoom level stored with each interval, so the file
    doesn't need to be aggregated again. Intervals that aggregation dropped
    altogether aren't in the file, so they aren't counted.

    Returns
    -------
    added: bool
        False if the file already had counts and ``overwrite`` is False.
    """
    import sqlite3

    conn = sqlite3.connect(db_file)
    try:
        if has_table(conn):
            if not overwrite:
                return False
            conn.execute("DROP TABLE tile_density")

        row = conn.execute("SELECT * FROM tileset_info").fetchone()
        max_zoom, max_width = int(row[6]), float(row[7])

        rows = np.array(
            conn.execute("SELECT startPos, endPos, zoomLevel FROM intervals").fetchall(),
            dtype=np.int64,
        ).reshape(-1, 3)

        store(conn, rows[:, 0], rows[:, 1], rows[:, 2], max_zoom, max_width)
        conn.commit()
    finally:
        conn.close()

    return True
