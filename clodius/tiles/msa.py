"""Tiles for the higlass-msa track, served from a file made by ``clodius.msa.build_msa``.

Tile ids are ``z.x.rowBlock.sortKey`` (the tileset uuid in front is stripped by the
server). ``z`` indexes the resolutions from coarsest to finest, as HiGlass counts
them; ``rowBlock`` picks 256 rows; ``sortKey`` is ``u`` (rows in file order) or
``c<column>`` (rows grouped by their symbol at that column).

``order.c<column>`` is not a tile: it returns the row permutation of that sort, which
the track needs to put names on the right rows.

A sixth part, ``r``, asks for the tile in reference coordinates (hg38 positions in
a UCSC multiz file) instead of alignment columns: ``x`` and the sort key's number then
count reference bases, columns where the reference has a gap are left out, and
reference bases in no block are blank. ``order.c<position>.r`` is the same for orders.

In column coordinates every tile is a slice of stored arrays. In reference
coordinates a tile is gathered through the file's ``reference`` run table: up to
EXACT_RESOLUTION bases per bin exactly from the cells, coarser ones from the stored
level 4x finer, whose bins are cut where reference bins start. Those still include
the columns where the reference has a gap, a small blur only visible far out.
"""

import base64
import functools
import threading

import h5py
import numpy as np

from clodius.msa import (
    BLOCK_ROWS,
    CELL_RGB,
    FORMAT,
    GAP_SYMBOL,
    MISMATCH_BIT,
    PEAK_WIDTH,
    TILE_BINS,
    Level,
    _pack,
    dataset_path,
    file_resolutions,
    peak_of,
    resolutions,
    row_names,
)

_lock = threading.Lock()

#: In reference coordinates, bins up to this many bases are averaged from the cells
#: (a tile reads about 256 x this many columns); coarser ones from a stored level.
EXACT_RESOLUTION = 64


@functools.lru_cache(maxsize=32)
def _open(path):
    """`path` is a filename or an open binary file object, as a server may hand over."""
    f = h5py.File(path, "r")
    if "info" not in f or f["info"].attrs.get("format") != FORMAT:
        raise ValueError(f"{path} is not a {FORMAT} file")
    return f


def _b64(array):
    return base64.b64encode(np.ascontiguousarray(array).tobytes()).decode("ascii")


class Reference:
    """The file's reference run table, for turning reference positions into columns."""

    def __init__(self, group, columns):
        self.name = str(group.attrs["name"])
        self.length = int(group.attrs["length"])
        self.columns = columns
        self.ref, self.col, self.len = (
            group[k][:].astype(np.int64) for k in ("ref_start", "column_start", "length")
        )
        self.resolutions = resolutions(self.length)

    def _run_of(self, positions):
        i = np.searchsorted(self.ref, positions, side="right") - 1
        safe = np.clip(i, 0, len(self.ref) - 1)
        inside = (i >= 0) & (positions - self.ref[safe] < self.len[safe])
        return i, safe, inside

    def columns_of(self, positions):
        """The column of each reference position, or -1 where it is in no block."""
        positions = np.asarray(positions, dtype=np.int64)
        if not len(self.ref):
            return np.full(positions.shape, -1, dtype=np.int64)
        _, safe, inside = self._run_of(positions)
        return np.where(inside, self.col[safe] + positions - self.ref[safe], -1)

    def column_edges(self, positions):
        """The column of the first aligned reference base at or after each position, so
        that reference positions [a, b) cover columns [edge(a), edge(b))."""
        positions = np.asarray(positions, dtype=np.int64)
        if not len(self.ref):
            return np.zeros(positions.shape, dtype=np.int64)
        i, safe, inside = self._run_of(positions)
        following = np.append(self.col, self.columns)[i + 1]
        return np.where(inside, self.col[safe] + positions - self.ref[safe], following)


@functools.lru_cache(maxsize=32)
def _reference(path):
    f = _open(path)
    if "reference" not in f:
        return None
    with _lock:
        return Reference(f["reference"], int(f["info"].attrs["columns"]))


def tileset_info(path):
    f = _open(path)
    columns = int(f["info"].attrs["columns"])
    levels = file_resolutions(f)
    reference = _reference(path)
    extra = {}
    if reference is not None:
        extra["reference"] = {
            "name": reference.name,
            "length": reference.length,
            "resolutions": reference.resolutions,
            "max_width": reference.resolutions[-1] * TILE_BINS,
        }
    return {
        **extra,
        "resolutions": levels,
        "bins_per_dimension": TILE_BINS,
        "tile_size": TILE_BINS,
        "min_pos": [0],
        "max_pos": [columns],
        "max_width": levels[-1] * TILE_BINS,
        "shape": [int(f["info"].attrs["rows"]), columns],
        "rowNames": row_names(f),
        "datatype": "msa",
    }


def _parse_sort_key(key):
    if not key or key[0] != "c":
        return None
    try:
        column = int(key[1:])
    except ValueError:
        return None
    return column if column >= 0 else None


@functools.lru_cache(maxsize=64)
def _row_order(path, column):
    """order[displayRow] = sourceRow: bases first in palette order, gaps last, stable."""
    f = _open(path)
    with _lock:
        symbols = f[dataset_path(1, "raw")][:, column] & 7
    return np.argsort(symbols, kind="stable").astype(np.int32)


def _read_rows(dataset, rows, start, stop):
    """dataset[rows, start:stop] for any row list, reading as little as possible."""
    lo, hi = int(rows.min()), int(rows.max()) + 1
    with _lock:
        if hi - lo <= 4 * len(rows):
            # Close together, as in an unsorted tile: one contiguous read.
            return dataset[lo:hi, start:stop][rows - lo]
        unique, inverse = np.unique(rows, return_inverse=True)
        return dataset[unique, start:stop][inverse]


def _sort_column(path, key, reference):
    """The alignment column a sort key names, or None for no sort. Raises ValueError on
    a malformed key or one out of range. With `reference`, the key's number is a
    reference position."""
    if key in (None, "u"):
        return None
    column = _parse_sort_key(key)
    if column is None:
        raise ValueError(f"Bad sort key {key}")
    if reference is not None:
        if column >= reference.length:
            raise ValueError("Sort position out of range")
        column = int(reference.columns_of([column])[0])
        if column < 0:
            raise ValueError("Sort position is in no alignment block")
    elif column >= int(_open(path)["info"].attrs["columns"]):
        raise ValueError("Sort column out of range")
    return column


def _read_columns(dataset, rows, columns):
    """dataset[rows][:, columns] for ascending columns, reading close ones together."""
    if not len(columns):
        return np.zeros((len(rows), 0) + dataset.shape[2:], dtype=dataset.dtype)
    breaks = np.flatnonzero(np.diff(columns) > TILE_BINS) + 1
    parts = []
    for group in np.split(columns, breaks):
        lo, hi = int(group[0]), int(group[-1]) + 1
        parts.append(_read_rows(dataset, rows, lo, hi)[:, group - lo])
    return np.concatenate(parts, axis=1)


def _read_peak_rows(level, rows, start, stop):
    if "peak" in level:
        return _read_rows(level["peak"], rows, start, stop)
    return peak_of(_read_rows(level["mean"], rows, start, stop), _read_rows(level["stats"], rows, start, stop))


def _blank(n_rows, n_bins):
    """Mean color of bins with no aligned cell (a gap's), and zeros."""
    mean = np.broadcast_to(CELL_RGB[GAP_SYMBOL], (n_rows, n_bins, 3)).copy()
    return mean, np.zeros((n_rows, n_bins))


def _reference_from_cells(f, reference, rows, resolution, start_bin, n_bins):
    """Bins of `resolution` reference bases, from the cells of the aligned ones. At
    resolution 1 these are the cells themselves."""
    n_rows = len(rows)
    positions = np.arange(start_bin * resolution, (start_bin + n_bins) * resolution)
    cols = reference.columns_of(positions)
    cols[positions >= reference.length] = -1
    aligned = cols >= 0
    cells = np.full((n_rows, len(positions)), GAP_SYMBOL, dtype=np.uint8)
    cells[:, aligned] = _read_columns(f[dataset_path(1, "raw")], rows, cols[aligned])
    if resolution == 1:
        return cells

    # Stretches of PEAK_WIDTH bases first: a bin's peak is its worst stretch.
    n_sub = len(positions) // PEAK_WIDTH
    per_bin = resolution // PEAK_WIDTH
    shape = (n_rows, n_sub, PEAK_WIDTH)
    valid = aligned.astype(np.float64)[None, :]
    count = valid.reshape(1, n_sub, PEAK_WIDTH).sum(axis=2)
    rgb_sum = (CELL_RGB[cells] * valid[..., None]).reshape(*shape, 3).sum(axis=2)
    non_gap = (((cells & 7) != GAP_SYMBOL) * valid).reshape(shape).sum(axis=2)
    mismatches = (((cells & MISMATCH_BIT) > 0) * valid).reshape(shape).sum(axis=2)

    def per(a):
        return a.reshape(a.shape[0], n_bins, per_bin, *a.shape[2:])

    blank, zero = _blank(n_rows, n_bins)
    total = per(count).sum(axis=2)
    has = np.broadcast_to(total > 0, zero.shape)
    mean = np.where(has[..., None], per(rgb_sum).sum(axis=2) / np.maximum(total, 1)[..., None], blank)
    bin_non_gap = per(non_gap).sum(axis=2)
    rate = np.divide(per(mismatches).sum(axis=2), bin_non_gap, out=zero.copy(), where=bin_non_gap > 0)
    fraction = np.divide(bin_non_gap, np.broadcast_to(total, zero.shape), out=zero.copy(), where=has)

    sub_rate = np.divide(mismatches, non_gap, out=np.zeros(non_gap.shape), where=non_gap > 0)
    sub_mean = rgb_sum / np.maximum(count, 1)[..., None]
    # Rounded as a stored level's peak alpha is, so ties break the same way.
    worst = np.rint(per(sub_rate) * 255).argmax(axis=2)
    peak_rate = np.take_along_axis(per(sub_rate), worst[..., None], axis=2)[..., 0]
    peak_rgb = np.take_along_axis(per(sub_mean), worst[..., None, None], axis=2)[:, :, 0]
    peak_rgb = np.where((peak_rate > 0)[..., None], peak_rgb, mean)
    return _pack(mean, peak_rgb, peak_rate, fraction, rate)


def _reference_from_level(f, reference, rows, resolution, child_resolution, start_bin, n_bins):
    """Bins of `resolution` reference bases from the stored level `child_resolution`.
    Child bins are cut where reference bins start, and the pieces are weighted by how
    many columns they hold."""
    n_rows = len(rows)
    positions = np.minimum(np.arange(start_bin, start_bin + n_bins + 1) * resolution, reference.length)
    edges = reference.column_edges(positions)
    mean, zero = _blank(n_rows, n_bins)
    if edges[0] == edges[-1]:
        return _pack(mean, mean, zero, zero, zero)

    first_child = int(edges[0] // child_resolution)
    last_child = int(-(-edges[-1] // child_resolution))
    child_edges = np.arange(first_child, last_child + 1) * child_resolution
    cuts = np.unique(np.concatenate([edges, np.clip(child_edges, edges[0], edges[-1])]))
    lengths = np.diff(cuts).astype(np.float64)
    starts = cuts[:-1]
    child = starts // child_resolution - first_child
    bin_of = np.searchsorted(edges, starts, side="right") - 1

    level = Level(f, child_resolution)
    mean_c = _read_rows(level["mean"], rows, first_child, last_child)[:, child].astype(np.float64)
    peak_c = _read_peak_rows(level, rows, first_child, last_child)[:, child]
    stats_c = _read_rows(level["stats"], rows, first_child, last_child)[:, child].astype(np.float64) / 255

    groups = np.flatnonzero(np.diff(np.concatenate([[-1], bin_of])) != 0)
    bins = bin_of[groups]
    w = lengths[None, :]
    total = np.add.reduceat(lengths, groups)
    mean_sum = np.add.reduceat(mean_c * w[..., None], groups, axis=1)
    non_gap_c = stats_c[..., 0] * w
    non_gap = np.add.reduceat(non_gap_c, groups, axis=1)
    mismatch = np.add.reduceat(stats_c[..., 1] * non_gap_c, groups, axis=1)

    # The worst stretch is the worst of the pieces'; ties go to the first, as argmax.
    index_bits = 1 << 24
    alpha = peak_c[..., 3].astype(np.int64)
    key = alpha * index_bits + (index_bits - 1 - np.arange(len(starts)))[None, :]
    best = index_bits - 1 - (np.maximum.reduceat(key, groups, axis=1) % index_bits)

    mean[:, bins] = mean_sum / total[None, :, None]
    peak_rate = zero.copy()
    peak_rate[:, bins] = np.take_along_axis(alpha, best, axis=1) / 255
    picked = np.take_along_axis(peak_c[..., :3], best[..., None], axis=1).astype(np.float64)
    peak_rgb = mean.copy()
    # No mismatch anywhere: nothing to emphasise, so the peak is the mean.
    peak_rgb[:, bins] = np.where((peak_rate[:, bins] > 0)[..., None], picked, mean[:, bins])
    rate = zero.copy()
    rate[:, bins] = np.divide(mismatch, non_gap, out=np.zeros(non_gap.shape), where=non_gap > 0)
    fraction = zero.copy()
    fraction[:, bins] = non_gap / total[None, :]
    return _pack(mean, peak_rgb, peak_rate, fraction, rate)


def _tile(path, z, x, row_block, sort_key, in_reference=False):
    f = _open(path)
    columns = int(f["info"].attrs["columns"])
    n_rows = int(f["info"].attrs["rows"])
    reference = None
    if in_reference:
        reference = _reference(path)
        if reference is None:
            return {"error": "This file has no reference table (see clodius.msa.add_reference)"}
        descending = reference.resolutions[::-1]
        extent = reference.length
    else:
        descending = file_resolutions(f)[::-1]
        extent = columns
    if not 0 <= z < len(descending):
        return {"error": "Zoom level out of range"}
    resolution = descending[z]
    start_column = x * resolution * TILE_BINS
    first_row = row_block * BLOCK_ROWS
    height = min(BLOCK_ROWS, n_rows - first_row)
    n_bins = -(-extent // resolution)
    start_bin = x * TILE_BINS
    valid_bins = min(TILE_BINS, n_bins - start_bin)
    if height <= 0 or valid_bins <= 0 or x < 0:
        return {"error": "Tile out of range"}

    try:
        column = _sort_column(path, sort_key, reference)
    except ValueError as ex:
        return {"error": str(ex)}
    rows = np.arange(first_row, first_row + height)
    if column is not None:
        rows = _row_order(path, column)[first_row : first_row + height]

    tile = {
        "width": TILE_BINS,
        "height": height,
        "validBins": valid_bins,
        "z": z,
        "x": x,
        "rowBlock": row_block,
        "resolution": resolution,
        "startColumn": start_column,
        "sortKey": sort_key or "u",
        "coordinates": "reference" if in_reference else "alignment",
    }
    stop_bin = start_bin + valid_bins

    def padded(data):
        # Tiles are always TILE_BINS wide; the shader ignores the bins past validBins.
        if valid_bins == TILE_BINS:
            return data
        pad = [(0, 0), (0, TILE_BINS - valid_bins)] + [(0, 0)] * (data.ndim - 2)
        return np.pad(data, pad)

    if in_reference:
        if resolution == 1:
            tile["kind"] = "raw"
            tile["data"] = _b64(padded(_reference_from_cells(f, reference, rows, 1, start_bin, valid_bins)))
            return tile
        stored = [r for r in file_resolutions(f) if 4 <= r <= resolution // 4]
        if stored and resolution > EXACT_RESOLUTION:
            data = _reference_from_level(f, reference, rows, resolution, stored[-1], start_bin, valid_bins)
        else:
            data = _reference_from_cells(f, reference, rows, resolution, start_bin, valid_bins)
        tile["kind"] = "overview"
        for name in ("mean", "peak", "stats"):
            tile[name] = _b64(padded(data[name]))
        return tile

    if resolution == 1:
        tile["kind"] = "raw"
        tile["data"] = _b64(padded(_read_rows(f[dataset_path(1, "raw")], rows, start_bin, stop_bin)))
    else:
        group = Level(f, resolution)
        tile["kind"] = "overview"
        # mean is sent as RGB; the track adds the constant alpha.
        data = {name: _read_rows(group[name], rows, start_bin, stop_bin) for name in group}
        if "peak" not in data:
            data["peak"] = peak_of(data["mean"], data["stats"])
        for name in ("mean", "peak", "stats"):
            tile[name] = _b64(padded(data[name]))
    return tile


def tiles(path, tile_ids):
    out = []
    for tile_id in tile_ids:
        parts = tile_id.split(".")
        try:
            if len(parts) in (3, 4) and parts[1] == "order":
                reference = None
                if len(parts) == 4 and parts[3] == "r":
                    reference = _reference(path)
                    if reference is None:
                        out.append((tile_id, {"error": "This file has no reference table"}))
                        continue
                try:
                    column = _sort_column(path, parts[2], reference)
                except ValueError as ex:
                    out.append((tile_id, {"error": str(ex)}))
                    continue
                if column is None:
                    out.append((tile_id, {"error": "Bad sort column"}))
                    continue
                out.append((tile_id, {"order": _b64(_row_order(path, column))}))
                continue
            z, x, row_block = (int(p) for p in parts[1:4])
            sort_key = parts[4] if len(parts) > 4 else None
            in_reference = len(parts) > 5 and parts[5] == "r"
            out.append((tile_id, _tile(path, z, x, row_block, sort_key, in_reference)))
        except (ValueError, IndexError) as ex:
            out.append((tile_id, {"error": str(ex)}))
    return out


def tile_functions(path):
    return {
        "tileset_info": lambda: tileset_info(path),
        "tiles": lambda tile_ids: tiles(path, tile_ids),
    }
