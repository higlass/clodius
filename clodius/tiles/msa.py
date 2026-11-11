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

``logo_tile_functions`` serves the alignment's sequence logo as multivec tiles
``z.x`` (rows -ACGT), adding up the same cells and letter counts over all rows, for a
plain ``sequence-logo`` track.

``genome_chromsizes`` gives the genome the file was built for, or an assembly's default
chromosomes; ``genome_offset`` finds where the reference chromosome starts in such
chromsizes; ``tile_functions(path, genome)`` reports that in the tileset info, and
the track then lines the alignment up with that genome's other tracks.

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
    FORMAT,
    GAP_SYMBOL,
    LETTER_OF_CELL,
    LETTERS,
    PEAK_WIDTH,
    TILE_BINS,
    Level,
    _pack,
    assembly_chromsizes,
    dataset_path,
    file_resolutions,
    letter_counts,
    resolutions,
    row_names,
    stored_resolutions,
    summary,
)

_lock = threading.Lock()

#: In reference coordinates, bins up to this many bases are averaged from the cells
#: (a tile reads about 256 x this many columns); coarser ones from a stored level.
EXACT_RESOLUTION = 64

#: The genome of a reference that doesn't name one.
DEFAULT_ASSEMBLY = "hg38"


@functools.lru_cache(maxsize=32)
def _open(path):
    """`path` is a filename or an open binary file object, as a server may hand over."""
    f = h5py.File(path, "r")
    if "info" not in f or f["info"].attrs.get("format") != FORMAT:
        found = f["info"].attrs.get("format") if "info" in f else None
        hint = "; rebuild it with `clodius aggregate msa`" if found else ""
        raise ValueError(f"{path} is not a {FORMAT} file (it is {found or 'no MSA file'}){hint}")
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


def reference_species(path):
    """The reference's species (the assembly, ``hg38`` of ``hg38.chr22``), or None if
    the file has no reference table."""
    reference = _reference(path)
    if reference is None or "." not in reference.name:
        return None
    return reference.name.split(".", 1)[0]


@functools.lru_cache(maxsize=32)
def _stored_chromsizes(path):
    f = _open(path)
    if "reference/chroms" not in f:
        return None
    with _lock:
        names, lengths = f["reference/chroms/name"][:], f["reference/chroms/length"][:]
    return [(name.decode("ascii"), int(length)) for name, length in zip(names, lengths)]


def genome_chromsizes(path, assembly):
    """The ``(chrom, length)`` pairs of the alignment's genome: those stored in the
    file, else `assembly`'s default ones, else None."""
    return _stored_chromsizes(path) or assembly_chromsizes(assembly)


def genome_offset(path, chromsizes, assembly=None):
    """Where the file's reference chromosome starts in a genome.

    `chromsizes` lists the genome's ``(chrom, length)`` pairs in order; the reference
    ``hg38.chr22`` is looked up as ``chr22``. Raises ValueError when there is no
    reference table, the chromosome is not in `chromsizes`, or its length there
    differs from the alignment's.
    """
    reference = _reference(path)
    if reference is None:
        raise ValueError("This alignment has no reference table (see clodius.msa.add_reference)")
    chrom = reference.name.split(".", 1)[-1]
    genome = assembly or "the genome"
    offset = 0
    for name, length in chromsizes:
        length = int(length)
        if name == chrom:
            if length != reference.length:
                raise ValueError(
                    f"{chrom} is {reference.length:,} bases long in the alignment "
                    f"({reference.name}) but {length:,} in {genome}'s chromsizes"
                )
            return offset
        offset += length
    raise ValueError(f"{chrom} (from {reference.name}) is not in {genome}'s chromsizes")


def tileset_info(path, genome=None):
    """`genome`, if given, is passed on as the info's ``genome`` entry: where the
    reference chromosome sits in its genome (``assembly``, ``chrom``, ``offset``) or
    why it can't be placed (``assembly``, ``error``). Nothing else changes; the track
    decides whether to use it."""
    if genome is not None:
        return {**tileset_info(path), "genome": genome}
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
        # The letters of an overview tile's `letters`, in order: matching bases, N,
        # gap, differing bases.
        "letters": LETTERS,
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
    return _bins_from_cells(cells, aligned, resolution, n_bins)


def _columns_from_cells(f, rows, resolution, start_bin, n_bins, columns):
    """Bins of `resolution` alignment columns, averaged from the cells: the levels a
    file does not store."""
    start = start_bin * resolution
    stop = min(columns, (start_bin + n_bins) * resolution)
    cells = np.full((len(rows), n_bins * resolution), GAP_SYMBOL, dtype=np.uint8)
    cells[:, : stop - start] = _read_rows(f[dataset_path(1, "raw")], rows, start, stop)
    valid = np.zeros(n_bins * resolution, dtype=bool)
    valid[: stop - start] = True
    return _bins_from_cells(cells, valid, resolution, n_bins)


def _bins_from_cells(cells, aligned, resolution, n_bins):
    """`cells` (rows, n_bins * resolution) into bins; only the `aligned` columns count,
    and bins with none have no letters."""
    # Stretches of PEAK_WIDTH bases first: a bin's peak is its worst stretch.
    sub = letter_counts(cells, aligned, PEAK_WIDTH)
    per_bin = resolution // PEAK_WIDTH

    def per(a):
        return a.reshape(a.shape[0], n_bins, per_bin, *a.shape[2:])

    counts = per(sub).sum(axis=2)
    mean = summary(counts)[0]
    sub_mean, _, sub_rate = summary(sub)
    # Rounded as a stored level's peak alpha is, so ties break the same way.
    worst = np.rint(per(sub_rate) * 255).argmax(axis=2)
    peak_rate = np.take_along_axis(per(sub_rate), worst[..., None], axis=2)[..., 0]
    peak_rgb = np.take_along_axis(per(sub_mean), worst[..., None, None], axis=2)[:, :, 0]
    peak_rgb = np.where((peak_rate > 0)[..., None], peak_rgb, mean)
    return _pack(counts, peak_rgb, peak_rate)


def _reference_from_level(f, reference, rows, resolution, child_resolution, start_bin, n_bins):
    """Bins of `resolution` reference bases from the stored level `child_resolution`.
    Child bins are cut where reference bins start, and each piece gets its child's
    letters in proportion to how many columns it holds."""
    n_rows = len(rows)
    positions = np.minimum(np.arange(start_bin, start_bin + n_bins + 1) * resolution, reference.length)
    edges = reference.column_edges(positions)
    counts = np.zeros((n_rows, n_bins, len(LETTERS)))
    peak_rate = np.zeros((n_rows, n_bins))
    if edges[0] == edges[-1]:
        return _pack(counts, summary(counts)[0], peak_rate)

    first_child = int(edges[0] // child_resolution)
    last_child = int(-(-edges[-1] // child_resolution))
    child_edges = np.arange(first_child, last_child + 1) * child_resolution
    cuts = np.unique(np.concatenate([edges, np.clip(child_edges, edges[0], edges[-1])]))
    lengths = np.diff(cuts).astype(np.float64)
    starts = cuts[:-1]
    child = starts // child_resolution - first_child
    bin_of = np.searchsorted(edges, starts, side="right") - 1

    level = Level(f, child_resolution)
    shares_c = _read_rows(level["letters"], rows, first_child, last_child)[:, child].astype(np.float64) / 255
    peak_c = _read_rows(level["peak"], rows, first_child, last_child)[:, child]

    groups = np.flatnonzero(np.diff(np.concatenate([[-1], bin_of])) != 0)
    bins = bin_of[groups]
    counts[:, bins] = np.add.reduceat(shares_c * lengths[None, :, None], groups, axis=1)
    mean = summary(counts)[0]

    # The worst stretch is the worst of the pieces'; ties go to the first, as argmax.
    index_bits = 1 << 24
    alpha = peak_c[..., 3].astype(np.int64)
    key = alpha * index_bits + (index_bits - 1 - np.arange(len(starts)))[None, :]
    best = index_bits - 1 - (np.maximum.reduceat(key, groups, axis=1) % index_bits)

    peak_rate[:, bins] = np.take_along_axis(alpha, best, axis=1) / 255
    picked = np.take_along_axis(peak_c[..., :3], best[..., None], axis=1).astype(np.float64)
    peak_rgb = mean.copy()
    # No mismatch anywhere: nothing to emphasise, so the peak is the mean.
    peak_rgb[:, bins] = np.where((peak_rate[:, bins] > 0)[..., None], picked, mean[:, bins])
    return _pack(counts, peak_rgb, peak_rate)


def _tile_arrays(path, z, x, row_block, sort_key, in_reference=False):
    """A tile's fields and its arrays (unpadded, `validBins` wide), or an error and
    None. `_tile` sends them; the sequence logo adds them up."""
    f = _open(path)
    columns = int(f["info"].attrs["columns"])
    n_rows = int(f["info"].attrs["rows"])
    reference = None
    if in_reference:
        reference = _reference(path)
        if reference is None:
            return {"error": "This file has no reference table (see clodius.msa.add_reference)"}, None
        descending = reference.resolutions[::-1]
        extent = reference.length
    else:
        descending = file_resolutions(f)[::-1]
        extent = columns
    if not 0 <= z < len(descending):
        return {"error": "Zoom level out of range"}, None
    resolution = descending[z]
    start_column = x * resolution * TILE_BINS
    first_row = row_block * BLOCK_ROWS
    height = min(BLOCK_ROWS, n_rows - first_row)
    n_bins = -(-extent // resolution)
    start_bin = x * TILE_BINS
    valid_bins = min(TILE_BINS, n_bins - start_bin)
    if height <= 0 or valid_bins <= 0 or x < 0:
        return {"error": "Tile out of range"}, None

    try:
        column = _sort_column(path, sort_key, reference)
    except ValueError as ex:
        return {"error": str(ex)}, None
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

    if in_reference:
        if resolution == 1:
            tile["kind"] = "raw"
            return tile, {"data": _reference_from_cells(f, reference, rows, 1, start_bin, valid_bins)}
        stored = [r for r in stored_resolutions(f) if r <= resolution // 4]
        if stored and resolution > EXACT_RESOLUTION:
            data = _reference_from_level(f, reference, rows, resolution, stored[-1], start_bin, valid_bins)
        else:
            data = _reference_from_cells(f, reference, rows, resolution, start_bin, valid_bins)
        tile["kind"] = "overview"
        return tile, data

    if resolution == 1:
        tile["kind"] = "raw"
        return tile, {"data": _read_rows(f[dataset_path(1, "raw")], rows, start_bin, stop_bin)}
    tile["kind"] = "overview"
    if resolution not in stored_resolutions(f):
        return tile, _columns_from_cells(f, rows, resolution, start_bin, valid_bins, columns)
    group = Level(f, resolution)
    return tile, {name: _read_rows(group[name], rows, start_bin, stop_bin) for name in ("letters", "peak")}


def _tile(path, z, x, row_block, sort_key, in_reference=False):
    tile, arrays = _tile_arrays(path, z, x, row_block, sort_key, in_reference)
    if arrays is None:
        return tile
    for name, data in arrays.items():
        # Tiles are always TILE_BINS wide; the shader ignores the bins past validBins.
        pad = [(0, 0), (0, TILE_BINS - data.shape[1])] + [(0, 0)] * (data.ndim - 2)
        tile[name] = _b64(np.pad(data, pad))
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


#: Rows of a sequence logo tile: the multivec DNA alphabet. N is left out.
LOGO_LETTERS = ["-", "A", "C", "G", "T"]
#: Logo row of each of LETTERS (A C G T N - A* C* G* T*); matching and differing
#: bases alike, -1 for N.
_LOGO_ROW_OF_LETTER = [1, 2, 3, 4, -1, 0, 1, 2, 3, 4]


def _logo_counts(arrays, valid_bins):
    """(len(LOGO_LETTERS), TILE_BINS) letters of all rows of one tile's arrays: cells
    at the raw level, letter shares (in rows' worth) above it."""
    if "data" in arrays:
        letters = LETTER_OF_CELL[arrays["data"]]
        counts = np.stack([(letters == k).sum(axis=0) for k in range(len(LETTERS))], axis=-1)
    else:
        counts = arrays["letters"].astype(np.float64).sum(axis=0) / 255
    dense = np.zeros((len(LOGO_LETTERS), TILE_BINS))
    for k, row in enumerate(_LOGO_ROW_OF_LETTER):
        if row >= 0:
            dense[row, :valid_bins] += counts[:valid_bins, k]
    return dense


def logo_tileset_info(path, genome=None):
    """Tileset info of the alignment's sequence logo, as multivec: rows -ACGT, one
    column per bin. With a `genome` offset (see tileset_info) x is the reference
    placed in its genome, as the MSA track places itself, so the logo lines up with
    whole-genome tracks."""
    if genome and genome.get("error"):
        return {"error": genome["error"]}
    info = tileset_info(path)
    offset = genome.get("offset") if genome else None
    if offset is not None:
        reference = info["reference"]
        resolutions, start, length = reference["resolutions"], offset, reference["length"]
        max_width = reference["max_width"]
    else:
        resolutions, start, length, max_width = info["resolutions"], 0, info["shape"][1], info["max_width"]
    return {
        "resolutions": resolutions,
        "bins_per_dimension": TILE_BINS,
        "tile_size": TILE_BINS,
        "min_pos": [start],
        "max_pos": [start + length],
        "max_width": max_width,
        "shape": [len(LOGO_LETTERS), TILE_BINS],
        "row_infos": LOGO_LETTERS,
        "coordinates": "reference" if offset is not None else "alignment",
        "datatype": "sequence_logo",
    }


def logo_tiles(path, tile_ids, genome=None):
    """Sequence logo tiles ``<uuid>.<z>.<x>``: per bin, the letters of all rows, from
    the same cells and letter counts as the MSA's tiles. ``dense`` is float32, rows
    -ACGT first; raw-level bins count cells, coarser ones count rows' worth of letters
    (only proportions matter to a logo)."""
    in_reference = bool(genome) and genome.get("offset") is not None
    n_rows = int(_open(path)["info"].attrs["rows"])
    out = []
    for tile_id in tile_ids:
        try:
            z, x = (int(p) for p in tile_id.split(".")[1:3])
        except ValueError:
            out.append((tile_id, {"error": f"Bad tile id {tile_id}"}))
            continue
        dense = np.zeros((len(LOGO_LETTERS), TILE_BINS))
        error = None
        for row_block in range(-(-n_rows // BLOCK_ROWS)):
            tile, arrays = _tile_arrays(path, z, x, row_block, None, in_reference)
            if arrays is None:
                error = tile
                break
            dense += _logo_counts(arrays, tile["validBins"])
        if error is not None:
            out.append((tile_id, error))
            continue
        # Only gaps means nothing is aligned there (a reference base in no block):
        # no letters, as coarser levels have none.
        dense[:, dense[1:].sum(axis=0) == 0] = 0
        out.append(
            (
                tile_id,
                {
                    "dense": _b64(dense.astype(np.float32).ravel()),
                    "dtype": "float32",
                    "shape": [len(LOGO_LETTERS), TILE_BINS],
                },
            )
        )
    return out


def logo_tile_functions(path, genome=None):
    """Tile functions of the alignment's sequence logo; `genome` as for tile_functions."""
    return {
        "tileset_info": lambda: logo_tileset_info(path, genome),
        "tiles": lambda tile_ids: logo_tiles(path, tile_ids, genome),
    }


def tile_functions(path, genome=None):
    """`genome`: added to the tileset info; see tileset_info."""
    return {
        "tileset_info": lambda: tileset_info(path, genome),
        "tiles": lambda tile_ids: tiles(path, tile_ids),
    }
