"""Pre-aggregated multiple sequence alignments for the higlass-msa track.

``build_msa`` turns a MAF file into one HDF5 file holding every zoom level the track
can ask for, so serving a tile is a slice of a stored array and nothing more.

Layout of the file, named as in clodius multivec files so the same tools can find
their way around it (``alignment`` stands in for a chromosome name)::

    info                       attrs: format, tile-size, rows, columns
    info/row_infos             JSON list of row names, one per row of the alignment
    chroms/name, chroms/length one pseudo-chromosome, "alignment", as wide as the MSA
    resolutions/1/values/alignment
                               (rows, columns) uint8 cell bytes: low 3 bits symbol,
                               bit 3 = differs from the column's consensus
    resolutions/<r>/values/alignment
                               (rows, bins, 3) uint8 mean RGB of the cells in each bin
    resolutions/<r>/peak/alignment
                               (rows, bins, 4) uint8 RGB of the bin's worst 4-column
                               stretch, A = that stretch's mismatch rate. Not stored at
                               r = 4, where each bin is its own worst stretch: see
                               ``peak_of``
    resolutions/<r>/stats/alignment
                               (rows, bins, 2) uint8 non-gap fraction and mismatch
                               rate, for tooltips
    reference/                 attrs: name (e.g. hg38.chr22), species, row, length.
                               Where the reference sequence (the first sequence of the
                               first block) sits in the alignment, as runs of
                               consecutive reference bases in consecutive columns:
    reference/ref_start        (runs,) int64, sorted
    reference/column_start     (runs,) int64
    reference/length           (runs,) int64
                               Reference bases in no block, and columns where the
                               reference has a gap, are in no run.

for every resolution r = 4, 16, 64, ... up to the first one whose 256 bins span the
whole alignment. Unlike multivec, arrays are rows first, (rows, bins, ...), because
that is how the track's tiles are laid out, and levels step 4x rather than 2x.

Colors are the track's palette (``src/palette.js`` in higlass-msa); the two must
change together.

Each level is the exact average of the level below it, four bins at a time, so
zooming out is a downsample of what the raw level shows. Means are kept as uint8, so
each level adds at most half a unit of rounding.
"""

import json
import logging
import math
import os.path as op
import shutil

import h5py
import numpy as np

logger = logging.getLogger(__name__)

FORMAT = "higlass-msa/2"
CHROM = "alignment"
#: Where each field of a level lives under resolutions/<r>/. The raw cells are level
#: 1's values, the mean color every coarser level's.
FIELD_GROUPS = {"raw": "values", "mean": "values", "peak": "peak", "stats": "stats"}


def dataset_path(resolution, field):
    return f"resolutions/{resolution}/{FIELD_GROUPS[field]}/{CHROM}"


class Level:
    """The fields of one resolution, by name: level["mean"] is its mean-color array."""

    def __init__(self, f, resolution):
        self.f = f
        self.resolution = resolution
        self.fields = [n for n in ("mean", "peak", "stats") if dataset_path(resolution, n) in f]

    def __getitem__(self, field):
        return self.f[dataset_path(self.resolution, field)]

    def __contains__(self, field):
        return field in self.fields

    def __iter__(self):
        return iter(self.fields)


def file_resolutions(f):
    return sorted(int(r) for r in f["resolutions"])


def row_names(f):
    return json.loads(f["info"]["row_infos"][()])
TILE_BINS = 256
BLOCK_ROWS = 256
PEAK_WIDTH = 4

SYMBOLS = "ACGTN-"
GAP_SYMBOL = 5
BASE_SYMBOLS = 4
MISMATCH_BIT = 8

# Must match PALETTE_RGB in higlass-msa/src/palette.js.
MATCH_RGB = [
    (214, 240, 214),
    (228, 236, 250),
    (250, 238, 210),
    (250, 222, 222),
    (232, 232, 232),
    (248, 248, 248),
    (255, 255, 255),
    (255, 255, 255),
]
MISMATCH_RGB = [
    (46, 160, 67),
    (40, 110, 220),
    (235, 150, 20),
    (215, 45, 45),
    (120, 120, 120),
    (248, 248, 248),
    (255, 255, 255),
    (255, 255, 255),
]

#: RGB of every possible cell byte (16 = 8 symbols x matches / differs).
CELL_RGB = np.array(MATCH_RGB + MISMATCH_RGB, dtype=np.float64)

#: ASCII -> symbol code. Anything that is not a base or a gap is N.
SYMBOL_OF_ASCII = np.full(256, 4, dtype=np.uint8)
for _code, _chars in enumerate(["Aa", "Cc", "Gg", "Tt"]):
    for _c in _chars:
        SYMBOL_OF_ASCII[ord(_c)] = _code
for _c in "-.":
    SYMBOL_OF_ASCII[ord(_c)] = GAP_SYMBOL


def resolutions(columns):
    out = [1]
    while out[-1] * TILE_BINS < columns:
        out.append(out[-1] * 4)
    return out


def species_of(src):
    """``hg38.chr1`` -> ``hg38``: one row per species, as UCSC multiz alignments have."""
    return src.split(".", 1)[0]


def _maf_blocks(path):
    """Yield each alignment block as a list of (src, start, strand, src_size, text)."""
    block = []
    with open(path, "rb") as handle:
        for line in handle:
            if line.startswith(b"s "):
                parts = line.split()
                block.append((parts[1].decode(), int(parts[2]), parts[4], int(parts[5]), parts[6]))
            elif line.startswith(b"a"):
                if block:
                    yield block
                block = []
        if block:
            yield block


def scan_maf(path):
    """First pass: the rows, in order of first appearance, and the total width."""
    rows = {}
    columns = 0
    for block in _maf_blocks(path):
        columns += len(block[0][-1])
        for src, *_ in block:
            rows.setdefault(species_of(src), len(rows))
    return list(rows), columns


class ReferenceRuns:
    """Collects where the reference sequence's bases sit in the alignment's columns.

    The reference is the first sequence of the first block (hg38.chr22 in a UCSC
    multiz file); it must be on the + strand, as the reference of a MAF file is.
    """

    def __init__(self):
        self.name = None
        self.length = None
        self.ref_start, self.column_start, self.length_of = [], [], []
        #: Why there can be no table, once known.
        self.problem = None

    def add(self, block, column):
        """`block` as from _maf_blocks, starting at alignment column `column`."""
        if self.name is None:
            self.name, _, _, self.length, _ = block[0]
        if self.problem:
            return
        for src, start, strand, _, text in block:
            if src != self.name:
                continue
            if strand != b"+":
                self.problem = f"reference {src} is on the - strand at {start}"
                return
            aligned = np.frombuffer(text, dtype=np.uint8) != ord("-")
            edges = np.flatnonzero(np.diff(np.concatenate([[False], aligned, [False]]).astype(np.int8)))
            run_starts, run_ends = edges[::2], edges[1::2]
            before = np.concatenate([[0], np.cumsum(aligned)])
            self.column_start.append(column + run_starts)
            self.ref_start.append(start + before[run_starts])
            self.length_of.append(run_ends - run_starts)
            return

    def arrays(self):
        """(ref_start, column_start, length), with runs that continue each other merged."""
        if not self.ref_start:
            return (np.zeros(0, dtype=np.int64),) * 3
        ref, col, length = (np.concatenate(a).astype(np.int64) for a in (self.ref_start, self.column_start, self.length_of))
        joins = (ref[:-1] + length[:-1] == ref[1:]) & (col[:-1] + length[:-1] == col[1:])
        first = np.concatenate([[True], ~joins])
        group = np.cumsum(first) - 1
        merged_length = np.bincount(group, weights=length).astype(np.int64)
        return ref[first], col[first], merged_length

    def check(self):
        """Raises ValueError if no table can be made: the reference is on the - strand
        somewhere, or its blocks overlap or are out of order."""
        if not self.problem and self.ref_start:
            ref = np.concatenate(self.ref_start)
            ends = ref + np.concatenate(self.length_of)
            if (ref[1:] < ends[:-1]).any():
                self.problem = f"blocks are not in {self.name} order"
        if self.problem:
            raise ValueError(self.problem)

    def write(self, out):
        self.check()
        if "reference" in out:
            del out["reference"]
        group = out.create_group("reference")
        group.attrs.update(
            {"name": self.name, "species": species_of(self.name), "row": 0, "length": int(self.length)}
        )
        for name, data in zip(("ref_start", "column_start", "length"), self.arrays()):
            group.create_dataset(name, data=data, compression="lzf", chunks=True if len(data) else None)


def _with_consensus(cells):
    """Set the mismatch bit on bases that differ from their column's most common base."""
    counts = np.stack([(cells == s).sum(axis=0) for s in range(BASE_SYMBOLS)])
    consensus = counts.argmax(axis=0).astype(np.uint8)
    differs = (cells < BASE_SYMBOLS) & (cells != consensus[None, :])
    return cells | (differs.astype(np.uint8) * MISMATCH_BIT)


def _write_raw(maf_path, out, row_of, n_rows, columns, chunk_columns, reference):
    raw = out[dataset_path(1, "raw")]
    pending = []
    pending_columns = 0
    written = 0

    def flush():
        nonlocal pending, pending_columns, written
        if not pending_columns:
            return
        cells = _with_consensus(np.concatenate(pending, axis=1))
        raw[:, written : written + cells.shape[1]] = cells
        written += cells.shape[1]
        pending = []
        pending_columns = 0

    for block in _maf_blocks(maf_path):
        width = len(block[0][-1])
        reference.add(block, written + pending_columns)
        cells = np.full((n_rows, width), GAP_SYMBOL, dtype=np.uint8)
        seen = set()
        for src, *_, text in block:
            row = row_of[species_of(src)]
            # A species can appear twice in a block (paralogs); the first copy wins.
            if row in seen:
                continue
            seen.add(row)
            cells[row] = SYMBOL_OF_ASCII[np.frombuffer(text, dtype=np.uint8)]
        pending.append(cells)
        pending_columns += width
        if pending_columns >= chunk_columns:
            flush()
    flush()
    assert written == columns, (written, columns)


def _valid_columns(resolution, start_bin, n_bins, columns):
    """How many real alignment columns each bin covers; only the last bin is short."""
    starts = (np.arange(start_bin, start_bin + n_bins) * resolution).astype(np.int64)
    return np.clip(columns - starts, 0, resolution).astype(np.float64)


def _level_from_raw(raw, n_rows, columns, start, stop):
    """Bins of PEAK_WIDTH columns, averaged straight from the cells."""
    cells = raw[:, start:stop]
    width = cells.shape[1]
    padded = math.ceil(width / PEAK_WIDTH) * PEAK_WIDTH
    valid = np.zeros((1, padded), dtype=np.float64)
    valid[0, :width] = 1
    rgb = np.zeros((n_rows, padded, 3), dtype=np.float64)
    rgb[:, :width] = CELL_RGB[cells]
    symbol = np.full((n_rows, padded), GAP_SYMBOL, dtype=np.uint8)
    symbol[:, :width] = cells & 7
    differs = np.zeros((n_rows, padded), dtype=bool)
    differs[:, :width] = (cells & MISMATCH_BIT) > 0

    bins = padded // PEAK_WIDTH
    shape = (n_rows, bins, PEAK_WIDTH)
    count = valid.reshape(1, bins, PEAK_WIDTH).sum(axis=2)
    mean = (rgb * valid[..., None]).reshape(*shape, 3).sum(axis=2) / count[..., None]
    non_gap = ((symbol != GAP_SYMBOL) & (valid > 0)).reshape(shape).sum(axis=2)
    mismatches = differs.reshape(shape).sum(axis=2)
    rate = np.divide(mismatches, non_gap, out=np.zeros(non_gap.shape), where=non_gap > 0)
    return _pack(mean, mean, rate, non_gap / count, rate)


def peak_of(mean, stats):
    """The peak of a level that stores none: its bins are PEAK_WIDTH wide, so a bin is
    its own worst stretch. RGB is the mean and A is the mismatch rate."""
    return np.concatenate([mean, stats[..., 1:2]], axis=-1)


def _read_peak(group, rows, start, stop):
    if "peak" in group:
        return group["peak"][rows, start:stop]
    return peak_of(group["mean"][rows, start:stop], group["stats"][rows, start:stop])


def _level_from_child(child, n_rows, columns, child_resolution, start_bin, stop_bin):
    """Four child bins per bin. `start_bin` and `stop_bin` count child bins."""
    mean_c = child["mean"][:, start_bin:stop_bin].astype(np.float64)
    peak_c = _read_peak(child, slice(None), start_bin, stop_bin).astype(np.float64)
    stats_c = child["stats"][:, start_bin:stop_bin].astype(np.float64) / 255
    n_child = stop_bin - start_bin
    padded = math.ceil(n_child / 4) * 4
    if padded != n_child:
        pad = ((0, 0), (0, padded - n_child), (0, 0))
        mean_c, peak_c, stats_c = (np.pad(a, pad) for a in (mean_c, peak_c, stats_c))

    weight = np.zeros(padded)
    weight[:n_child] = _valid_columns(child_resolution, start_bin, n_child, columns)
    bins = padded // 4
    w = weight.reshape(1, bins, 4)
    total = w.sum(axis=2)

    mean = (mean_c.reshape(n_rows, bins, 4, 3) * w[..., None]).sum(axis=2) / total[..., None]
    non_gap_c = stats_c[..., 0].reshape(n_rows, bins, 4) * w
    mismatch_c = stats_c[..., 1].reshape(n_rows, bins, 4) * non_gap_c
    non_gap = non_gap_c.sum(axis=2)
    rate = np.divide(mismatch_c.sum(axis=2), non_gap, out=np.zeros(non_gap.shape), where=non_gap > 0)

    # The worst 4-column stretch of the bin is the worst of its children's. Ties go to
    # the first child, as argmax does.
    peak_alpha = peak_c[..., 3].reshape(n_rows, bins, 4)
    worst = peak_alpha.argmax(axis=2)
    peak_rgb = np.take_along_axis(peak_c[..., :3].reshape(n_rows, bins, 4, 3), worst[..., None, None], axis=2)[:, :, 0]
    peak_rate = np.take_along_axis(peak_alpha, worst[..., None], axis=2)[..., 0] / 255
    # No mismatch anywhere: there is nothing to emphasise, so the peak is the mean.
    none = peak_rate == 0
    peak_rgb[none] = mean[none]
    return _pack(mean, peak_rgb, peak_rate, non_gap / total, rate)


def _pack(mean, peak_rgb, peak_rate, non_gap_fraction, rate):
    to_byte = lambda a: np.clip(np.rint(a), 0, 255).astype(np.uint8)  # noqa: E731
    return {
        "mean": to_byte(mean),
        "peak": np.concatenate([to_byte(peak_rgb), to_byte(255 * peak_rate)[..., None]], axis=2),
        "stats": np.stack([to_byte(255 * non_gap_fraction), to_byte(255 * rate)], axis=2),
    }


def _create_level(out, resolution, n_rows, n_bins):
    chunk_rows = min(n_rows, BLOCK_ROWS)
    # The finest level's peak is its mean plus its rate, both stored anyway, and it is
    # the largest level: leaving it out saves 4 of every 9 bytes there.
    fields = (("mean", 3), ("stats", 2)) if resolution == PEAK_WIDTH else (("mean", 3), ("peak", 4), ("stats", 2))
    for name, depth in fields:
        out.create_dataset(
            dataset_path(resolution, name),
            shape=(n_rows, n_bins, depth),
            dtype=np.uint8,
            chunks=(chunk_rows, min(n_bins, TILE_BINS), depth),
            compression="lzf",
        )
    return Level(out, resolution)


def _write_header(out, names, columns):
    info = out.create_group("info")
    info.attrs.update({"format": FORMAT, "tile-size": TILE_BINS, "rows": len(names), "columns": columns})
    info.create_dataset("row_infos", data=json.dumps(names))
    chroms = out.create_group("chroms")
    chroms.create_dataset("name", data=np.array([CHROM], dtype="S"))
    chroms.create_dataset("length", data=np.array([columns], dtype=np.int64))


#: Stored bytes per alignment cell before compression: 1 raw, 5/4 at resolution 4,
#: then 9 bytes per bin for every coarser level, a geometric series summing to 3/4.
BYTES_PER_CELL = 1 + 5 / 4 + 3 / 4
#: lzf leaves about half of it on alignment data; assume a bit worse.
COMPRESSED_FRACTION = 0.6
#: Never leave the disk with less than this.
DISK_MARGIN = 10 * 2**30


def estimated_size(rows, columns):
    return int(rows * columns * BYTES_PER_CELL * COMPRESSED_FRACTION)


def build_msa(maf_path, output_path, chunk_columns=1 << 18, check_space=True):
    """Aggregate a MAF file into the HDF5 layout described in this module's docstring."""
    names, columns = scan_maf(maf_path)
    n_rows = len(names)
    row_of = {name: i for i, name in enumerate(names)}
    levels = resolutions(columns)
    estimate = estimated_size(n_rows, columns)
    logger.info(
        "%d rows x %d columns, resolutions %s, about %.1f GB", n_rows, columns, levels, estimate / 2**30
    )
    if check_space:
        free = shutil.disk_usage(op.dirname(op.abspath(output_path))).free
        if free - estimate < DISK_MARGIN:
            raise OSError(
                f"{output_path} needs about {estimate / 2**30:.0f} GB and would leave "
                f"{(free - estimate) / 2**30:.0f} GB free; refusing to go below {DISK_MARGIN / 2**30:.0f} GB"
            )

    with h5py.File(output_path, "w") as out:
        _write_header(out, names, columns)
        out.create_dataset(
            dataset_path(1, "raw"),
            shape=(n_rows, columns),
            dtype=np.uint8,
            chunks=(min(n_rows, BLOCK_ROWS), min(columns, TILE_BINS)),
            compression="lzf",
        )
        reference = ReferenceRuns()
        _write_raw(maf_path, out, row_of, n_rows, columns, chunk_columns, reference)
        try:
            reference.write(out)
        except ValueError as ex:
            # Only reference coordinates need the table; columns work without it.
            logger.warning("no reference table: %s", ex)

        # Chunks are whole multiples of 4 bins, so no bin straddles two chunks.
        step = (chunk_columns // 4) * 4
        previous = None
        for resolution in levels[1:]:
            n_bins = math.ceil(columns / resolution)
            group = _create_level(out, resolution, n_rows, n_bins)
            if previous is None:
                for start in range(0, columns, step):
                    stop = min(columns, start + step)
                    level = _level_from_raw(out[dataset_path(1, "raw")], n_rows, columns, start, stop)
                    for name in group:
                        group[name][:, start // 4 : start // 4 + level[name].shape[1]] = level[name]
            else:
                child_bins = previous["mean"].shape[1]
                child_resolution = resolution // 4
                for start in range(0, child_bins, step):
                    stop = min(child_bins, start + step)
                    level = _level_from_child(previous, n_rows, columns, child_resolution, start, stop)
                    for name, data in level.items():
                        group[name][:, start // 4 : start // 4 + data.shape[1]] = data
            previous = group
            logger.info("resolution %d: %d bins", resolution, n_bins)
    return {"rows": n_rows, "columns": columns, "resolutions": levels}


def add_reference(maf_path, output_path):
    """Add (or replace) the reference table of a file built from `maf_path`, without
    rebuilding anything else. One pass over the MAF file."""
    reference = ReferenceRuns()
    column = 0
    for block in _maf_blocks(maf_path):
        reference.add(block, column)
        column += len(block[0][-1])
    with h5py.File(output_path, "r+") as out:
        columns = int(out["info"].attrs["columns"])
        if column != columns:
            raise ValueError(f"{maf_path} has {column} columns but {output_path} has {columns}")
        reference.write(out)
    return {"name": reference.name, "length": int(reference.length), "runs": len(reference.arrays()[0])}
