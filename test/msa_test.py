import base64
import gzip
import shutil

import h5py
import numpy as np
import pytest

from clodius.msa import (
    GAP_SYMBOL,
    LETTER_OF_CELL,
    LETTERS,
    MISMATCH_BIT,
    build_msa,
    dataset_path,
    file_resolutions,
    add_reference,
    row_names,
    stored_resolutions,
)
from clodius import msa
from clodius.tiles import msa as ctm

# Three species over two blocks; "dog" is missing from the second block, and the
# columns run past one 4-column bin so the last bin of every level is short.
MAF = """##maf version=1
a score=1
s human.chr1 0 10 + 100 ACGTACGTAC
s mouse.chr1 0 10 + 100 ACGAACGTA-
s dog.chr1   0 10 + 100 TCGTNCGTAC

a score=2
s human.chr1 10 7 + 100 GGGcccA
s mouse.chr1 10 7 + 100 GGGTCCA
s mouse.chr9 50 7 + 100 AAAAAAA
"""


@pytest.fixture(scope="module")
def built(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("msa")
    maf = tmp / "toy.maf"
    maf.write_text(MAF)
    out = tmp / "toy.msa.h5"
    build_msa(str(maf), str(out), chunk_columns=8)
    return str(out)


@pytest.fixture(scope="module")
def wide(tmp_path_factory):
    """Random blocks wide enough for three levels, with a short last bin in each."""
    rng = np.random.default_rng(1)
    names = ["a", "b", "c", "d", "e"]
    lines = ["##maf version=1"]
    for block in range(60):
        width = int(rng.integers(50, 200))
        base = rng.choice(list("ACGT"), width)
        lines.append("a score=0")
        for name in names:
            if rng.random() < 0.2:
                continue
            seq = base.copy()
            flip = rng.random(width) < 0.1
            seq[flip] = rng.choice(list("ACGT-N"), flip.sum())
            lines.append(f"s {name}.x 0 {width} + 1000 {''.join(seq)}")
        lines.append("")
    # Odd width, so the last bin of every level is short.
    lines += ["a score=0", "s a.x 0 5 + 1000 ACGTA", "s b.x 0 5 + 1000 TTTTT", ""]
    tmp = tmp_path_factory.mktemp("msa_wide")
    maf = tmp / "wide.maf"
    maf.write_text("\n".join(lines))
    out = tmp / "wide.msa.h5"
    build_msa(str(maf), str(out), chunk_columns=1000)
    return str(out)


def test_raw_cells_and_consensus(built):
    with h5py.File(built) as f:
        assert row_names(f) == ["human", "mouse", "dog"]
        raw = f[dataset_path(1, "raw")][:]
    assert raw.shape == (3, 17)
    # Column 0: A, A, T -> consensus A, so only dog differs.
    assert list(raw[:, 0]) == [0, 0, 3 | MISMATCH_BIT]
    # Dog is not in the second block, so it is all gap there.
    assert (raw[2, 10:] == GAP_SYMBOL).all()
    # Lower case is the same base; the second mouse copy (chr9) is ignored.
    assert list(raw[1, 10:13] & 7) == [2, 2, 2]
    # N never counts as a mismatch.
    assert raw[2, 4] == 4


def decode(tile, name, dtype=np.uint8):
    return np.frombuffer(base64.b64decode(tile[name]), dtype=dtype)


def true_shares(cells):
    """Letter shares out of 255 of each row of `cells` (rows, columns), exactly."""
    counts = np.stack([(LETTER_OF_CELL[cells] == k).sum(axis=1) for k in range(len(LETTERS))], axis=-1)
    total = counts.sum(axis=-1, keepdims=True)
    return np.divide(255.0 * counts, total, out=np.zeros(counts.shape), where=total > 0)


def letters_of(tile, rows):
    return decode(tile, "letters").reshape(rows, 256, len(LETTERS))


def test_levels_are_counts_of_the_raw_cells(wide):
    with h5py.File(wide) as f:
        raw = f[dataset_path(1, "raw")][:]
        columns = raw.shape[1]
        assert file_resolutions(f) == [1, 4, 16, 64]
        assert stored_resolutions(f) == [64]
        assert columns % 64 != 0
        stored = f[dataset_path(64, "letters")][:]
    assert stored.shape[1:] == (-(-columns // 64), len(LETTERS))
    # Stored or counted as served, every level holds the letters of its cells. Shares
    # are rounded once per level: 4 and 16 straight from the cells, 64 through two
    # levels in memory.
    for z, resolution, tolerance in [(2, 4, 0.5), (1, 16, 0.5), (0, 64, 1.5)]:
        for x in range(-(-columns // (resolution * 256))):
            (_, tile) = ctm.tiles(wide, [f"x.{z}.{x}.0.u"])[0]
            letters = letters_of(tile, raw.shape[0])
            for i in range(tile["validBins"]):
                b = x * 256 + i
                truth = true_shares(raw[:, b * resolution : (b + 1) * resolution])
                assert np.abs(letters[:, i] - truth).max() <= tolerance + 1e-9, (resolution, b)
                if resolution == 64:
                    assert (letters[:, i] == stored[:, b]).all()


def test_summary_of_letters():
    # Two matching A, one differing C, one gap.
    counts = np.zeros(len(LETTERS))
    counts[[LETTERS.index("A"), LETTERS.index("C*"), LETTERS.index("-")]] = [2, 1, 1]
    mean, fraction, rate = msa.summary(counts)
    expected = (2 * msa.CELL_RGB[0] + msa.CELL_RGB[1 | MISMATCH_BIT] + msa.CELL_RGB[GAP_SYMBOL]) / 4
    assert np.allclose(mean, expected)
    assert fraction == 0.75 and np.isclose(rate, 1 / 3)
    # No letters at all looks like a gap.
    mean, fraction, rate = msa.summary(np.zeros(len(LETTERS)))
    assert (mean == msa.CELL_RGB[GAP_SYMBOL]).all() and fraction == 0 and rate == 0


def test_tiles(wide):
    info = ctm.tileset_info(wide)
    rows, columns = info["shape"]
    assert info["resolutions"] == [1, 4, 16, 64]
    # z counts from the coarsest level, as HiGlass does.
    (_, raw_tile), (_, overview) = ctm.tiles(wide, ["x.3.1.0.u", "x.0.0.0.u"])
    assert raw_tile["kind"] == "raw" and raw_tile["startColumn"] == 256
    data = decode(raw_tile, "data").reshape(rows, 256)
    with h5py.File(wide) as f:
        assert (data == f[dataset_path(1, "raw")][:, 256:512]).all()
        letters = f[dataset_path(64, "letters")][:]
    assert overview["kind"] == "overview" and overview["resolution"] == 64
    assert overview["validBins"] == -(-columns // 64)
    tile_letters = letters_of(overview, rows)
    assert (tile_letters[:, : overview["validBins"]] == letters).all()
    assert (tile_letters[:, overview["validBins"] :] == 0).all()
    assert decode(overview, "peak").size == rows * 256 * 4
    assert set(overview) >= {"letters", "peak"} and not {"mean", "stats"} & set(overview)
    assert info["letters"] == LETTERS


def test_sorted_tiles_follow_the_order(built):
    # Column 0 is A, A, T: the T row (dog) sorts last.
    (_, order), (_, tile) = ctm.tiles(built, ["x.order.c0", "x.0.0.0.c0"])
    assert list(decode(order, "order", np.int32)) == [0, 1, 2]
    (_, order) = ctm.tiles(built, ["x.order.c4"])[0]
    # Column 4: A, A, N -> N (4) after the A rows.
    assert list(decode(order, "order", np.int32)) == [0, 1, 2]
    (_, order) = ctm.tiles(built, ["x.order.c9"])[0]
    # Column 9: C, gap, C -> the gap row (mouse) sinks to the bottom.
    assert list(decode(order, "order", np.int32)) == [0, 2, 1]
    (_, tile) = ctm.tiles(built, ["x.0.0.0.c9"])[0]
    data = decode(tile, "data").reshape(3, 256)
    assert (data[2, 9] & 7) == GAP_SYMBOL


def test_bad_ids_are_errors(built):
    for tile_id in ["x.9.0.0.u", "x.0.5.0.u", "x.0.0.1.u", "x.0.0.0.c999", "x.order.c999", "x.0.0.0.zz"]:
        assert "error" in ctm.tiles(built, [tile_id])[0][1], tile_id


def test_finest_level_peak_is_mean_and_rate(wide):
    rows = ctm.tileset_info(wide)["shape"][0]
    with h5py.File(wide) as f:
        raw = f[dataset_path(1, "raw")][:, : 256 * 4]
    # z = 2 is resolution 4 when the levels are 1, 4, 16, 64: each bin is its own
    # worst stretch, so its peak is its mean color and mismatch rate.
    (_, tile) = ctm.tiles(wide, ["x.2.0.0.u"])[0]
    peak = decode(tile, "peak").reshape(rows, 256, 4).astype(np.float64)
    for b in range(tile["validBins"]):
        cells = raw[:, b * 4 : (b + 1) * 4]
        mean, _, rate = msa.summary(true_shares(cells))
        assert np.abs(peak[:, b, :3] - mean).max() <= 0.5 + 1e-9
        assert np.abs(peak[:, b, 3] - 255 * rate).max() <= 0.5 + 1e-9


def test_gzipped_maf(tmp_path, wide):
    maf = tmp_path / "wide.maf.gz"
    plain = wide.replace(".msa.h5", ".maf")
    with open(plain, "rb") as src, gzip.open(maf, "wb") as dst:
        dst.write(src.read())
    out = tmp_path / "from_gz.msa.h5"
    build_msa(str(maf), str(out), chunk_columns=1000)
    with h5py.File(wide) as a, h5py.File(out) as b:
        for path in (dataset_path(1, "raw"), dataset_path(64, "letters"), dataset_path(64, "peak")):
            assert (a[path][:] == b[path][:]).all()
        assert b[dataset_path(1, "raw")].compression == "gzip"


def test_multivec_style_names(wide):
    with h5py.File(wide) as f:
        assert f["info"].attrs["tile-size"] == 256
        assert list(f["chroms"]["name"][:]) == [b"alignment"]
        assert int(f["chroms"]["length"][0]) == f["info"].attrs["columns"]
        assert set(f["resolutions"]) == {"1", "64"}
        assert set(f["resolutions/64"]) == {"values", "peak"}


@pytest.fixture(scope="module")
def with_reference(tmp_path_factory):
    """Blocks with gaps in the reference ("ref") and reference stretches in no block.
    Also returns column_of[position] (-1 if unaligned), found by walking the MAF."""
    rng = np.random.default_rng(7)
    length = 6000
    column_of = np.full(length, -1)
    lines = ["##maf version=1"]
    position, column = 0, 0
    while True:
        position += int(rng.integers(0, 60))  # reference bases in no block
        width = int(rng.integers(20, 120))
        ref = rng.choice(list("ACGT"), width)
        ref[rng.random(width) < 0.15] = "-"
        bases = int((ref != "-").sum())
        if position + bases > length:
            break
        for i in np.flatnonzero(ref != "-"):
            column_of[position + int((ref[:i] != "-").sum())] = column + i
        lines += ["a score=0", f"s ref.chr1 {position} {bases} + {length} {''.join(ref)}"]
        for name in ["b", "c"]:
            seq = rng.choice(list("ACGT-"), width)
            lines.append(f"s {name}.x 0 {width} + 1000 {''.join(seq)}")
        lines.append("")
        position += bases
        column += width
    tmp = tmp_path_factory.mktemp("msa_ref")
    maf = tmp / "ref.maf"
    maf.write_text("\n".join(lines))
    out = tmp / "ref.msa.h5"
    build_msa(str(maf), str(out), chunk_columns=500)
    return str(out), str(maf), column_of


def test_reference_table(with_reference, tmp_path):
    path, maf, column_of = with_reference
    reference = ctm._reference(path)
    assert reference.name == "ref.chr1" and reference.length == len(column_of)
    assert (reference.columns_of(np.arange(len(column_of))) == column_of).all()
    # add_reference on a copy without the table rebuilds the same one.
    copy = tmp_path / "copy.h5"
    copy.write_bytes(open(path, "rb").read())
    with h5py.File(copy, "r+") as f:
        del f["reference"]
    add_reference(maf, str(copy))
    with h5py.File(path) as a, h5py.File(copy) as b:
        for name in ("ref_start", "column_start", "length"):
            assert (a["reference"][name][:] == b["reference"][name][:]).all()


def test_reference_tiles(with_reference):
    path, _, column_of = with_reference
    info = ctm.tileset_info(path)
    assert info["reference"]["resolutions"] == [1, 4, 16, 64]
    with h5py.File(path) as f:
        raw = f[dataset_path(1, "raw")][:]
    rows = raw.shape[0]

    # z = 3 is resolution 1: one cell per reference base, blank where unaligned.
    (_, tile) = ctm.tiles(path, ["x.3.1.0.u.r"])[0]
    assert tile["coordinates"] == "reference" and tile["startColumn"] == 256
    data = decode(tile, "data").reshape(rows, 256)
    cols = column_of[256:512]
    assert (data[:, cols >= 0] == raw[:, cols[cols >= 0]]).all()
    assert (data[:, cols < 0] == GAP_SYMBOL).all()

    # Up to EXACT_RESOLUTION: the letters of the aligned bases' cells; none where
    # no base of the bin is aligned.
    for z, resolution in [(2, 4), (1, 16), (0, 64)]:
        (_, tile) = ctm.tiles(path, [f"x.{z}.0.0.u.r"])[0]
        assert tile["resolution"] == resolution
        letters = letters_of(tile, rows)
        for b in range(tile["validBins"]):
            cols = column_of[np.arange(b * resolution, min((b + 1) * resolution, len(column_of)))]
            expected = true_shares(raw[:, cols[cols >= 0]])
            assert np.abs(letters[:, b] - expected).max() <= 0.5 + 1e-9, (resolution, b)


def test_reference_tiles_from_a_stored_level(with_reference, monkeypatch, tmp_path):
    """Past EXACT_RESOLUTION, each stored bin counts by how many of its columns fall
    between the reference bin's first aligned base and the next bin's. Built storing
    every level, as files from before FIRST_STORED were, which must still serve."""
    _, maf, column_of = with_reference
    monkeypatch.setattr(msa, "FIRST_STORED", 4)
    path = str(tmp_path / "all_levels.msa.h5")
    build_msa(maf, path, chunk_columns=500)
    with h5py.File(path) as f:
        assert stored_resolutions(f) == [4, 16, 64]
    monkeypatch.setattr(ctm, "EXACT_RESOLUTION", 4)
    (_, tile) = ctm.tiles(path, ["x.1.0.0.u.r"])[0]
    assert tile["resolution"] == 16
    with h5py.File(path) as f:
        child = f[dataset_path(4, "letters")][:].astype(np.float64)
    rows = child.shape[0]
    letters = letters_of(tile, rows)
    edges = ctm._reference(path).column_edges(np.minimum(np.arange(257) * 16, len(column_of)))
    for b in range(tile["validBins"]):
        if edges[b] == edges[b + 1]:
            assert (letters[:, b] == 0).all()
            continue
        columns = np.arange(edges[b], edges[b + 1])
        counts = child[:, columns // 4].sum(axis=1)
        expected = 255 * counts / counts.sum(axis=-1, keepdims=True)
        assert np.abs(letters[:, b] - expected).max() <= 0.5 + 1e-9, b


def test_reference_sort_and_errors(with_reference):
    path, _, column_of = with_reference
    position = int(np.flatnonzero(column_of >= 0)[10])
    unaligned = int(np.flatnonzero(column_of < 0)[0])
    (_, by_position), (_, by_column) = ctm.tiles(path, [f"x.order.c{position}.r", f"x.order.c{column_of[position]}"])
    assert by_position["order"] == by_column["order"]
    assert "error" in ctm.tiles(path, [f"x.order.c{unaligned}.r"])[0][1]
    assert "error" in ctm.tiles(path, [f"x.3.0.0.c{unaligned}.r"])[0][1]
    assert "error" in ctm.tiles(path, ["x.9.0.0.u.r"])[0][1]


def test_no_reference_table_without_a_clean_reference(wide):
    # Every block of `wide` starts at 0, so its reference overlaps itself.
    with h5py.File(wide) as f:
        assert "reference" not in f
    assert "reference" not in ctm.tileset_info(wide)
    assert "error" in ctm.tiles(wide, ["x.0.0.0.u.r"])[0][1]
    assert "error" in ctm.tiles(wide, ["x.order.c0.r"])[0][1]


def test_genome_offset(with_reference, wide):
    path, _, column_of = with_reference
    length = len(column_of)
    assert ctm.reference_species(path) == "ref"
    assert ctm.reference_species(wide) is None
    genome = [("chr0", 1000), ("chr1", length), ("chr2", 50)]
    assert ctm.genome_offset(path, genome) == 1000
    assert ctm.genome_offset(path, [("chr1", length)]) == 0
    with pytest.raises(ValueError, match="6,000 bases long in the alignment .* but 5,999 in ref's"):
        ctm.genome_offset(path, [("chr1", length - 1)], assembly="ref")
    with pytest.raises(ValueError, match="not in"):
        ctm.genome_offset(path, [("chr2", length)])
    with pytest.raises(ValueError, match="no reference table"):
        ctm.genome_offset(wide, genome)


def test_default_chromsizes_put_chrm_after_chry():
    chromsizes = msa.assembly_chromsizes("hg38")
    names = [name for name, _ in chromsizes]
    assert names[22:25] == ["chrX", "chrY", "chrM"]
    assert sum(length for _, length in chromsizes[:24]) == 3088269832
    assert msa.assembly_chromsizes("not-an-assembly") is None


def test_genome_chromsizes(with_reference, tmp_path):
    path, _, column_of = with_reference
    # "ref" is no assembly negspy knows, so nothing was stored when it was built.
    assert ctm.genome_chromsizes(path, "not-an-assembly") is None
    assert ctm.genome_chromsizes(path, "hg38") == msa.assembly_chromsizes("hg38")

    copy = tmp_path / "stored.h5"
    shutil.copy(path, copy)
    genome = [("chr0", 1000), ("chr1", len(column_of))]
    with h5py.File(copy, "r+") as f:
        chroms = f["reference"].create_group("chroms")
        chroms.create_dataset("name", data=np.array([c for c, _ in genome], dtype="S"))
        chroms.create_dataset("length", data=np.array([n for _, n in genome], dtype=np.int64))
    # What the file holds wins over the assembly's.
    assert ctm.genome_chromsizes(str(copy), "hg38") == genome
    assert ctm.genome_offset(str(copy), ctm.genome_chromsizes(str(copy), "hg38")) == 1000


def test_build_stores_given_chromsizes(tmp_path):
    maf = tmp_path / "a.maf"
    maf.write_text("##maf version=1\na score=0\ns hg38.chrM 0 4 + 8 ACGT\ns other.c 0 4 + 4 ACGA\n\n")
    out = tmp_path / "a.msa.h5"
    build_msa(str(maf), str(out), check_space=False, chromsizes=[("chr1", 100), ("chrM", 8)])
    assert ctm.genome_offset(str(out), ctm.genome_chromsizes(str(out), "hg38")) == 100

    named = tmp_path / "b.msa.h5"
    build_msa(str(maf), str(named), check_space=False)
    with h5py.File(named) as f:
        names = list(f["reference/chroms/name"][:])
    assert names[:2] == [b"chr1", b"chr2"] and b"chrM" in names


def test_genome_is_only_added_to_the_info(with_reference):
    path, _, _ = with_reference
    genome = {"assembly": "ref", "chrom": "chr1", "offset": 1000}
    plain = ctm.tileset_info(path)
    assert "genome" not in plain
    with_genome = ctm.tile_functions(path, genome)["tileset_info"]()
    assert with_genome == {**plain, "genome": genome}
    # Tiles are the same either way.
    ids = ["x.3.1.0.u.r", "x.2.0.0.u"]
    assert ctm.tile_functions(path, genome)["tiles"](ids) == ctm.tiles(path, ids)


def logo_dense(tile):
    assert tile["dtype"] == "float32" and tile["shape"] == [5, 256]
    return decode(tile, "dense", np.float32).reshape(5, 256)


def logo_truth(cells):
    """-ACGT counts of each column of `cells` (rows, columns)."""
    letters = LETTER_OF_CELL[cells]
    rows_of = {"-": ["-"], "A": ["A", "A*"], "C": ["C", "C*"], "G": ["G", "G*"], "T": ["T", "T*"]}
    return np.stack(
        [sum((letters == LETTERS.index(name)).sum(axis=0) for name in names) for names in rows_of.values()]
    )


def test_logo_tiles_count_the_cells(wide):
    info = ctm.logo_tileset_info(wide)
    assert info["row_infos"] == ["-", "A", "C", "G", "T"] and info["shape"] == [5, 256]
    assert info["resolutions"] == [1, 4, 16, 64] and info["min_pos"] == [0]
    with h5py.File(wide) as f:
        raw = f[dataset_path(1, "raw")][:]
    # z = 3 is resolution 1: counts of the cells of every row.
    (_, tile) = ctm.logo_tiles(wide, ["x.3.1"])[0]
    dense = logo_dense(tile)
    assert (dense[:, :256] == logo_truth(raw[:, 256:512])).all()
    # Coarser: rows' worth of letters, from the shares of every row of the bin.
    for z, resolution in [(2, 4), (0, 64)]:
        (_, tile) = ctm.logo_tiles(wide, [f"x.{z}.0"])[0]
        dense = logo_dense(tile)
        valid = -(-raw.shape[1] // resolution)
        for b in range(min(valid, 256)):
            cells = raw[:, b * resolution : (b + 1) * resolution]
            expected = logo_truth(cells).sum(axis=1) / cells.shape[1]
            assert np.abs(dense[:, b] - expected).max() <= raw.shape[0] * 1.5 / 255 + 1e-6, (resolution, b)
        assert (dense[:, valid:] == 0).all()


def test_logo_in_a_genome(with_reference):
    path, _, column_of = with_reference
    genome = {"assembly": "ref", "chrom": "chr1", "offset": 1000}
    info = ctm.logo_tile_functions(path, genome)["tileset_info"]()
    assert info["min_pos"] == [1000] and info["max_pos"] == [1000 + len(column_of)]
    assert info["coordinates"] == "reference"
    # Tiles count from the chromosome's start, as HiGlass counts them from min_pos.
    with h5py.File(path) as f:
        raw = f[dataset_path(1, "raw")][:]
    (_, tile) = ctm.logo_tiles(path, ["x.3.1"], genome)[0]
    cols = column_of[256:512]
    cells = np.full((raw.shape[0], 256), GAP_SYMBOL, dtype=np.uint8)
    cells[:, cols >= 0] = raw[:, cols[cols >= 0]]
    expected = logo_truth(cells)
    # Reference bases in no block have no letters.
    expected[:, cols < 0] = 0
    assert (logo_dense(tile) == expected).all()


def test_logo_errors(with_reference):
    path, _, _ = with_reference
    assert ctm.logo_tileset_info(path, {"assembly": "ref", "error": "nope"}) == {"error": "nope"}
    assert "error" in ctm.logo_tiles(path, ["x.9.0"])[0][1]
    assert "error" in ctm.logo_tiles(path, ["x.zz.0"])[0][1]
