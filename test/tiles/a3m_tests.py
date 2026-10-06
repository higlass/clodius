import io
import unittest

from clodius.tiles.a3m import (
    parse_a3m,
    project_onto_query,
    seqlogo_tile_functions,
    pileup_tile_functions,
    tile_functions,
)

# query: ACGTACGT
# seq1 : exact match
# seq2 : has a lower-case insert 'gg' (should be dropped) and a mismatch
# seq3 : has a gap in a match column
A3M_CONTENT = (
    ">query\n"
    "ACGTACGT\n"
    ">seq1\n"
    "ACGTACGT\n"
    ">seq2 some description\n"
    "ACggGTAAGT\n"
    ">seq3\n"
    "ACGT-CGT\n"
)


class TestA3MParsing(unittest.TestCase):
    def test_parse_ids_and_sequences(self):
        ids, seqs = parse_a3m(io.StringIO(A3M_CONTENT))
        self.assertEqual(ids, ["query", "seq1", "seq2", "seq3"])
        self.assertEqual(seqs[0], "ACGTACGT")
        # the insert columns are preserved in the raw parse
        self.assertEqual(seqs[2], "ACggGTAAGT")

    def test_parse_from_bytes(self):
        ids, seqs = parse_a3m(A3M_CONTENT.encode("utf-8"))
        self.assertEqual(ids[0], "query")
        self.assertEqual(len(seqs), 4)

    def test_project_drops_insert_columns(self):
        _ids, seqs = parse_a3m(io.StringIO(A3M_CONTENT))
        projected = project_onto_query(seqs)
        # all projected sequences line up with the 8-column query
        self.assertTrue(all(len(p) == 8 for p in projected))
        # seq2's lower-case 'gg' insert is removed, mismatch 'A' at col 5 kept
        self.assertEqual(projected[2], "ACGTAAGT")
        # seq3's match-column gap is retained
        self.assertEqual(projected[3], "ACGT-CGT")


class TestA3MComments(unittest.TestCase):
    """A leading '#' comment/name line (as emitted by HHsuite) must not be
    mistaken for the query sequence."""

    CONTENT = (
        "#SOME_NAME\n"
        ">query\n"
        "ACGTACGT\n"
        ">seq1\n"
        "ACGTACGT\n"
        ">seq2\n"
        "ACGTAAGT\n"
    )

    def test_comment_line_skipped(self):
        ids, seqs = parse_a3m(io.StringIO(self.CONTENT))
        self.assertEqual(ids, ["query", "seq1", "seq2"])
        self.assertEqual(len(seqs), 3)
        self.assertEqual(seqs[0], "ACGTACGT")

    def test_pileup_reference_is_query_not_comment(self):
        tf = pileup_tile_functions(io.StringIO(self.CONTENT))
        tsinfo = tf["tileset_info"]()
        # reference is the 8-residue query, not the comment line
        self.assertEqual(tsinfo["max_pos"], [8])
        self.assertEqual(tsinfo["chromsizes"][0][1], 8)
        reads = dict(tf["tiles"](["x.0.0"]))["x.0.0"]
        self.assertEqual(len(reads), 2)


class TestA3MSequenceLogo(unittest.TestCase):
    def test_seqlogo_tileset_info(self):
        tf = seqlogo_tile_functions(io.StringIO(A3M_CONTENT), seqtype="dna")
        tsinfo = tf["tileset_info"]()
        self.assertEqual(tsinfo["row_infos"], ["-", "A", "C", "G", "T"])
        # PWM width equals the query length (8 match columns)
        self.assertEqual(tsinfo["shape"][1], 512)
        self.assertEqual(len(tsinfo["aligned_seqs"]), 4)

    def test_seqlogo_tiles(self):
        tf = seqlogo_tile_functions(io.StringIO(A3M_CONTENT), seqtype="dna")
        tiles = tf["tiles"](["x.0.0"])
        self.assertEqual(len(tiles), 1)
        self.assertIn("dense", tiles[0][1])


class TestA3MPileup(unittest.TestCase):
    def test_pileup_tileset_info(self):
        tf = pileup_tile_functions(io.StringIO(A3M_CONTENT))
        tsinfo = tf["tileset_info"]()
        self.assertEqual(tsinfo["format"], "subs")
        # reference is the ungapped query (length 8)
        self.assertEqual(tsinfo["max_pos"], [8])

    def test_pileup_tiles_have_reads(self):
        tf = pileup_tile_functions(io.StringIO(A3M_CONTENT))
        tiles = dict(tf["tiles"](["x.0.0"]))
        reads = tiles["x.0.0"]
        # three homologs (seq1, seq2, seq3) aligned against the query
        self.assertEqual(len(reads), 3)
        self.assertIn("substitutions", reads[0])


class TestA3MDispatch(unittest.TestCase):
    def test_dispatch_seqlogo(self):
        tf = tile_functions(io.StringIO(A3M_CONTENT), datatype="sequence_logo")
        self.assertIn("row_infos", tf["tileset_info"]())

    def test_dispatch_reads(self):
        tf = tile_functions(io.StringIO(A3M_CONTENT), datatype="reads")
        self.assertEqual(tf["tileset_info"]()["format"], "subs")

    def test_dispatch_invalid(self):
        with self.assertRaises(ValueError):
            tile_functions(io.StringIO(A3M_CONTENT), datatype="bogus")


if __name__ == "__main__":
    unittest.main()
