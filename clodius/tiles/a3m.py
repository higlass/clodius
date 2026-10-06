"""Tile generation for a3m multiple-sequence-alignment files.

The a3m format is a FASTA-like multiple sequence alignment produced by tools
such as HHblits.  The first record is the *query* sequence.  Every other
record is aligned to that query using a compact convention:

* Upper-case letters and ``-`` are *match* columns — they line up one-to-one
  with the residues of the query sequence.
* Lower-case letters (and ``.``) are *insert* columns — residues present in a
  homolog but absent from the query.

To render an a3m as either a pileup or a sequence logo we project every
sequence onto the query's coordinate system by dropping the insert columns.
What remains is a gapped multiple sequence alignment whose length equals the
query length, which is exactly what the pileup and sequence-logo tile
functions expect.
"""

import io


def parse_a3m(a3m_file):
    """Parse an a3m file into (ids, raw_sequences).

    Parameters
    ----------
    a3m_file: str or file-like
        Path to the a3m file or a binary / text file-like object.

    Returns
    -------
    ids: list of str
        The sequence identifiers (the text after ``>`` up to the first space).
    sequences: list of str
        The raw sequence strings exactly as they appear in the file
        (insert/lower-case columns preserved).
    """
    if isinstance(a3m_file, str):
        handle = open(a3m_file, "r")
        close = True
    elif isinstance(a3m_file, (bytes, bytearray)):
        handle = io.StringIO(a3m_file.decode("utf-8"))
        close = False
    else:
        # file-like object — may be opened in binary mode
        raw = a3m_file.read()
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8")
        handle = io.StringIO(raw)
        close = False

    ids = []
    sequences = []
    current = []

    try:
        for line in handle:
            line = line.rstrip("\n")
            if not line:
                continue
            if line.startswith("#"):
                # Comment / annotation line (e.g. an HHsuite null-model or a
                # leading name line). Not part of the alignment — skip it so it
                # isn't mistaken for the query sequence.
                continue
            if line.startswith(">"):
                if current:
                    sequences.append("".join(current))
                    current = []
                ids.append(line[1:].split()[0] if len(line) > 1 else "")
            else:
                current.append(line.strip())
        if current:
            sequences.append("".join(current))
    finally:
        if close:
            handle.close()

    return ids, sequences


def project_onto_query(sequences):
    """Project a3m sequences onto the query coordinate system.

    Insert columns (lower-case letters and ``.``) are dropped so that every
    returned sequence has the same length as the query (the first record),
    aligned column-for-column to it.

    Parameters
    ----------
    sequences: list of str
        Raw a3m sequences (first entry is the query).

    Returns
    -------
    list of str
        Gapped alignment strings, all of equal length, in upper case.
    """
    projected = []
    for seq in sequences:
        if not isinstance(seq, str):
            continue
        # Keep match-state columns: upper-case letters and gaps. Drop insert
        # states: lower-case letters and '.' dots.
        kept = [c for c in seq if c == "-" or (c.isalpha() and c.isupper())]
        projected.append("".join(kept))
    return projected


def _read_sequences(a3m_file):
    ids, raw = parse_a3m(a3m_file)
    aligned = project_onto_query(raw)
    return ids, raw, aligned


def seqlogo_tile_functions(a3m_file, seqtype=None, **kwargs):
    """Return sequence-logo tile functions for an a3m file."""
    from clodius.alignment import make_pwm_from_aligned_strings
    from clodius.tiles.sequence_logos import pwm_tile_functions

    _ids, _raw, aligned = _read_sequences(a3m_file)
    pwm, seqs = make_pwm_from_aligned_strings(aligned, seqtype=seqtype)
    return pwm_tile_functions(pwm, seqs, seqtype=seqtype)


def pileup_tile_functions(a3m_file, cluster=None, **kwargs):
    """Return pileup tile functions for an a3m file.

    The query (first record) is used as the reference sequence and every other
    sequence is shown as a read aligned against it.  Because a3m sequences are
    already aligned to the query, the substitutions can be read straight off
    the projected columns without re-aligning.
    """
    from clodius.tiles.pileup import tile_functions

    ids, _raw, aligned = _read_sequences(a3m_file)

    if not aligned:
        refseqs = [{"id": "query", "seq": ""}]
        chromsizes = [["query", 0]]
        return tile_functions([], refseqs, chromsizes=chromsizes)

    query_gapped = aligned[0]
    # Reference is the query with its own gaps removed.
    refseq = query_gapped.replace("-", "")
    ref_id = ids[0] if ids and ids[0] else "query"

    refseqs = [{"id": ref_id, "seq": refseq}]
    chromsizes = [[ref_id, len(refseq)]]

    # Query sequences are everything after the first record.
    query_seqs = [s.replace("-", "") for s in aligned[1:]]

    return tile_functions(
        query_seqs, refseqs, cluster=cluster, chromsizes=chromsizes
    )


def tile_functions(a3m_file, datatype="sequence_logo", **kwargs):
    """Dispatch to the appropriate tile functions based on datatype."""
    if datatype in ("seqlogo", "sequence_logo"):
        return seqlogo_tile_functions(a3m_file, **kwargs)
    elif datatype == "reads":
        return pileup_tile_functions(a3m_file, **kwargs)
    raise ValueError(
        f"Unsupported datatype '{datatype}' for a3m filetype. "
        "Expected 'reads' or 'sequence_logo'."
    )


def tileset_info(a3m_file, datatype="sequence_logo", **kwargs):
    return tile_functions(a3m_file, datatype=datatype, **kwargs)["tileset_info"]()


def tiles(a3m_file, tile_ids, datatype="sequence_logo", **kwargs):
    return tile_functions(a3m_file, datatype=datatype, **kwargs)["tiles"](tile_ids)


def get_local_tiles(filename, datatype="sequence_logo", **kwargs):
    """Get local higlass tiles for an a3m file (parallels other tile modules)."""
    tf = tile_functions(filename, datatype=datatype, **kwargs)
    tsinfo = tf["tileset_info"]()
    max_resolution = max(tsinfo["resolutions"])

    tile_ids = []
    for i, res in enumerate(sorted(tsinfo["resolutions"], key=lambda x: -x)):
        for j in range(0, max(1, max_resolution // res)):
            tile_ids += [f"x.{i}.{j}"]

    return {"tilesetInfo": {"x": tsinfo}, "tiles": dict(tf["tiles"](tile_ids))}
