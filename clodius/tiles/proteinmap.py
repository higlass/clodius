"""Tiles and search for protein maps stored as ``.pmap`` files (see ``clodius.proteinmap`` for the format).

The higlass-protein-map plugin lays out protein names and nearest-neighbour distances over the whole map, so it
loads every chain's record and position once (the ``meta`` tile) and fetches the heavy per-chain data (contact maps,
C-alpha traces, backbones) only for the chains it is about to draw. Tile ids (after the tileset uid):

    meta                      records, lengths, secondary structure, links, labels and layouts
    contacts.<i>_<j>_...      {"chains": {i: base64 contacts}} (raw-deflated int16 (i - previous i, j - i) pairs)
    traces.<i>_<j>_...        {"chains": {i: base64 trace}} (raw-deflated int16 C-alpha differences, trace_unit A)
    backbones.<i>_<j>_...     {"chains": {i: {"seq": ..., "z": base64 backbone}}}

``suggest`` answers the search box: chains by entity id, name or accession, and labelled regions by name, each with
the box (in map domain units) to zoom to.
"""

import base64
import json
import logging
import re

import apsw
import sosqlite

from clodius.utils import TILE_OPTIONS_CHAR

logger = logging.getLogger(__name__)
sovfs = sosqlite.SmartOpenVFS(name="so-vfs")

MAX_CHAINS_PER_TILE = 200
CHAIN_BOX = 6000  # half-width of the box a chain search result zooms to (map domain units; the map is 2^20 wide)
KINDS = {"contacts": "contacts", "traces": "trace", "backbones": "backbone"}


def _connect(db_file):
    return apsw.Connection(db_file, vfs=sovfs.name, flags=apsw.SQLITE_OPEN_READONLY)


def _info(conn):
    return {k: json.loads(v) for k, v in conn.cursor().execute("SELECT key, value FROM tileset_info")}


def tileset_info(db_file):
    """The tileset info HiGlass and the plugin need: a square [0, domain] map plus the file's own metadata."""
    with _connect(db_file) as conn:
        info = _info(conn)
    d = info["domain"]
    return {
        **info,
        "filetype": "protein-map",
        "min_pos": [0, 0],
        "max_pos": [d, d],
        "max_width": d,
        "max_zoom": 8,
        "tile_size": 256,
        "chromsizes": [["map", d]],
    }


def meta(db_file):
    """Everything drawn without zooming in: every chain's record, length and secondary structure, plus the links,
    communities and labels."""
    with _connect(db_file) as conn:
        c = conn.cursor()
        info = _info(conn)
        records, lengths, sse = [], [], []
        for record, L, s in c.execute("SELECT record, L, sse FROM chains ORDER BY i"):
            records.append(json.loads(record))
            lengths.append(L)
            sse.append(s or "")
        blobs = dict(c.execute("SELECT name, data FROM blobs").fetchall())
        labels = [list(r) for r in c.execute(
            "SELECT id, level, parent, label, layout, x, y, r, n FROM labels ORDER BY level, n DESC")]
    links = blobs.get("links")
    comm = blobs.get("communities")
    return {
        "info": info,
        "records": records,
        "L": lengths,
        "sse": sse,
        "links": links.decode() if links else None,
        "communities": json.loads(comm)["communities"] if comm else [],
        "labels": labels,
    }


def chains(db_file, kind, indices):
    """Per-chain data for up to MAX_CHAINS_PER_TILE chains: kind is contacts, traces or backbones."""
    column = KINDS[kind]
    indices = sorted(set(indices))[:MAX_CHAINS_PER_TILE]
    out = {}
    with _connect(db_file) as conn:
        c = conn.cursor()
        q = ",".join("?" * len(indices))
        if kind == "backbones":
            for i, seq, blob in c.execute(f"SELECT i, seq, backbone FROM chains WHERE i IN ({q})", indices):
                out[str(i)] = {"seq": seq, "z": base64.b64encode(blob).decode()} if blob else None
        else:
            for i, blob in c.execute(f"SELECT i, {column} FROM chains WHERE i IN ({q})", indices):
                out[str(i)] = base64.b64encode(blob).decode() if blob else None
    return {"chains": out}


def tiles(db_file, tile_ids):
    """Tiles for ids of the form ``uid.meta`` or ``uid.<kind>.<i>_<j>_...`` (see the module docstring)."""
    out = []
    for tile_id in tile_ids:
        parts = tile_id.split(TILE_OPTIONS_CHAR)[0].split(".")
        try:
            if parts[1] == "meta":
                out.append((tile_id, meta(db_file)))
            elif parts[1] in KINDS and len(parts) > 2:
                out.append((tile_id, chains(db_file, parts[1], [int(v) for v in parts[2].split("_") if v])))
            else:
                out.append((tile_id, {"error": f"unknown protein-map tile {tile_id}"}))
        except (ValueError, IndexError) as e:
            out.append((tile_id, {"error": f"bad protein-map tile id {tile_id}: {e}"}))
    return out


def _fts_query(text):
    """An FTS5 query matching every word of text as a prefix (words are letters and digits only)."""
    words = re.findall(r"\w+", text.lower())
    return " ".join(f'"{w}"*' for w in words)


def suggest(db_file, text, limit=10):
    """Search results for the search box: chains (entity, name, accession) and labelled regions.

    Each result has geneName (the matched text), type ("chain" or the label level), and a box in map domain units
    as chr/txStart/txEnd for x and yChr/yStart/yEnd for y, the form the HiGlass search box takes.
    """
    q = _fts_query(text)
    if not q:
        return []
    with _connect(db_file) as conn:
        c = conn.cursor()
        info = _info(conn)
        layout = info["default_layout"]
        rows = c.execute(
            "SELECT text, kind, ref, weight, bm25(search) FROM search WHERE search MATCH ? "
            "ORDER BY bm25(search) - weight * 2 LIMIT ?",
            (q, limit * 3),
        ).fetchall()
        results, seen = [], set()
        exact = text.strip().lower()
        for t, kind, ref, weight, rank in rows:
            key = (kind, ref)
            if key in seen:
                continue
            seen.add(key)
            if kind == "chain":
                row = c.execute("SELECT x, y FROM positions WHERE layout = ? AND i = ?", (layout, int(ref))).fetchone()
                ent = c.execute("SELECT entity FROM chains WHERE i = ?", (int(ref),)).fetchone()
                if not row:
                    continue
                x, y = row
                h = CHAIN_BOX
                kind_name = "chain"
                label = t if (ent and ent[0] == t) else f"{t} ({ent[0]})" if ent else t
            else:
                row = c.execute("SELECT level, x, y, r, layout FROM labels WHERE id = ?", (ref,)).fetchone()
                if not row:
                    continue
                level, x, y, r, _ = row
                h = r * 1.1
                kind_name = ["branch", "group", "cluster", "leaf"][min(level, 3)]
                label = t
            # exact matches first, then named regions before chains, then FTS rank
            score = (100 if t.lower() == exact else 0) + (20 if kind != "chain" else 0) + weight * 10 - rank
            results.append({
                "geneName": label,
                "type": kind_name,
                "ref": ref,
                "score": score,
                "chr": "map",
                "txStart": int(max(0, x - h)),
                "txEnd": int(x + h),
                "yChr": "map",
                "yStart": int(max(0, y - h)),
                "yEnd": int(y + h),
            })
    results.sort(key=lambda r: -r["score"])
    return results[:limit]
