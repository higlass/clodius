"""Tiles and search for protein maps stored as ``.pmap`` files (see ``clodius.proteinmap`` for the format).

A file with a tile index (``clodius.proteinmap.add_tile_index``, ``"tiled"`` in its tileset info) is sent one tile
at a time: the ``meta`` tile holds only the map's summary, and ``points`` tiles hold up to ``per_tile`` chains each
(highest priority first) with their positions, lengths and short record fields. Without the index the plugin loads
every chain's record and position at once from the ``meta`` tile. Either way the heavy per-chain data (contact maps,
C-alpha traces, backbones) is fetched only for the chains about to be drawn. Tile ids (after the tileset uid):

    meta                      tiled: info, labels, summary (extent, value counts), links, communities (label, size
                              and per layout centroid and rms spread)
                              not tiled: records, lengths, secondary structure, links, communities, labels
    points.<layout>.<z>.<x>.<y>
                              {"total", "i", "x", "y", "nn", "L", "appear", "retire", "sse": {i: ...}, "r": {field: [...]}}
                              columns over the tile's chains: integer map position, nearest-neighbour distance, length,
                              box-label zoom window (null: never), secondary structure (only where a diagram can show
                              at this zoom), short record fields
    records.<i>_<j>_...       {"chains": {i: record}}: whole records
    contacts.<i>_<j>_...      {"chains": {i: base64 contacts}} (raw-deflated int16 (i - previous i, j - i) pairs)
    traces.<i>_<j>_...        {"chains": {i: base64 trace}} (raw-deflated int16 C-alpha differences, trace_unit A)
    backbones.<i>_<j>_...     {"chains": {i: {"seq": ..., "z": base64 backbone}}}

``suggest`` answers the search box: chains by entity id, name or accession, and labelled regions by name, each with
the box (in map domain units) to zoom to.
"""

import base64
import heapq
import json
import logging
import re

import apsw
import numpy as np
import sosqlite

from clodius.utils import TILE_OPTIONS_CHAR

logger = logging.getLogger(__name__)
sovfs = sosqlite.SmartOpenVFS(name="so-vfs")

MAX_CHAINS_PER_TILE = 200
MAX_ZOOM = 8
# the plugin's diagram sizes (labels.js): a chain gets a diagram once 0.45 x nn x pixels-per-unit x sizeOf(L) >= 14 px
DIAGRAM_MIN, DIAGRAM_MAX, L_FULL = 14, 3000, 600
CHAIN_BOX = 6000  # half-width of the box a chain search result zooms to (map domain units; the map is 2^20 wide)
KINDS = {"contacts": "contacts", "traces": "trace", "backbones": "backbone"}


def _connect(db_file):
    return apsw.Connection(db_file, vfs=sovfs.name, flags=apsw.SQLITE_OPEN_READONLY)


def _info(conn):
    return {k: json.loads(v) for k, v in conn.cursor().execute("SELECT key, value FROM tileset_info")}


def _blob_json(conn, name):
    row = conn.cursor().execute("SELECT data FROM blobs WHERE name = ?", (name,)).fetchone()
    return json.loads(row[0]) if row else None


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
        "max_zoom": MAX_ZOOM,
        "tile_size": 256,
        "chromsizes": [["map", d]],
    }


def _community_centres(conn, layouts):
    """Each community's label, size and, per layout, its members' centroid and rms distance from it (map domain
    units): what the plugin needs to place community labels in a tiled map, where it never has every position."""
    comm = _blob_json(conn, "communities")
    if not comm or not comm.get("communities"):
        return []
    out = [{"label": c["label"], "n": len(c["members"]), "pos": {}} for c in comm["communities"]]
    for lay in layouts:
        rows = np.array(conn.cursor().execute("SELECT i, x, y FROM positions WHERE layout = ?", (lay,)).fetchall(),
                        float).reshape(-1, 3)
        if not len(rows):
            continue
        n = int(rows[:, 0].max()) + 1
        X, Y = np.full(n, np.nan), np.full(n, np.nan)
        idx = rows[:, 0].astype(np.int64)
        X[idx], Y[idx] = rows[:, 1], rows[:, 2]
        for c, o in zip(comm["communities"], out):
            m = np.asarray(c["members"], np.int64)
            m = m[(m < n)]
            x, y = X[m], Y[m]
            ok = ~(np.isnan(x) | np.isnan(y))
            if not ok.any():
                continue
            x, y = x[ok], y[ok]
            cx, cy = float(x.mean()), float(y.mean())
            o["pos"][lay] = [cx, cy, float(np.sqrt(((x - cx) ** 2 + (y - cy) ** 2).mean()))]
    return out


def meta(db_file):
    """Everything drawn without zooming in: every chain's record, length and secondary structure, plus the links,
    communities and labels."""
    with _connect(db_file) as conn:
        c = conn.cursor()
        info = _info(conn)
        if info.get("tiled"):
            links = c.execute("SELECT data FROM blobs WHERE name = 'links'").fetchone()
            labels = [list(r) for r in c.execute(
                "SELECT id, level, parent, label, layout, x, y, r, n FROM labels ORDER BY level, n DESC")]
            return {
                "info": info,
                "summary": _blob_json(conn, "summary") or {},
                "links": links[0].decode() if links else None,
                "labels": labels,
                "communities": _community_centres(conn, info.get("layouts") or []),
            }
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


def _size_of(L):
    return max(0.3, min(1.0, ((L or 1) / L_FULL) ** 0.5))


def points(db_file, layout, z, x, y):
    """One tile of the map: up to per_tile chains in tile (z, x, y), highest priority first, as columns."""
    with _connect(db_file) as conn:
        c = conn.cursor()
        info = _info(conn)
        if not info.get("tiled"):
            return {"error": "this protein map has no tile index (clodius aggregate protein-map-index)"}
        layouts = info["layouts"]
        if layout not in layouts:
            return {"error": f"no layout {layout}"}
        li = layouts.index(layout)
        z = max(0, min(MAX_ZOOM, z))
        tw = info["domain"] // 2 ** z
        box = (x * tw, (x + 1) * tw - 1, y * tw, (y + 1) * tw - 1, li)
        where = "r.x0 >= ? AND r.x0 <= ? AND r.y0 >= ? AND r.y0 <= ? AND r.l0 = ?"
        # the box's chains by priority, sorted here: an ORDER BY over a whole map's rows would need a temp file,
        # which the smart_open VFS can't make
        found = c.execute(
            f"SELECT r.rank, r.id FROM points_rtree r WHERE {where}", box).fetchall()
        total = len(found)
        top = [pid for _, pid in heapq.nsmallest(int(info.get("per_tile") or 3000), found)]
        rows = []
        for k in range(0, len(top), 500):
            part = top[k:k + 500]
            rows += c.execute(
                f"SELECT p.rank, p.i, r.x0, r.y0, p.nn, p.appear, p.retire, p.L, p.sse, p.fields "
                f"FROM points p JOIN points_rtree r ON r.id = p.id "
                f"WHERE p.id IN ({','.join('?' * len(part))})", part).fetchall()
        rows.sort()
    fields = info.get("tile_fields") or ["entity", "name"]
    # tiles draw at >= 256 px, so this is the least pixels per unit the tile is drawn at
    ppu_min = 256 * 2 ** z / info["domain"]
    out = {"total": total, "i": [], "x": [], "y": [], "nn": [], "L": [], "appear": [], "retire": [], "sse": {},
           "r": {f: [] for f in fields}}
    for _, i, px, py, nn, appear, retire, L, sse, values in rows:
        out["i"].append(i)
        out["x"].append(px)
        out["y"].append(py)
        out["nn"].append(round(nn, 1) if nn is not None else None)
        out["L"].append(L)
        out["appear"].append(appear)
        out["retire"].append(retire)
        if sse and nn is not None and (z >= MAX_ZOOM or
                                       min(DIAGRAM_MAX, 0.45 * nn * ppu_min) * _size_of(L) >= DIAGRAM_MIN / 2):
            out["sse"][str(i)] = sse
        for f, v in zip(fields, json.loads(values)):
            out["r"][f].append(v)
    return out


def records(db_file, indices):
    """Whole records of up to MAX_CHAINS_PER_TILE chains."""
    indices = sorted(set(indices))[:MAX_CHAINS_PER_TILE]
    with _connect(db_file) as conn:
        q = ",".join("?" * len(indices))
        rows = conn.cursor().execute(f"SELECT i, record FROM chains WHERE i IN ({q})", indices).fetchall()
    return {"chains": {str(i): json.loads(r) for i, r in rows}}


def tiles(db_file, tile_ids):
    """Tiles for ids of the form ``uid.meta`` or ``uid.<kind>.<i>_<j>_...`` (see the module docstring)."""
    out = []
    for tile_id in tile_ids:
        parts = tile_id.split(TILE_OPTIONS_CHAR)[0].split(".")
        try:
            if parts[1] == "meta":
                out.append((tile_id, meta(db_file)))
            elif parts[1] == "points" and len(parts) == 6:
                out.append((tile_id, points(db_file, parts[2], int(parts[3]), int(parts[4]), int(parts[5]))))
            elif parts[1] == "records" and len(parts) > 2:
                out.append((tile_id, records(db_file, [int(v) for v in parts[2].split("_") if v])))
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
