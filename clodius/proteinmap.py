"""Protein maps in one file: the ``.pmap`` format (SQLite) and a converter from a higlass-protein-map site folder.

A protein map places protein chains on a 2D map (one or more layouts) and, when zoomed in, draws each chain's
contact map or C-alpha trace; clicking one opens its backbone in 3D. The higlass-protein-map plugin can read all of
this from a folder of static files; a ``.pmap`` file holds the same data in one SQLite database a tile server can
serve (``clodius.tiles.proteinmap``).

Tables
------
tileset_info(key, value)       version, n, domain, layouts (JSON list), default_layout, units
chains(i, entity, record, L, sse, contacts, trace, seq, backbone)
    i         map index (0..n-1, the order of the original data.json)
    record    the chain's record as JSON (every field of data.json, layout positions included)
    contacts  raw-deflated int16 pairs (i - previous i, j - i) over the chain's residue contacts
    trace     raw-deflated int16 C-alpha positions, 3 per residue, in units of 0.5 A, each the difference from the
              previous residue's (the first from 0)
    seq       one-letter sequence of the backbone
    backbone  raw-deflated int16, 12 per residue (N, CA, C, O; x, y, z) in 0.1 A, each the difference from the same
              coordinate of the previous present atom; -32768 marks a missing atom
positions(layout, i, x, y)     each layout's map position of each chain, in map domain units (see map_domain)
labels(id, level, parent, label, layout, x, y, r, n)
                               named regions (e.g. a function tree's branches, groups, clusters and leaves) as
                               circles in map domain units of one layout
blobs(name, data)              whole-map extras: "links" (links.txt bytes: n, newline, base64 of Uint16 i[n],
                               Uint16 j[n], Uint8 score[n], strongest first), "communities" (JSON)
search                         FTS5 index over chain entities, names, UniProt accessions and label names
"""

import base64
import json
import os
import sqlite3
import zlib

import numpy as np

VERSION = 1
DOMAIN = 1 << 20
TRACE_UNIT = 0.5
MISSING = -32768


def deflate(b):
    c = zlib.compressobj(9, zlib.DEFLATED, -15)
    return c.compress(b) + c.flush()


def inflate(b):
    return zlib.decompress(b, -15)


def map_domain(xs, ys):
    """Scale a layout into the [0, DOMAIN] square the way the plugin does (dataset.js layout(), trim 0): centred,
    1.08 x the larger extent, y flipped so it grows downwards. Returns (X, Y) arrays."""
    xs, ys = np.asarray(xs, float), np.asarray(ys, float)
    x0, x1, y0, y1 = xs.min(), xs.max(), ys.min(), ys.max()
    sc = max(x1 - x0, y1 - y0) * 1.08 or 1.0
    cx, cy = (x0 + x1) / 2, (y0 + y1) / 2
    X = np.clip(((xs - cx) / sc + 0.5) * DOMAIN, 0, DOMAIN - 1)
    Y = np.clip((0.5 - (ys - cy) / sc) * DOMAIN, 0, DOMAIN - 1)
    return X, Y, (cx, cy, sc)


def _site_contacts(site, idx):
    """Per-chain contact pairs (absolute residue indices) from a site's c###.txt chunks."""
    n = len(idx["chunk"])
    out = [None] * n
    chunk = np.array(idx["chunk"])
    for c in range(idx["n_chunks"]):
        path = os.path.join(site, "contacts", f"c{c:03d}.txt")
        raw = inflate(base64.b64decode(open(path).read()))
        enc = np.frombuffer(raw, "<i2").reshape(-1, 2).astype(np.int64)
        a = np.cumsum(enc[:, 0])
        arr = np.column_stack([a, a + enc[:, 1]])
        for i in np.where(chunk == c)[0]:
            out[i] = arr[idx["offset"][i]:idx["offset"][i] + idx["n"][i]]
    return out


def _site_backbones(site, idx):
    """Per-chain (seq, int16 values) from a site's bb###.json chunks; missing chains stay None."""
    out = [None] * len(idx["chunk"])
    for c in range(idx["n_chunks"]):
        path = os.path.join(site, "contacts", f"bb{c:03d}.json")
        if not os.path.exists(path):
            continue
        doc = json.load(open(path))
        vals = np.frombuffer(inflate(base64.b64decode(doc["z"])), "<i2")
        off = 0
        for i, s in zip(doc["i"], doc["seq"]):
            out[i] = (s, vals[off:off + 12 * len(s)])
            off += 12 * len(s)
    return out


def _trace_from_backbone(vals, L):
    """C-alpha positions (int16 differences in TRACE_UNIT) from a chain's backbone values, as clodius' ca47k does."""
    d = vals.astype(np.int64).reshape(-1, 3)
    present = d[:, 0] != MISSING
    absolute = np.zeros_like(d)
    absolute[present] = np.cumsum(d[present], axis=0)
    ca = absolute.reshape(L, 4, 3)[:, 1]
    q = np.round(ca * 0.1 / TRACE_UNIT).astype(np.int64)
    return np.diff(q, axis=0, prepend=np.zeros((1, 3), np.int64)).astype("<i2")


def _encode_contacts(pairs):
    pairs = np.asarray(pairs, np.int64).reshape(-1, 2)
    enc = np.column_stack([np.diff(pairs[:, 0], prepend=0), pairs[:, 1] - pairs[:, 0]]).astype("<i2")
    return deflate(enc.tobytes())


def create_schema(conn):
    conn.executescript(
        """
        CREATE TABLE tileset_info (key TEXT PRIMARY KEY, value TEXT);
        CREATE TABLE chains (i INTEGER PRIMARY KEY, entity TEXT, record TEXT, L INTEGER, sse TEXT,
                             contacts BLOB, trace BLOB, seq TEXT, backbone BLOB);
        CREATE TABLE positions (layout TEXT, i INTEGER, x REAL, y REAL, PRIMARY KEY (layout, i));
        CREATE TABLE labels (id TEXT PRIMARY KEY, level INTEGER, parent TEXT, label TEXT, layout TEXT,
                             x REAL, y REAL, r REAL, n INTEGER);
        CREATE TABLE blobs (name TEXT PRIMARY KEY, data BLOB);
        CREATE VIRTUAL TABLE search USING fts5(text, kind UNINDEXED, ref UNINDEXED, weight UNINDEXED,
                                               tokenize = 'unicode61 remove_diacritics 2', prefix = '2 3');
        """
    )


def from_site(site, output, layouts=None, label_layout=None, search_fields=("entity", "name", "uniprot")):
    """Build a .pmap file from a higlass-protein-map site folder.

    Parameters
    ----------
    site: str
        Folder with data.json, contacts/ (index.json, c###.txt, optional bb###.json and sse.json) and optionally
        links.txt, communities.json, blocks.json + fnlabels.json (function-tree labels of the "force" layout).
    output: str
        The .pmap file to write (overwritten).
    layouts: [str] or None
        Record fields holding [x, y] layout positions; by default every list-of-two-numbers field of the first
        record.
    label_layout: str or None
        The layout blocks.json refers to (default: the first layout).
    search_fields: tuple of str
        Record fields indexed for search, besides label names.

    Returns
    -------
    dict: counts of what was written.
    """
    recs = json.load(open(os.path.join(site, "data.json")))
    idx = json.load(open(os.path.join(site, "contacts", "index.json")))
    n = len(recs)
    assert len(idx["L"]) == n, "contacts/index.json and data.json disagree on the number of chains"
    sse_path = os.path.join(site, "contacts", "sse.json")
    sse = json.load(open(sse_path))["seg"] if os.path.exists(sse_path) else [""] * n
    if layouts is None:
        layouts = [k for k, v in recs[0].items()
                   if isinstance(v, list) and len(v) == 2 and all(isinstance(u, (int, float)) for u in v)]
    label_layout = label_layout or layouts[0]

    contacts = _site_contacts(site, idx)
    backbones = _site_backbones(site, idx)

    if os.path.exists(output):
        os.remove(output)
    conn = sqlite3.connect(output)
    create_schema(conn)
    transforms = {}
    with conn:
        for lay in layouts:
            X, Y, tf = map_domain([r[lay][0] for r in recs], [r[lay][1] for r in recs])
            transforms[lay] = tf
            conn.executemany("INSERT INTO positions VALUES (?, ?, ?, ?)",
                             ((lay, i, float(X[i]), float(Y[i])) for i in range(n)))
        rows = []
        for i, r in enumerate(recs):
            L = int(idx["L"][i])
            bb = backbones[i]
            trace = backbone = seq = None
            if bb is not None and len(bb[0]) == L and len(bb[1]) == 12 * L:
                seq, backbone = bb[0], deflate(np.asarray(bb[1], "<i2").tobytes())
                trace = deflate(_trace_from_backbone(bb[1], L).tobytes())
            rows.append((i, r.get("entity"), json.dumps(r, separators=(",", ":")), L,
                         sse[i] if i < len(sse) else "", _encode_contacts(contacts[i]), trace, seq, backbone))
        conn.executemany("INSERT INTO chains VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)", rows)

        links_path = os.path.join(site, "links.txt")
        if os.path.exists(links_path):
            conn.execute("INSERT INTO blobs VALUES ('links', ?)", (open(links_path, "rb").read(),))
        comm_path = os.path.join(site, "communities.json")
        if os.path.exists(comm_path):
            conn.execute("INSERT INTO blobs VALUES ('communities', ?)", (open(comm_path, "rb").read(),))

        n_labels = 0
        bpath, lpath = os.path.join(site, "blocks.json"), os.path.join(site, "fnlabels.json")
        if os.path.exists(bpath) and os.path.exists(lpath):
            names = json.load(open(lpath))
            cx, cy, sc = transforms[label_layout]
            for bid, level, parent, x, y, r, count in json.load(open(bpath)):
                # blocks.json is in the layout's own units; store circles in map domain units like positions
                conn.execute("INSERT INTO labels VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                             (bid, level, parent, names.get(bid, bid), label_layout,
                              ((x - cx) / sc + 0.5) * DOMAIN, (0.5 - (y - cy) / sc) * DOMAIN, r / sc * DOMAIN,
                              count))
                n_labels += 1

        # search: chain fields (weight 2 for entity ids, 1 for names) and label names (weight 3 - level)
        for i, r in enumerate(recs):
            for f in search_fields:
                v = r.get(f)
                if v:
                    conn.execute("INSERT INTO search VALUES (?, 'chain', ?, ?)", (str(v), i, 2 if f == "entity" else 1))
        for bid, label, level in conn.execute("SELECT id, label, level FROM labels").fetchall():
            conn.execute("INSERT INTO search VALUES (?, 'label', ?, ?)", (label, bid, 3 - min(level, 3)))

        info = {"version": VERSION, "n": n, "domain": DOMAIN, "layouts": layouts, "default_layout": layouts[0],
                "trace_unit": TRACE_UNIT, "has_backbones": any(b is not None for b in backbones),
                "has_links": os.path.exists(links_path), "label_layout": label_layout if n_labels else None}
        conn.executemany("INSERT INTO tileset_info VALUES (?, ?)", ((k, json.dumps(v)) for k, v in info.items()))
    conn.execute("VACUUM")
    conn.close()
    return {"chains": n, "layouts": len(layouts), "labels": n_labels,
            "backbones": sum(b is not None for b in backbones)}
