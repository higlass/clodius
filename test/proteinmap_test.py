import base64
import json
import zlib

import numpy as np
from click.testing import CliRunner

import clodius.cli.aggregate as cca
import clodius.proteinmap as cpm
import clodius.tiles.proteinmap as ctp
import clodius.utils as cu


def _deflate(b):
    c = zlib.compressobj(9, zlib.DEFLATED, -15)
    return c.compress(b) + c.flush()


def _inflate(s):
    return zlib.decompress(base64.b64decode(s), -15)


def _backbone(L, seed):
    """Absolute N, CA, C, O positions (0.1 A units) and their difference encoding, as bb47k writes them."""
    rng = np.random.default_rng(seed)
    V = np.round(rng.normal(0, 50, (L * 4, 3))).astype(np.int64)
    return V, np.diff(V, axis=0, prepend=np.zeros((1, 3), np.int64)).astype("<i2")


def make_site(tmp_path):
    """Three chains in one contact chunk, with backbones, links and two labelled regions."""
    site = tmp_path / "site"
    (site / "contacts").mkdir(parents=True)
    recs = [
        {"entity": "1ABC_1", "name": "Galectin-3", "uniprot": "P17931", "force": [0.0, 0.0]},
        {"entity": "2DEF_1", "name": "Lysozyme C", "uniprot": "P00698", "force": [10.0, 0.0]},
        {"entity": "3GHI_2", "name": "Galectin-1", "uniprot": "P09382", "force": [0.0, 10.0]},
    ]
    json.dump(recs, open(site / "data.json", "w"))
    L = [5, 6, 4]
    contacts = [[[0, 3], [1, 4]], [[0, 5]], [[0, 2], [0, 3], [1, 3]]]
    arr = np.array([p for c in contacts for p in c], np.int64)
    enc = np.column_stack([np.diff(arr[:, 0], prepend=0), arr[:, 1] - arr[:, 0]]).astype("<i2")
    (site / "contacts" / "c000.txt").write_text(base64.b64encode(_deflate(enc.tobytes())).decode())
    offsets = [0, 2, 3]
    json.dump({"n_chunks": 1, "chunk": [0, 0, 0], "offset": offsets, "n": [len(c) for c in contacts], "L": L,
               "encoding": "deflate-delta"}, open(site / "contacts" / "index.json", "w"))
    bbs = [_backbone(n, k) for k, n in enumerate(L)]
    blob = np.concatenate([d.ravel() for _, d in bbs])
    json.dump({"i": [0, 1, 2], "seq": ["A" * n for n in L], "z": base64.b64encode(_deflate(blob.tobytes())).decode()},
              open(site / "contacts" / "bb000.json", "w"))
    json.dump({"method": "dssp", "seg": ["H0-2", "", "E1-3"]}, open(site / "contacts" / "sse.json", "w"))
    links = np.array([0], "<u2").tobytes() + np.array([2], "<u2").tobytes() + np.array([230], "u1").tobytes()
    (site / "links.txt").write_text("1\n" + base64.b64encode(links).decode())
    json.dump([["0_1", 0, "root", 0.0, -5.0, 6.0, 2], ["0_2", 0, "root", 10.0, 0.0, 2.0, 1]],
              open(site / "blocks.json", "w"))
    json.dump({"0_1": "Lectins", "0_2": "Hydrolases"}, open(site / "fnlabels.json", "w"))
    return site, recs, contacts, bbs


def test_round_trip(tmp_path):
    site, recs, contacts, bbs = make_site(tmp_path)
    out = str(tmp_path / "map.pmap")
    counts = cpm.from_site(str(site), out)
    assert counts == {"chains": 3, "layouts": 1, "labels": 2, "backbones": 3}

    info = ctp.tileset_info(out)
    assert info["n"] == 3 and info["layouts"] == ["force"] and info["max_pos"] == [1 << 20, 1 << 20]

    [(_, meta)] = ctp.tiles(out, ["uid.meta"])
    assert [r["entity"] for r in meta["records"]] == ["1ABC_1", "2DEF_1", "3GHI_2"]
    assert meta["L"] == [5, 6, 4] and meta["sse"] == ["H0-2", "", "E1-3"]
    assert meta["links"].startswith("1\n")
    assert [lab[3] for lab in meta["labels"]] == ["Lectins", "Hydrolases"]

    # contacts come back per chain, in the chunk encoding restarted for each chain
    [(_, c)] = ctp.tiles(out, ["uid.contacts.2_0"])
    for i in (0, 2):
        enc = np.frombuffer(_inflate(c["chains"][str(i)]), "<i2").reshape(-1, 2).astype(int)
        a = np.cumsum(enc[:, 0])
        assert np.column_stack([a, a + enc[:, 1]]).tolist() == contacts[i]

    # backbones round trip, and traces are their C-alpha atoms at 0.5 A
    [(_, b)] = ctp.tiles(out, ["uid.backbones.1"])
    vals = np.frombuffer(_inflate(b["chains"]["1"]["z"]), "<i2")
    assert np.array_equal(vals, bbs[1][1].ravel()) and b["chains"]["1"]["seq"] == "AAAAAA"
    [(_, t)] = ctp.tiles(out, ["uid.traces.1"])
    ca = np.cumsum(np.frombuffer(_inflate(t["chains"]["1"]), "<i2").reshape(-1, 3).astype(int), axis=0)
    assert np.array_equal(ca, np.round(bbs[1][0].reshape(6, 4, 3)[:, 1] * 0.1 / 0.5).astype(int))

    [(_, bad)] = ctp.tiles(out, ["uid.nonsense"])
    assert "error" in bad


def test_suggest(tmp_path):
    site, *_ = make_site(tmp_path)
    out = str(tmp_path / "map.pmap")
    cpm.from_site(str(site), out)

    hits = ctp.suggest(out, "galect")
    assert {h["geneName"] for h in hits} == {"Galectin-3 (1ABC_1)", "Galectin-1 (3GHI_2)"}
    assert all(h["chr"] == "map" and h["txStart"] < h["txEnd"] and h["yStart"] < h["yEnd"] for h in hits)

    # an entity id zooms to its chain; a region name to its circle
    [chain] = ctp.suggest(out, "2def_1")
    X, Y, _ = cpm.map_domain([0, 10, 0], [0, 0, 10])
    assert chain["txStart"] < X[1] < chain["txEnd"] and chain["yStart"] < Y[1] < chain["yEnd"]
    lectins = ctp.suggest(out, "lectins")[0]
    assert lectins["type"] == "branch" and lectins["geneName"] == "Lectins"
    assert ctp.suggest(out, "  ") == []


def test_cli_and_filetype(tmp_path):
    site, *_ = make_site(tmp_path)
    out = str(tmp_path / "cli.pmap")
    result = CliRunner().invoke(cca.aggregate, ["protein-map", str(site), "-o", out])
    assert result.exit_code == 0, result.output
    assert "3 chains" in result.output
    assert cu.infer_filetype(out) == "protein-map"
    assert cu.infer_datatype("protein-map") == "protein-map"


def test_tile_index(tmp_path):
    site, *_ = make_site(tmp_path)
    json.dump({"communities": [{"label": "Galectins", "members": [0, 2]}]}, open(site / "communities.json", "w"))
    out = str(tmp_path / "map.pmap")
    cpm.from_site(str(site), out)
    [(_, t)] = ctp.tiles(out, ["uid.points.force.0.0.0"])
    assert "error" in t  # no tile index yet

    result = CliRunner().invoke(cca.aggregate, ["protein-map-index", out, "--per-tile", "2"])
    assert result.exit_code == 0, result.output
    info = ctp.tileset_info(out)
    assert info["tiled"] and info["per_tile"] == 2 and info["tile_fields"] == ["entity", "name", "uniprot"]

    # the meta tile is small: no records, just info, labels and the summary
    [(_, meta)] = ctp.tiles(out, ["uid.meta"])
    assert "records" not in meta and [lab[3] for lab in meta["labels"]] == ["Lectins", "Hydrolases"]
    assert meta["summary"]["counts"]["name"]["Lysozyme C"] == 1
    X, Y, _ = cpm.map_domain([0, 10, 0], [0, 0, 10])
    assert meta["summary"]["extent"]["force"] == [X.min(), Y.min(), X.max(), Y.max()]
    # communities come as their centroid and rms spread per layout (the plugin never has every member's position)
    [comm] = meta["communities"]
    cx, cy = (X[0] + X[2]) / 2, (Y[0] + Y[2]) / 2
    assert comm["label"] == "Galectins" and comm["n"] == 2
    assert np.allclose(comm["pos"]["force"], [cx, cy, np.hypot(X[0] - cx, Y[0] - cy)])

    # zoom 0: one tile with every chain, capped at per_tile; the linked chains (0 and 2) come first
    [(_, t)] = ctp.tiles(out, ["uid.points.force.0.0.0"])
    assert t["total"] == 3 and sorted(t["i"]) == [0, 2]
    k = t["i"].index(0)
    assert t["x"][k] == int(X[0]) and t["y"][k] == int(Y[0]) and t["L"][k] == 5
    assert t["r"]["name"][k] == "Galectin-3" and t["sse"] == {"0": "H0-2", "2": "E1-3"}
    assert abs(t["nn"][k] - np.hypot(X[0] - X[2], Y[0] - Y[2])) < 0.1

    # every chain sits in exactly one tile of a level
    seen = []
    for x in range(4):
        for y in range(4):
            [(_, t)] = ctp.tiles(out, [f"uid.points.force.2.{x}.{y}"])
            seen += t["i"]
    assert sorted(seen) == [0, 1, 2]

    [(_, r)] = ctp.tiles(out, ["uid.records.1"])
    assert r["chains"]["1"]["force"] == [10.0, 0.0]

    # label levels are stored and served, and kept when the index is rebuilt without them
    levels = {"force": {"params": {"labelField": "name"}, "appear": [3, None, 5], "retire": [9, None, None]}}
    cpm.add_tile_index(out, label_levels=levels)
    cpm.add_tile_index(out)
    assert ctp.tileset_info(out)["label_levels"] == {"force": {"labelField": "name"}}
    [(_, t)] = ctp.tiles(out, ["uid.points.force.0.0.0"])
    k = t["i"].index(0)
    assert t["appear"][k] == 3 and t["retire"][k] == 9
