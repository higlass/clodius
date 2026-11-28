Unreleased

- A tiled protein map's `meta` tile now includes its communities: each one's label,
  size and, per layout, its members' centroid and rms spread, so the plugin can show
  community labels without loading every chain
- Protein maps can be served one tile at a time: `clodius aggregate protein-map-index
  FILE.pmap` adds a tile index (each chain's priority, nearest-neighbour distance,
  short record fields and an R*Tree of positions), after which the `meta` tile holds
  only the map's labels and summary (extent, value counts of short fields) and
  `points.<layout>.<z>.<x>.<y>` tiles send up to 3,000 chains each (`--per-tile`),
  highest priority first. `records.<i>_<j>` tiles return whole records.
  `--label-levels` stores box-label zoom windows placed ahead of time by
  higlass-protein-map's `scripts/label-levels.py`. For the 107k-complex PDB map the
  first load drops from 66 MB to under 4 MB
- Add the `protein-map` filetype (`.pmap`): a whole protein map in one SQLite file, with
  every chain's record, map positions (one or more layouts), secondary structure, contact
  map, C-alpha trace and backbone, plus links between chains, named regions (e.g. a
  function tree's branches, groups, clusters and leaves) and an FTS5 search index
  (`clodius.proteinmap`). `clodius aggregate protein-map SITE_DIR -o out.pmap` builds one
  from a higlass-protein-map site folder. `clodius.tiles.proteinmap` serves its
  `tileset_info`, a `meta` tile (everything drawn zoomed out) and per-chain
  `contacts`, `traces` and `backbones` tiles, and `suggest()` answers search-box
  queries with chains and regions, each with the 2D box to zoom to
- BAM tiles: serve a read density overview for tile ids with a trailing `.d`
  (`{"density": [...], "binSize", "start", "end"}`, 256 bins of estimated reads),
  computed from the BAI index alone, so it is fast at any zoom level. Reads are
  spread over each 16 kb index window by compressed size and scaled to the
  reference's mapped read count. `tileset_info` lists `density_tiles: true`
- Add `clodius convert beddb-hidden-density FILEPATH...` and
  `clodius.hidden_density.add_to_beddb`, which add the hidden-interval counts to
  existing beddb files in place, from the zoom level stored with each interval (no
  re-aggregation). Files that already have them are skipped unless `--overwrite`
- Store, for each beddb tile, how many intervals it leaves out in 256 bins across
  the tile (`tile_density` table, `clodius.hidden_density`), so tracks can mark
  where zooming in shows more. `tileset_info` lists `hidden_density` for such files
  and `tiles()` serves the counts for tile ids with a trailing `.d`
  (`{"hidden": [...]}`). Rebuild a beddb file to add them
- `clodius aggregate bedfile`: count zero-length intervals (start == end) toward
  `--max-per-tile`. They used to all land in the top tile (14,000 of them in the GWAS
  Catalog), making the most zoomed-out view slow to draw. Intervals that end just
  past a tile boundary now also count toward that last tile. Rebuild affected beddb
  files
- Store the reference genome's chromosomes in MSA files (`reference/chroms`, as in
  multivec files): those of the assembly the reference is named after, or
  `clodius aggregate msa --assembly` / `--chromsizes-filename`. Add
  `clodius.tiles.msa.genome_chromsizes`, which falls back to an assembly's negspy
  chromosomes for files without them
- Recognize `.mv5` files as `multivec` in `infer_filetype`
- Add the `msa` (`.msa.h5`) and `csv` filetypes to `clodius.utils.FILETYPES`, so
  `infer_filetype` and `infer_datatype` recognize them
- Add `clodius aggregate msa`: turn a MAF alignment into one HDF5 file
  (`higlass-msa/3`, multivec-style names) with raw cells and every 4x zoom level
  (letter counts per row and bin, and the worst 4-column stretch), each the exact
  sum of the level below. Overview tiles send the letter counts, from which the
  track draws the alignment and a sequence logo; `higlass-msa/2` files must be
  rebuilt
- Add a reference run table to MSA files mapping reference (e.g. hg38) positions to
  alignment columns, and `clodius.msa.add_reference` to add it without a rebuild
- Add `clodius.tiles.msa`: tiles by `z.x.rowBlock.sortKey`, rows sorted by the symbol
  at a column, and tiles in reference coordinates with a trailing `.r`
- Add `clodius.tiles.msa.genome_offset` and `tile_functions(path, genome)`: where an
  MSA's reference chromosome sits in its genome, reported in the tileset info so the
  track can line the alignment up with whole-genome tracks
- Add `clodius.tiles.msa.logo_tile_functions`: an MSA's sequence logo as multivec
  tiles (rows -ACGT) for a plain `sequence-logo` track, counted from the same cells
  and letter counts as the MSA tiles, and placed in the genome with a `genome` offset
- Add a3m multiple sequence alignment tile support (`clodius.tiles.a3m`)
- Fall back to pairwise alignment against the first sequence when `clustalo` is not
  installed in `generate_pwm_from_sequences`
- Add `require_reference` to `csv_sequence_tileset_functions` so sequence logos can
  be made from an MSA with no reference row
- Skip UCSC `track` and `browser` header lines in BED files and bedGraph input to
  `clodius aggregate bedgraph`

v0.22.2

- Fix `tile_functions_fasta` crash when sequence column contains empty/missing
  values: skip non-string entries (pandas `NaN`) before calling `aligner.map()`
  to avoid `AttributeError: 'float' object has no attribute 'encode'`
- Fix `tile_functions_parasail` D/I CIGAR inversion: `nw_trace_scan_profile_16`
  returns a CIGAR from the profile's perspective, so insertion and deletion ops
  were swapped relative to SAM convention; normalize before parsing
- Fix `cigar_to_subs` bounds guard: skip X ops that would index past the end of
  the reference (triggered when query sequences are longer than the reference)
- Add insertion and deletion generation to `sequence_pileup.py` benchmark
  (Poisson-sampled ~3 insertions and ~3 deletions per sequence in addition to SNPs)

Cv0.22.1

- Fix release to actually include latest files

v0.22.0

- Add parasail alignment backend to pileup tile functions (`tile_functions_parasail`,
  `cigar_to_subs`) and expose it via a `method` parameter on `get_pileup_alignment_data`
  (~9× faster than BioPython PairwiseAligner on large batches)
- Fix `get_pileup_alignment_data` tile ID bug (`"0.0"` → `"x.0.0"`) and rename
  return key `"type"` → `"tileset_info"` for consistency
- Make `csv_sequence_tileset_functions` import lazy to avoid pulling in `smart_open`
  on every `import clodius.tiles.pileup`

v0.21.1

- Ability to pass in feature_type to clodius single_tile function

v0.21.0

- Huge set of changes to support file-pointer based tileset functions

v0.20.4

- Fix overflow issue in cooler files

v0.20.3

- Add chromsizes tileset_info function

v0.20.2

- Convert cooler chromsizes to int64 to prevent overflow error with recent versions of h5py and numpy

v0.20.1

- Remove use of deprecated `max_chunk` argument from cooler tile fetcher.

v0.20.0

- remove `numpy` from setup requires
- Use builtin `warnings` module instead of relying on alias from `numpy`.
- Replace instances of `.iteritems()` with `.items()`

v0.19.0

- Fix decoding error in multivec tileset info
- Allow JSON in multivec tileset info

v0.18.1

- Don't pin versions in requirements.txt

v0.18.0

- Added bigwigs_to_multivec command
- Bumped dask version
- Bumped pandas version

v0.17.1

- Fix narrow npmatrix tile fetching bug

v0.17.0

- Updated the BAM file fetcher to do more efficient substitution loading
- Include strand, cigars, and other metadata from reads
- Added tabix loader that can be estimated to estimate the size of data in a region of a BAM file
- Add FASTA tileset

v0.16.0

- Return `chromsizes` as a single array in beddb `tileset_info`
- [BREAKING] Remove the `chrom_names` and `chrom_sizes` fields in the beddb tileset info

v0.15.4

- Remove type=bool from bedpe aggregate function to fix "Got secondary option for non-boolean flag" error
- No default assembly

v0.15.2

- More informative error message when doing bedfile_to_multivec conversion

v0.15.1

- Added support for multivec `row_infos` stored under `/info/row_infos` as an hdf5 utf-8 string dataset.

v0.15.0

- Improve performance of `clodius aggregate bedpe` using sqlite batch inserts, transactions, and PRAGMAs
- Show default values for `clodius aggregate bedpe -h`
- Add short options to `clodius aggregate bedpe`
- Make `clodius aggregate bedpe --chromosome` actually do something
- For bedpedb 1D tiles, retrieve entries where either regions at least partially overlaps with a tile
- Harmonize bedpedb tile getter names

v0.14.3

- Small bug when retrieving tile 0.0 from bam files
- More accurate generation of multivec tiles that span across chromosomes

v0.14.2

- Make sure that chromsizes are serialized as ints

v0.14.1

- Natural ordering of bam file chromosomes

v0.14.0

- Add "name" field to `beddb` format

v0.13.1

- Fix returned header values

v0.13.0

- Ran black on the entire code base
- Introduced versions to beddb and bed2ddb files
- Added zoom level to the r-tree index

v0.12.0

- Added tile queries for bigBed files, using score data (if available) to threshold those elements returned, based on a specified or default maximum.

v0.11.5

- Add tiles function and test for multivec. It can be used in higlass-python and higlass server.

v0.11.4

- Modified bedfile_to_multivec conversion to retain lines in which the end coordinate is not a multiple of the resolution.
  It adds an extra bin for the remainder. It also displays an error when start coordinate is not multiple of resolution
- Fix bug to handle headers.
- Modified create_multivec_multires for states files to show only the contents of the first column of the row_infos file as the name of the state.

v0.11.3

- Maintenance: Switched from nose to pytest and added coverage reporting.
- Use columnar format for BAM reads return values

v0.11.2

- Added `max_tile_width` parameter to ct.bam.tiles() so that users can set a
  limit on how large of a region data is returned for

v0.11.0

- Added bamfile support

v0.10.12

- Simplified density tiles generator.
- Fix error with `npvector` tileset_info.
- Add `__version__`.

v0.10.11

- Calculate np.nan on the fly if not available for npvector tracks

v0.10.10

- Fix error in bedfile_to_multivec conversion when encountering value-less files
- Update the bedpe aggregator to fix the error in using a chromsizes file
- Make tsv_to_mrmatrix more flexible and add it to the exported scripts.
- Display more meaningful error messages when encountering unknown chromosomes or assemblies
- Removed redundant multivec function
- Removed obsolete bigwig function
- Make tsv_to_mrmatrix more flexible and add it to the exported
- Detect non-symmetric square coolers using the storage-mode metadata. Support for the symmetric property is retained for the legacy mcool format.

v0.10.7

- Changed bins_per_dimension in npvector.tileset_info to match the value in
  in npvector.tiles (1024)

v0.10.5

- Removed slugid decode

v0.10.2 (2019-02-06)

- new option to import a "states" file format, a bed file with categorical data, e.g. from chromHMM to multivec format.
- while converting a bed file to multivec, each segment can now be a multiple of base_resolution,
  rather than exactly match the base_resolution

v0.10.1 (2019-01-22)

- Removed a buggy print statement from the conversion script

v0.9.5 (2018-11-11)

- If the start position is greater than the end position, switch them around

v0.9.0 (2018-05-07)

- Removed clodius aggregate bigwig

v0.8.0 (2018-05-06)

- Bug fixes
- GeoJSON aggregation
- Multivec tiles

v0.7.4 (2018-02-14)

- Greatly sped up bedfile aggregation and fixed the maximum per tile limiting

v0.7.3 (2018-01-31)

- Use random importance by default

v0.7.2 (2017-12-04)

- Populate the xEnd field

v0.7.1 (2017-12-04)

- Added the 'header' field to beddb tiles

v0.7.0 (2017-10-04)

- Replaced get_2d_tile with get_2d_tiles
- Replaced get_tile with get_tiles

v0.6.5 (2017-07-14)

- Added a delimiter option to bedfiles
- Fixed beddb uid decoding
- Adding decoding to slugid.nice() methods

v0.6.0-0.6.4 (2017-07-13)

- python3 support

v0.5.0

- Added clodius aggregate bedpe
- More extensive unit tests

v0.4.7

- Renamed tsv to bedlike

v0.4.6

- Bug fixes in tile-text-file (tsv tiling)

v0.4.3

- When extracting a certain chromosome, place features at the position of the
  chromosome
