import logging

import click

from .aggregate import aggregate


@aggregate.command("msa")
@click.argument("filepath", metavar="FILEPATH")
@click.option("--output-file", "-o", required=True, help="The HDF5 file to write")
@click.option(
    "--chunk-columns",
    default=1 << 18,
    show_default=True,
    help="Alignment columns held in memory at once (times the row count, in bytes)",
)
@click.option(
    "--assembly",
    default=None,
    help="The reference's genome, stored in the file. By default the assembly the "
    "reference is named after (hg38 of hg38.chr22)",
)
@click.option(
    "--chromsizes-filename",
    default=None,
    help="A tab-separated file of the reference genome's chromosomes and lengths, "
    "stored in the file instead of an assembly's",
)
def msa(filepath, output_file, chunk_columns, assembly, chromsizes_filename):
    """
    Pre-aggregate a MAF alignment for the higlass-msa track.

    Writes the raw cells and every zoom level, so a tile server only has to slice.
    """
    from clodius.chromosomes import load_chromsizes
    from clodius.msa import build_msa

    logging.basicConfig(level=logging.INFO)
    chromsizes = None
    if assembly or chromsizes_filename:
        _, names, sizes = load_chromsizes(chromsizes_filename, assembly)
        chromsizes = [(name, int(size)) for name, size in zip(names, sizes)]
    summary = build_msa(filepath, output_file, chunk_columns=chunk_columns, chromsizes=chromsizes)
    click.echo(
        f"{summary['rows']} rows x {summary['columns']} columns, "
        f"resolutions {summary['resolutions']} -> {output_file}"
    )
