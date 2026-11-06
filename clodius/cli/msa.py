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
def msa(filepath, output_file, chunk_columns):
    """
    Pre-aggregate a MAF alignment for the higlass-msa track.

    Writes the raw cells and every zoom level, so a tile server only has to slice.
    """
    from clodius.msa import build_msa

    logging.basicConfig(level=logging.INFO)
    summary = build_msa(filepath, output_file, chunk_columns=chunk_columns)
    click.echo(
        f"{summary['rows']} rows x {summary['columns']} columns, "
        f"resolutions {summary['resolutions']} -> {output_file}"
    )
