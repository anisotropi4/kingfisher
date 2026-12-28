#!/usr/bin/env python3
"""process-pool3: multiprocess create crs file for python 3.15"""

import io
import os
from concurrent.futures import ProcessPoolExecutor, as_completed

import geopandas as gp
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
from matplotlib.figure import Figure
from matplotlib.transforms import offset_copy
from pyogrio.errors import DataLayerError, DataSourceError

_WORKER_BACKGROUND: np.ndarray | None = None
_WORKER_NX_MODEL: gp.GeoDataFrame | None = None
_WORKER_BBOX: np.ndarray | None = None


def _init_worker(
    background: np.ndarray, nx_model: gp.GeoDataFrame, bbox: np.ndarray
) -> None:
    """Store (or load from disk) the common base image once per worker."""
    global _WORKER_BACKGROUND, _WORKER_NX_MODEL, _WORKER_BBOX
    _WORKER_BACKGROUND = background
    _WORKER_NX_MODEL = nx_model
    _WORKER_BBOX = bbox


def get_figsize(
    total_bounds: np.ndarray, dpi: int = 300, pad_px: int = 100
) -> (tuple, tuple):
    """get_scale:"""
    bbox_w, bbox_h = np.diff(total_bounds.reshape(-2, 2).T).ravel()
    width_px = 1395 - 2 * pad_px
    height_px = round(width_px * (bbox_h / bbox_w))

    ax_w = width_px + 2 * pad_px
    ax_h = height_px + 2 * pad_px

    figsize = (ax_w / dpi, ax_h / dpi)
    axsize = (pad_px / ax_w, pad_px / ax_h, width_px / ax_w, height_px / ax_h)
    return figsize, axsize


def get_mainland() -> (np.ndarray, np.ndarray):
    """get_background:"""
    mainland = gp.read_file("data/ine.gpkg", layer="mainland")
    dpi = 300
    s = mainland.total_bounds
    s = np.concat([np.floor(s[[0, 1]]), np.ceil(s[[2, 3]])]).astype(int)
    figsize, ax_size = get_figsize(s, dpi)
    fig = Figure(figsize=figsize, dpi=dpi)
    ax = fig.add_axes(ax_size)
    fig.patch.set_facecolor("#d4ebf2")
    mainland.plot(ax=ax, color="white")
    ax.set_xlim(*s[[0, 2]])
    ax.set_ylim(*s[[1, 3]])
    ax.set_aspect("auto")
    ax.set_axis_off()
    # fig.savefig("bg-image.png", dpi=dpi)
    io_buffer = io.BytesIO()
    fig.savefig(io_buffer, format="raw", dpi=dpi)
    io_buffer.seek(0)
    bbox = np.asarray(fig.bbox.bounds, dtype=np.int64)
    r = np.reshape(
        np.frombuffer(io_buffer.getvalue(), dtype=np.uint8), tuple(bbox[[3, 2]]) + (-1,)
    )
    io_buffer.close()
    return r, s


def get_image(
    gf: gp.GeoDataFrame, df: pd.DataFrame, crs: str, year: str, bbox: np.ndarray
) -> np.ndarray:
    """get_image:"""
    dpi = 300
    figsize, ax_size = get_figsize(bbox, dpi)
    fig = Figure(figsize=figsize, dpi=dpi)
    ax = fig.add_axes(ax_size)
    gf["lw"] = 0.0
    if df[year].sum() > 0.0:
        gf["lw"] = get_linear_lw(df[year])
    gf["lw"] = gf["lw"].fillna(0.0)
    title = ax.set_title(f"{crs} {year[:4]}-{year[6:]}", loc="left")
    title.set_transform(
        offset_copy(title.get_transform(), fig=fig, x=-72, y=12, units="dots")
    )
    gf.plot(ax=ax, linewidth=gf["lw"], color="orange")
    # ax.set_title(f"{crs} {year[:4]}-{year[6:]}", y=1.0, x=0.0, pad=-12, loc="left")

    ax.set_xlim(*bbox[[0, 2]])
    ax.set_ylim(*bbox[[1, 3]])
    ax.set_aspect("auto")
    ax.set_axis_off()
    # fig.savefig("output.png", dpi=dpi, transparent=True)
    io_buffer = io.BytesIO()
    fig.savefig(io_buffer, format="raw", dpi=300)
    io_buffer.seek(0)
    imbox = np.asarray(fig.bbox.bounds, dtype=np.int64)
    r = np.reshape(
        np.frombuffer(io_buffer.getvalue(), dtype=np.uint8),
        tuple(imbox[[3, 2]]) + (-1,),
    )
    io_buffer.close()
    return r


def get_linear_lw(line: pd.Series) -> pd.Series:
    """get_linear_lw: linear line-width

    :param line:

    """
    r = line / 5.0e6
    r = (11.9 * r) + 0.1
    ix = line == 0
    r[ix] = 0.0
    return r


def write_image(
    filename: str,
    *,
    background: np.ndarray | None = None,
    nx_model: gp.GeoDataFrame | None = None,
    bbox: np.ndarray | None = None,
) -> str:
    """write_image: output image file"""
    if ".parquet" not in filename:
        return f"error: {filename}"
    crs = filename.replace(".parquet", "")
    try:
        df = pd.read_parquet(f"output/{filename}")
    except (DataSourceError, DataLayerError):
        print(f"ERROR: {crs}")
        return crs
    financial_year = [i for i in df.columns if i[:2] == "20"]
    print(crs)
    bg = background if background is not None else _WORKER_BACKGROUND
    gf = nx_model if nx_model is not None else _WORKER_NX_MODEL
    bbox = bbox if bbox is not None else _WORKER_BBOX
    for year in financial_year:
        filepath = f"image/{crs[0]}/{crs}-{year}-rail.png"
        if os.path.isfile(filepath):
            print(f"{crs} {year} found")
            continue
        if (gf.type != "LineString").all():
            continue
        print(f"{crs} {year} write")
        im = get_image(gf, df, crs, year, bbox)
        mask = np.all(im == 255, axis=-1)
        imout = bg.copy()
        imout[~mask] = im[~mask]
        plt.imsave(filepath, imout)
        plt.close()
    return crs


def main():
    """main:"""
    background, bbox = get_mainland()
    nx_model = (
        gp.read_file("work/odm-path.gpkg", layer="simple_edge")
        .set_index(["source", "target"])
        .sort_index()
    )
    filelist = sorted(os.listdir("output"))
    with ProcessPoolExecutor(
        initializer=_init_worker,
        initargs=(background, nx_model, bbox),
    ) as executor:
        futures = {executor.submit(write_image, filename=i): i for i in filelist}
        for future in as_completed(futures):
            note = futures[future]
            try:
                write = future.result()
                print(f"{write} complete")
            except Exception as e:
                print(f"error {note}: {e}")


if __name__ == "__main__":
    main()
