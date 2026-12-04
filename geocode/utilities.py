"""
Utilities for the Geocode library.

- Ethan Jones <ejones18@sheffield.ac.uk>
- Jamie Taylor <jamie.taylor@sheffield.ac.uk>
- First Authored: 2022-10-19
"""

import io
import sys
import logging
import requests
import json
from pathlib import Path
from typing import Optional, Iterable, Tuple, Union, List, Dict

import geopandas as gpd
import pandas as pd
import pyproj
import py7zr


class GenericException(Exception):
    """A generic exception for anticipated errors."""

    def __init__(self, msg, err=None):
        self.msg = msg
        if err is not None:
            self.msg += f"\n{repr(err)}"
        logging.exception(self.msg)

    def __str__(self):
        return self.msg


def print_progress(iteration, total, prefix="", suffix="", decimals=2, bar_length=100):
    """
    Call in a loop to create terminal progress bar.

    Parameters
    ----------
    `iteration` : int
        current iteration (required)
    `total` : int
        total iterations (required)
    `prefix` : string
        prefix string (optional)
    `suffix` : string
        suffix string (optional)
    `decimals` : int
        number of decimals in percent complete (optional)
    `bar_length` : int
        character length of bar (optional)

    Notes
    -----
    Taken from `Stack Overflow <http://stackoverflow.com/a/34325723>`_.
    """
    filled_length = int(round(bar_length * iteration / float(total)))
    percents = round(100.00 * (iteration / float(total)), decimals)
    progress_bar = "#" * filled_length + "-" * (bar_length - filled_length)
    sys.stdout.write(
        "\r%s |%s| %s%s %s" % (prefix, progress_bar, percents, "%", suffix)
    )
    sys.stdout.flush()
    if iteration == total:
        sys.stdout.write("\n")
        sys.stdout.flush()


def query_yes_no(question, default="yes"):
    """
    Ask a yes/no question via input() and return the answer as boolean.

    Parameters
    ----------
    `question` : string
        The question presented to the user.
    `default` : string
        The presumed answer if the user just hits <Enter>. It must be "yes" (the default), "no" or
        None (meaning an answer is required of the user).

    Returns
    -------
    boolean
        Return value is True for "yes" or False for "no".

    Notes
    -----
    See http://stackoverflow.com/a/3041990
    """
    valid = {"yes": True, "y": True, "ye": True, "no": False, "n": False}
    if default is None:
        prompt = " [y/n] "
    elif default == "yes":
        prompt = " [Y/n] "
    elif default == "no":
        prompt = " [y/N] "
    else:
        raise ValueError("invalid default answer: '%s'" % default)
    while True:
        sys.stdout.write(question + prompt)
        choice = input().lower()
        if default is not None and choice == "":
            return valid[default]
        if choice in valid:
            return valid[choice]
        sys.stdout.write("Please respond with 'yes' or 'no' (or 'y' or 'n').\n")


def geocode(
    self,
    postcodes: Optional[Iterable[str]] = None,
    addresses: Optional[Iterable[str]] = None,
) -> List[Tuple[float, float, int]]:
    """
    Geocode several postcodes and/or addresses.

    Parameters
    ----------
    `postcodes` : iterable of strings
        The postcodes (or partial postcodes) to geocode. Must align with *addresses* if both are
        passed.
    `addresses` : iterable of strings
        The addresses to geocode. Must align with *postcodes* if both are passed. If addresses
        are passed, the GMaps API will be used since OS Code Point Open does not provide address
        lookup.

    Returns
    -------
    list of tuples
        The output list will align with the input postcodes/addresses, with each element being a
        tuple containing: latitude (float), longitude (float), status code (int). The status
        code shows the quality of the postcode lookup - use the class attribute
        *self.status_codes* (a dict) to get a string representation.

    Notes
    -----
    The input iterables can be any Python object which can be interpreted by Pandas.DataFrame()
    e.g. a list, tuple, Numpy array etc.
    If you pass only postcodes, this method will priotiise OS Code Point Open as the geocoder.
    If a postcode fails to geocode using OS CPO, it will be geocoded with GMaps.
    """
    raise utilities.GenericException("Function is deprecated")
    results = []
    if postcodes is None and addresses is None:
        raise utilities.GenericException(
            "You must pass either postcodes or addresses, or both."
        )
    postcodes = [None for a in addresses] if postcodes is None else list(postcodes)
    addresses = [None for p in postcodes] if addresses is None else list(addresses)
    logging.debug(
        "Geocoding %s postcodes (%s addresses)", len(postcodes), len(addresses)
    )
    inputs = pd.DataFrame({"input_postcode": postcodes, "input_address": addresses})
    inputs["id"] = np.arange(inputs.shape[0])
    results = inputs.merge(
        self.cache, how="left", on=["input_postcode", "input_address"]
    )
    results_cols = ["latitude", "longitude", "match_status"]
    if not results.latitude.isnull().any():
        return results[results_cols].to_records(index=False)
    use_cpo = results.latitude.isnull() & results.input_address.isnull()
    if use_cpo.any():
        logging.debug("Geocoding %s postcodes using Code Point Open", use_cpo.sum())
        results.loc[use_cpo, results_cols] = cpo_manager.cpo_geocode(
            inputs.loc[use_cpo, ["input_postcode"]]
        )[results_cols]
        logging.debug(
            "Successfully geocoded %s postcodes using Code Point Open",
            (results.latitude.notnull()).sum(),
        )
    use_gmaps = results.latitude.isnull()
    if use_gmaps.any():
        logging.debug(
            "Geocoding %s postcodes/addresses using Google Maps", use_gmaps.sum()
        )
        gmaps_geocode = lambda i: gmaps_manager.gmaps_geocode_one(
            i.input_postcode, i.input_address
        )
        results.loc[use_gmaps, results_cols] = inputs.loc[use_gmaps].apply(
            gmaps_geocode, axis=1
        )[results_cols]
        logging.debug(
            "Successfully geocoded %s postcodes/addresses using Google Maps",
            (use_gmaps & results.latitude.notnull()).sum(),
        )
    results["match_status"] = results.match_status.astype(int)
    logging.debug("Adding postcodes/addresses to cache")
    cache = pd.concat(
        [self.cache, results[results.latitude.notnull()].drop(columns="id")],
        ignore_index=True,
    )
    self.cache = cache.drop_duplicates(
        subset=["input_postcode", "input_address"], keep="last", ignore_index=True
    )
    return results[results_cols].to_records(index=False)


def geocode_one(
    self, postcode: Optional[str] = None, address: Optional[str] = None
) -> Tuple[float, float, int]:
    """
    Geocode a single postcode and/or address.

    Parameters
    ----------
    `postcode` : string
        The postcode (or partial postcode) to geocode.
    `address` : string
        The address to geocode. If address is passed, the GMaps API will be used since OS Code
        Point Open does not provide address lookup.

    Returns
    -------
    tuple
        A tuple containing: latitude (float), longitude (float), status code (int). The status
        code shows the quality of the postcode lookup - use the class attribute
        *self.status_codes* (a dict) to get a string representation.

    Notes
    -----
    If you pass only postcode, this method will priotiise OS Code Point Open as the geocoder.
    If a postcode fails to geocode using OS CPO, it will be geocoded with GMaps.
    """
    raise utilities.GenericException("Function is deprecated")
    if postcode is None and address is None:
        raise utilities.GenericException(
            "You must specify either a postcode or an address, or both."
        )
    if address is None:
        lat, lon, status = cpo_manager.cpo_geocode_one(postcode)
        if status > 0:
            return lat, lon, status
    return gmaps_manager.gmaps_geocode_one(postcode, address).to_records(index=False)


def reverse_geocode(
    coords: List[Tuple[float, float]],
    regions: Dict,
    max_distance: Optional[float] = None,
) -> List:
    """
    Generic method to reverse-geocode x, y coordinates to regions.

    Parameters
    ----------
    `coords` : list of tuples
        A list of tuples containing (y, x).
    `regions` : gpd.GeoDataFrame
        A GeoDataFrame containing the regions to reverse-geocode against. The GeoDataFrame must have a crs.
    `max_distance` : float, optional
        The maximum distance in meters to search for the nearest region if the coords do not fall
        within a region boundary. If None, no nearest search will be performed.

    Returns
    -------
    list
        The region IDs that the input coords fall within. Any coords which do not fall inside an
        LLSOA boundary will return None.
    """
    x_coords, y_coords = zip(*[(x, y) for y, x in coords])
    coords = gpd.GeoDataFrame(
        {"geometry": gpd.points_from_xy(x_coords, y_coords)}, crs="EPSG:4326"
    ).to_crs(regions.crs)
    regions.set_index("region_id", inplace=True)
    joined = regions.sjoin(coords, how="right").to_crs(regions.crs)
    # Remove coords which fall on the boundary of multiple regions by deduplicating
    joined = joined[~joined.index.duplicated(keep="first")]
    # Perform sjoin nearest on coords that wasn't reverse-geocoded to a region
    na_geolocations = joined[joined["region_id"].isna()].copy()
    if not na_geolocations.empty and max_distance is not None:
        logging.info(
            f"Couldn't reverse-geocode {na_geolocations.shape[0]} geolocation(s) using sjoin - "
            f"Using nearest join to reverse-geocode within {max_distance} meters."
        )
        nearest = gpd.sjoin_nearest(
            na_geolocations[["geometry"]],
            regions,
            how="left",
            max_distance=max_distance,
            distance_col="distance",
        )
        joined.update(nearest, overwrite=False)
    joined["region_id"] = joined["region_id"].where(pd.notna(joined["region_id"]), None)
    if "GSPGroup" in joined.columns:
        joined["GSPGroup"] = joined["GSPGroup"].replace({pd.NA: None})
        return list(zip(joined["region_id"], joined["GSPGroup"]))
    return joined["region_id"].tolist()


def _fetch_from_ons_api(url, proxies=None, ssl_verify=True):
    """Download data from the ONS ARCGIS API which uses pagination."""
    exceeded_transfer_limit = True
    offset = 0
    record_count = 2000
    pages = []
    while exceeded_transfer_limit:
        url_ = f"{url}&resultOffset={offset}&resultRecordCount={record_count}"
        success, api_response = fetch_from_api(
            url_, proxies=proxies, ssl_verify=ssl_verify
        )
        if success:
            page = json.loads(api_response.text)
            exceeded_transfer_limit = (
                "properties" in page
                and "exceededTransferLimit" in page["properties"]
                and page["properties"]["exceededTransferLimit"]
            )
            pages.append(page)
            offset += record_count
        else:
            raise GenericException(
                "Encountered an error while extracting LLSOA data from ONS API."
            )
    return pages


def fetch_from_api(url, proxies=None, ssl_verify=True):
    """Generic function to GET data from web API with retries."""
    retries = 0
    while retries < 3:
        try:
            response = requests.get(url, proxies=proxies, verify=ssl_verify)
            response.raise_for_status()
            if response.status_code != 200:
                retries += 1
                continue
            return 1, response
        except:
            retries += 1
    return 0, None


def latlon2bng(lons: List[float], lats: List[float]) -> Tuple[List[float], List[float]]:
    """
    Convert latitudes and longitudes (WGS 1984) to Eastings and Northings (a.k.a British
    National Grid a.k.a OSGB 1936).

    Parameters
    ----------
    `lons` : list of floats
        Corresponding longitude co-ordinates in WGS 1984 CRS.
    `lats` : list of floats
        Corresponding latitude co-ordinates in WGS 1984 CRS.

    Returns
    -------
    `eastings` : list of floats or ints
        Easting co-ordinates.
    `northings` : list of floats or ints
        Northing co-ordinates.

    Notes
    -----
    Be careful! This method uses the same convention of ordering (eastings, northings) and
    (lons, lats) as pyproj i.e. (x, y). Elsewhere in this module the convention is typically
    (lats, lons) due to personal preference.
    """
    proj = pyproj.Transformer.from_crs(4326, 27700, always_xy=True)
    eastings, northings = proj.transform(lons, lats)
    return eastings, northings


def bng2latlon(
    eastings: Iterable[Union[float, int]], northings: Iterable[Union[float, int]]
) -> Tuple[List[float], List[float]]:
    """
    Convert Eastings and Northings (a.k.a British National Grid a.k.a OSGB 1936) to latitudes
    and longitudes (WGS 1984).
    Parameters
    ----------
    `eastings` : iterable of floats or ints
        Easting co-ordinates.
    `northings` : iterable of floats or ints
        Northing co-ordinates.
    Returns
    -------
    `lons` : list of floats
        Corresponding longitude co-ordinates in WGS 1984 CRS.
    `lats` : list of floats
        Corresponding latitude co-ordinates in WGS 1984 CRS.
    Notes
    -----
    Be careful! This method uses the same convention of ordering (eastings, northings) and
    (lons, lats) as pyproj i.e. (x, y). Elsewhere in this module the convention is typically
    (lats, lons) due to personal preference.
    """
    proj = pyproj.Transformer.from_crs(27700, 4326, always_xy=True)
    lons, lats = proj.transform(eastings, northings)
    return lons, lats


def add_latlon(
    df: pd.DataFrame,
    eastings_col: str,
    northings_col: str,
    lat_col: str = "latitude",
    lon_col: str = "longitude",
) -> pd.DataFrame:
    """
    Add latitude and longitude columns to a DataFrame containing Eastings and Northings.

    Parameters
    ----------
    `df` : pd.DataFrame
        A DataFrame containing columns of Eastings and Northings.
    `eastings_col` : str
        The name of the column in `df` containing Eastings.
    `northings_col` : str
        The name of the column in `df` containing Northings.
    `lat_col` : str, optional
        The name of the latitude column to add to `df`. Default is "latitude".
    `lon_col` : str, optional
        The name of the longitude column to add to `df`. Default is "longitude".

    Returns
    -------
    pd.DataFrame
        The input DataFrame with added latitude and longitude columns.
    """
    df = gpd.GeoDataFrame(
        df,
        geometry=gpd.points_from_xy(df[eastings_col], df[northings_col]),
        crs="EPSG:27700",
    )
    df.to_crs("EPSG:4326", inplace=True)
    df[lat_col] = df.geometry.y
    df[lon_col] = df.geometry.x
    return df


def extract_from_7z(archive_path: Path, file_to_extract: str, tmp_dir: str):
    """
    Extract a file from a .7z archive.

    Parameters
    ----------
    `archive_path` : Path
        Path to the .7z archive.
    `file_to_extract` : str
        The filename to extract (e.g. "OutputArea2011_EoR_WGS84.geojson").
    `tmp_dir` : str
        Path to the temporary directory to extract into.
    """
    with py7zr.SevenZipFile(str(archive_path), mode="r") as archive:
        archive.extract(path=tmp_dir, targets=[file_to_extract])


def read_csv_from_7z(archive_path: Path, file_to_read: str, **kwargs):
    """
    Extract a CSV file from a .7z archive directly into memory.

    Parameters
    ----------
    `archive_path` : Path
        Path to the .7z archive.
    `file_to_read` : str
        The CSV filename to extract.
    `**kwargs`
        Additional keyword arguments passed to `pd.read_csv`.

    Returns
    -------
    `pd.DataFrame`
        The extracted CSV file as a DataFrame.
    """

    class InMemoryBuffer(io.BytesIO):
        """
        A BytesIO buffer that ignores `close()` so py7zr does not discard
        the extracted bytes before they can be read.
        """

        def close(self):
            pass

    class InMemoryFactory:
        """
        A factory for py7zr to extract files into memory rather than to disk.
        """

        def __init__(self):
            self.files = {}

        def create(self, filename):
            buffer = InMemoryBuffer()
            self.files[filename] = buffer
            return buffer

    factory = InMemoryFactory()

    with py7zr.SevenZipFile(str(archive_path), mode="r") as archive:
        archive.extract(targets=[file_to_read], factory=factory)
    factory.files[file_to_read].seek(0)
    return pd.read_csv(factory.files[file_to_read], **kwargs)
