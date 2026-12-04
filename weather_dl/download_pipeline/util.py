# Copyright 2022 Google LLC
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
import datetime
from dateutil.relativedelta import relativedelta
import geojson
import hashlib
import itertools
import logging
import os
import shutil
import socket
import subprocess
import sys
import typing as t

import numpy as np
import pandas as pd
from apache_beam.io.gcp import gcsio
from apache_beam.utils import retry
from xarray.core.utils import ensure_us_time_resolution
from urllib.parse import urlparse
from google.api_core.exceptions import BadRequest

logger = logging.getLogger(__name__)

LATITUDE_RANGE = (-90, 90)
LONGITUDE_RANGE = (-180, 180)
GLOBAL_COVERAGE_AREA = [90, -180, -90, 180]


# aria2c exit code for HTTP 404 (Resource not found); HTTP 403 exits with 22 and logs status=403.
_ARIA2_EXIT_RESOURCE_NOT_FOUND = 3


class StaleDownloadUrlError(Exception):
    """Raised when a download URL returns HTTP 403 or 404."""


def _retry_if_valid_input_but_server_or_socket_error_and_timeout_filter(exception) -> bool:
    # Fail fast so callers can re-fetch a fresh URL instead of retrying a dead one.
    if isinstance(exception, StaleDownloadUrlError):
        return False
    if isinstance(exception, socket.timeout):
        return True
    if isinstance(exception, TimeoutError):
        return True
    # To handle the concurrency issue in BigQuery.
    if isinstance(exception, BadRequest):
        return True
    return retry.retry_if_valid_input_but_server_error_and_timeout_filter(exception)


class _FakeClock:
    def sleep(self, value):
        pass


def retry_with_exponential_backoff(fun):
    """A retry decorator that doesn't apply during test time."""
    clock = retry.Clock()

    # Use a fake clock only during test time...
    if 'unittest' in sys.modules.keys():
        clock = _FakeClock()

    return retry.with_exponential_backoff(
        retry_filter=_retry_if_valid_input_but_server_or_socket_error_and_timeout_filter,
        clock=clock,
    )(fun)


# TODO(#245): Group with common utilities (duplicated)
def ichunked(iterable: t.Iterable, n: int) -> t.Iterator[t.Iterable]:
    """Yield evenly-sized chunks from an iterable."""
    input_ = iter(iterable)
    try:
        while True:
            it = itertools.islice(input_, n)
            # peek to check if 'it' has next item.
            first = next(it)
            yield itertools.chain([first], it)
    except StopIteration:
        pass


# TODO(#245): Group with common utilities (duplicated)
def copy(src: str, dst: str) -> None:
    """Copy data via `gsutil` or local filesystem."""
    is_gs = src.startswith("gs://") or dst.startswith("gs://")
    try:
        if is_gs:
            subprocess.run(['gcloud', 'storage', 'cp', src, dst], check=True,
                           capture_output=True, text=True, input="n/n")
        else:
            os.makedirs(os.path.dirname(dst) or '.', exist_ok=True)
            shutil.copy(src, dst)
    except Exception as e:
        error_detail = getattr(e, "stderr", str(e)).strip()
        msg = f"Failed to copy {src!r} to {dst!r} due to {error_detail}"
        logger.error(msg)
        raise EnvironmentError(msg) from e


# TODO(#245): Group with common utilities (duplicated)
def to_json_serializable_type(value: t.Any) -> t.Any:
    """Returns the value with a type serializable to JSON"""
    # Note: The order of processing is significant.
    logger.debug('Serializing to JSON')

    if pd.isna(value) or value is None:
        return None
    elif np.issubdtype(type(value), np.floating):
        return float(value)
    elif isinstance(value, np.ndarray):
        # Will return a scaler if array is of size 1, else will return a list.
        return value.tolist()
    elif isinstance(value, datetime.datetime) or isinstance(value, str) or isinstance(value, np.datetime64):
        # Assume strings are ISO format timestamps...
        try:
            value = datetime.datetime.fromisoformat(value)
        except ValueError:
            # ... if they are not, assume serialization is already correct.
            return value
        except TypeError:
            # ... maybe value is a numpy datetime ...
            try:
                value = ensure_us_time_resolution(value).astype(datetime.datetime)
            except AttributeError:
                # ... value is a datetime object, continue.
                pass

        # We use a string timestamp representation.
        if value.tzname():
            return value.isoformat()

        # We assume here that naive timestamps are in UTC timezone.
        return value.replace(tzinfo=datetime.timezone.utc).isoformat()
    elif isinstance(value, np.timedelta64):
        # Return time delta in seconds.
        return float(value / np.timedelta64(1, 's'))
    # This check must happen after processing np.timedelta64 and np.datetime64.
    elif np.issubdtype(type(value), np.integer):
        return int(value)

    return value


def fetch_geo_polygon(area: t.Union[list, str]) -> str:
    """Calculates a geography polygon from an input area."""
    # Ref: https://confluence.ecmwf.int/pages/viewpage.action?pageId=151520973
    if isinstance(area, str):
        # European area
        if area == 'E':
            area = [73.5, -27, 33, 45]
        # Global area
        elif area == 'G':
            area = GLOBAL_COVERAGE_AREA
        else:
            raise RuntimeError(f'Not a valid value for area in config: {area}.')

    n, w, s, e = [float(x) for x in area]
    if s < LATITUDE_RANGE[0]:
        raise ValueError(f"Invalid latitude value for south: '{s}'")
    if n > LATITUDE_RANGE[1]:
        raise ValueError(f"Invalid latitude value for north: '{n}'")
    if w < LONGITUDE_RANGE[0]:
        raise ValueError(f"Invalid longitude value for west: '{w}'")
    if e > LONGITUDE_RANGE[1]:
        raise ValueError(f"Invalid longitude value for east: '{e}'")

    # Define the coordinates of the bounding box.
    coords = [[w, n], [w, s], [e, s], [e, n], [w, n]]

    # Create the GeoJSON polygon object.
    polygon = geojson.dumps(geojson.Polygon([coords]))
    return polygon


def get_file_size(path: str) -> float:
    parsed_gcs_path = urlparse(path)
    if parsed_gcs_path.scheme != 'gs' or parsed_gcs_path.netloc == '':
        return os.stat(path).st_size / (1024 ** 3) if os.path.exists(path) else 0
    else:
        return gcsio.GcsIO().size(path) / (1024 ** 3) if gcsio.GcsIO().exists(path) else 0


def get_wait_interval(num_retries: int = 0) -> float:
    """Returns next wait interval in seconds, using an exponential backoff algorithm."""
    if 0 == num_retries:
        return 0
    return 2 ** num_retries


def generate_md5_hash(input: str) -> str:
    """Generates md5 hash for the input string."""
    return hashlib.md5(input.encode('utf-8')).hexdigest()


def download_with_aria2(url: str, path: str, raise_stale_url_error: bool = False) -> None:
    """Downloads a file from the given URL using the `aria2c` command-line utility,
    with options set to improve download speed and reliability.

    If `raise_stale_url_error` is True, an HTTP 403/404 response raises `StaleDownloadUrlError`
    (which is not retried) so the caller can request a fresh URL. Otherwise, the original
    `CalledProcessError` is re-raised, preserving the existing retry behavior.
    """
    dir_path, file_name = os.path.split(path)
    try:
        subprocess.run(
            ['aria2c', '-x', '16', '-s', '16', url, '-d', dir_path, '-o', file_name, '--allow-overwrite'],
            check=True,
            capture_output=True)
    except subprocess.CalledProcessError as e:
        stderr = (e.stderr or b'').decode('utf-8', errors='replace').strip()
        stdout = (e.stdout or b'').decode('utf-8', errors='replace').strip()
        details = '\n'.join(part for part in (stderr, stdout) if part)
        logger.error(
            f'Failed download from server {url!r} to {path!r} '
            f'(exit code {e.returncode}) due to {details}'
        )
        is_stale_url = (
            e.returncode == _ARIA2_EXIT_RESOURCE_NOT_FOUND or 'status=403' in details or 'status=404' in details
        )
        if raise_stale_url_error and is_stale_url:
            raise StaleDownloadUrlError(
                f'Download URL {url!r} returned HTTP 403/404 '
                f'(aria2c exit code {e.returncode}).'
            ) from e
        raise


def generate_hdate(date: str, subtract_year: str) -> str:
    """Generate a historical date by subtracting a specified number of years from the given date.
    If input date is leap day (Feb 29), return Feb 28 even if target hdate is also a leap year.
    This is expected in ECMWF API.

    Args:
        date (str): The input date in the format 'YYYY-MM-DD'.
        subtract_year (str): The number of years to subtract.

    Returns:
        str: The historical date in the format 'YYYY-MM-DD'.
    """
    try:
        input_date = datetime.datetime.strptime(date, "%Y-%m-%d")
        # Check for leap day
        if input_date.month == 2 and input_date.day == 29:
            input_date = input_date - datetime.timedelta(days=1)
        subtract_year = int(subtract_year)
    except (ValueError, TypeError):
        logger.error("Invalid input.")
        raise

    hdate = input_date - relativedelta(years=subtract_year)
    return hdate.strftime("%Y-%m-%d")
