import subprocess
import unittest
from unittest import mock

from .util import (
    StaleDownloadUrlError,
    _retry_if_valid_input_but_server_or_socket_error_and_timeout_filter,
    download_with_aria2,
    fetch_geo_polygon,
    generate_hdate,
    ichunked,
)


# TODO(#245): Duplicate tests; remove.
class IChunksTests(unittest.TestCase):
    def setUp(self) -> None:
        self.items = range(20)

    def test_even_chunks(self):
        actual = []
        for chunk in ichunked(self.items, 4):
            actual.append(list(chunk))

        self.assertEqual(actual, [
            [0, 1, 2, 3],
            [4, 5, 6, 7],
            [8, 9, 10, 11],
            [12, 13, 14, 15],
            [16, 17, 18, 19],
        ])

    def test_odd_chunks(self):
        actual = []
        for chunk in ichunked(self.items, 7):
            actual.append(list(chunk))

        self.assertEqual(actual, [
            [0, 1, 2, 3, 4, 5, 6],
            [7, 8, 9, 10, 11, 12, 13],
            [14, 15, 16, 17, 18, 19]
        ])


class TestFetchGeoPolygon(unittest.TestCase):
    def test_valid_area(self):
        # Test with valid area values.
        area = ['40', '-75', '39', '-74']
        expected_result = (
            '{"type": "Polygon", "coordinates": '
            '[[[-75.0, 40.0], [-75.0, 39.0], [-74.0, 39.0], [-74.0, 40.0], [-75.0, 40.0]]]}'
        )
        self.assertEqual(fetch_geo_polygon(area), expected_result)

    def test_valid_string_area_value(self):
        # Test with valid string area value.
        area = 'E'
        expected_result = (
            '{"type": "Polygon", "coordinates": '
            '[[[-27.0, 73.5], [-27.0, 33.0], [45.0, 33.0], [45.0, 73.5], [-27.0, 73.5]]]}'
        )
        self.assertEqual(fetch_geo_polygon(area), expected_result)

    def test_invalid_string_area_value(self):
        # Test with invalid string area value.
        area = 'B'
        with self.assertRaises(RuntimeError):
            fetch_geo_polygon(area)

    def test_invalid_latitude_south(self):
        # Test with invalid south latitude value
        area = [40, -75, -91, -74]
        with self.assertRaises(ValueError):
            fetch_geo_polygon(area)

    def test_invalid_latitude_north(self):
        # Test with invalid north latitude value
        area = [91, -75, 39, -74]
        with self.assertRaises(ValueError):
            fetch_geo_polygon(area)

    def test_invalid_longitude_west(self):
        # Test with invalid west longitude value
        area = [40, -181, 39, -74]
        with self.assertRaises(ValueError):
            fetch_geo_polygon(area)

    def test_invalid_longitude_east(self):
        # Test with invalid east longitude value
        area = [40, -75, 39, 181]
        with self.assertRaises(ValueError):
            fetch_geo_polygon(area)


class TestGenerateHdate(unittest.TestCase):
    def test_valid_hdate(self):
        date = '2020-01-02'
        substract_year = '4'
        expected_result = '2016-01-02'
        self.assertEqual(generate_hdate(date, substract_year), expected_result)

        # Also test for leap day correctness
        date = '2020-02-29'
        substract_year = '3'
        expected_result = '2017-02-28'
        self.assertEqual(generate_hdate(date, substract_year), expected_result)

        substract_year = '4'
        expected_result = '2016-02-28'
        self.assertEqual(generate_hdate(date, substract_year), expected_result)


class TestDownloadWithAria2(unittest.TestCase):
    @mock.patch('subprocess.run')
    def test_raises_stale_url_error_and_logs_stdout_on_403(self, mock_run):
        mock_run.side_effect = subprocess.CalledProcessError(
            returncode=22,
            cmd=['aria2c'],
            output=b'The response status is not successful. status=403',
            stderr=b'aria2 stderr detail',
        )
        with self.assertLogs('weather_dl.download_pipeline.util', level='ERROR') as logs:
            with self.assertRaises(StaleDownloadUrlError):
                download_with_aria2('https://example.com/file.nc', '/tmp/file.nc', raise_stale_url_error=True)

        joined = '\n'.join(logs.output)
        self.assertIn('status=403', joined)
        self.assertIn('aria2 stderr detail', joined)

    @mock.patch('subprocess.run')
    def test_raises_stale_url_error_on_404(self, mock_run):
        mock_run.side_effect = subprocess.CalledProcessError(
            returncode=3,
            cmd=['aria2c'],
            output=b'errorCode=3 Resource not found',
            stderr=b'',
        )
        with self.assertRaises(StaleDownloadUrlError):
            download_with_aria2('https://example.com/missing.nc', '/tmp/missing.nc', raise_stale_url_error=True)

    @mock.patch('subprocess.run')
    def test_reraises_called_process_error_on_503(self, mock_run):
        mock_run.side_effect = subprocess.CalledProcessError(
            returncode=22,
            cmd=['aria2c'],
            output=b'The response status is not successful. status=503',
            stderr=b'',
        )
        with self.assertRaises(subprocess.CalledProcessError):
            download_with_aria2('https://example.com/file.nc', '/tmp/file.nc', raise_stale_url_error=True)

    @mock.patch('subprocess.run')
    def test_reraises_called_process_error_on_403_and_404_without_opt_in(self, mock_run):
        # Callers that don't opt in (e.g. MARS clients) keep the original retry behavior.
        for returncode, output in ((22, b'status=403'), (3, b'errorCode=3 Resource not found')):
            with self.subTest(returncode=returncode):
                mock_run.side_effect = subprocess.CalledProcessError(
                    returncode=returncode,
                    cmd=['aria2c'],
                    output=output,
                    stderr=b'',
                )
                with self.assertRaises(subprocess.CalledProcessError):
                    download_with_aria2('https://example.com/dead.nc', '/tmp/dead.nc')

    def test_retry_filter_skips_stale_url_but_keeps_runtime_and_subprocess_errors(self):
        self.assertFalse(
            _retry_if_valid_input_but_server_or_socket_error_and_timeout_filter(
                StaleDownloadUrlError('403')
            )
        )
        self.assertTrue(
            _retry_if_valid_input_but_server_or_socket_error_and_timeout_filter(
                RuntimeError('stale url persisted')
            )
        )
        self.assertTrue(
            _retry_if_valid_input_but_server_or_socket_error_and_timeout_filter(
                subprocess.CalledProcessError(22, ['aria2c'])
            )
        )
