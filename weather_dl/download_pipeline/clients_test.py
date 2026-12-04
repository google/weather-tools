# Copyright 2021 Google LLC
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

import unittest
from unittest import mock

from .clients import FakeClient, CdsClient, MarsClient, SplitCDSRequest
from .config import Config
from .manifest import Location, NoOpManifest
from .util import StaleDownloadUrlError


class MaxWorkersTest(unittest.TestCase):
    def test_cdsclient_internal(self):
        self.assertEqual(CdsClient.num_requests_per_key("reanalysis-era5-some-data"), 5)

    def test_cdsclient_mars_hosted(self):
        self.assertEqual(CdsClient.num_requests_per_key("reanalysis-carra-height-levels"), 2)

    def test_marsclient(self):
        self.assertEqual(MarsClient.num_requests_per_key("reanalysis-era5-some-data"), 2)

    def test_fakeclient(self):
        self.assertEqual(FakeClient.num_requests_per_key("reanalysis-era5-some-data"), 1)


class CdsClientStaleUrlRetryTest(unittest.TestCase):
    def setUp(self):
        self.client = CdsClient(Config(kwargs={'api_url': 'https://cds.example', 'api_key': 'k'}))
        self.manifest = NoOpManifest(Location('noop://in-memory'))

    @mock.patch('weather_dl.download_pipeline.clients.CDSClientExtended')
    def test_retries_once_with_numeric_nocache_on_stale_url(self, mock_cds_cls):
        mock_cds = mock_cds_cls.return_value
        mock_cds.fetch.side_effect = [
            {'href': 'https://cache/old.nc', 'size': 10},
            {'href': 'https://cache/new.nc', 'size': 10},
        ]
        mock_cds.download.side_effect = [StaleDownloadUrlError('HTTP 403'), None]

        selection = {
            'format': 'netcdf',
            'date': ['2026-11-18'],
            'variable': ['slope_of_sub_gridscale_orography'],
        }
        with self.manifest.transact('test.cfg', 'reanalysis-era5-single-levels', selection, '/tmp/out.nc', 'u'):
            self.client.retrieve('reanalysis-era5-single-levels', selection, '/tmp/out.nc', self.manifest)

        self.assertNotIn('nocache', selection)
        self.assertEqual(mock_cds.fetch.call_count, 2)
        first_req = mock_cds.fetch.call_args_list[0].args[0]
        second_req = mock_cds.fetch.call_args_list[1].args[0]
        self.assertNotIn('nocache', first_req)
        self.assertIn('nocache', second_req)
        self.assertTrue(second_req['nocache'].isdigit())
        self.assertEqual(len(second_req['nocache']), 6)

    @mock.patch('weather_dl.download_pipeline.clients.CDSClientExtended')
    def test_raises_runtime_error_when_nocache_retry_also_stale(self, mock_cds_cls):
        mock_cds = mock_cds_cls.return_value
        mock_cds.fetch.return_value = {'href': 'https://cache/dead.nc', 'size': 10}
        mock_cds.download.side_effect = [
            StaleDownloadUrlError('HTTP 403'),
            StaleDownloadUrlError('HTTP 403'),
        ]

        selection = {'date': ['2026-11-18']}
        with self.assertRaises(RuntimeError):
            with self.manifest.transact('test.cfg', 'reanalysis-era5-single-levels', selection, '/tmp/out.nc', 'u'):
                self.client.retrieve(
                    'reanalysis-era5-single-levels',
                    selection,
                    '/tmp/out.nc',
                    self.manifest,
                )
        self.assertEqual(mock_cds.fetch.call_count, 2)

    @mock.patch('weather_dl.download_pipeline.clients.CDSClientExtended')
    def test_raises_runtime_error_without_nocache_retry_for_other_datasets(self, mock_cds_cls):
        mock_cds = mock_cds_cls.return_value
        mock_cds.fetch.return_value = {'href': 'https://cache/dead.grb2', 'size': 10}
        mock_cds.download.side_effect = StaleDownloadUrlError('HTTP 403')

        selection = {'date': ['2026-11-18']}
        with self.assertRaises(RuntimeError):
            with self.manifest.transact('test.cfg', 'reanalysis-era5-complete', selection, '/tmp/out.grb2', 'u'):
                self.client.retrieve(
                    'reanalysis-era5-complete',
                    selection,
                    '/tmp/out.grb2',
                    self.manifest,
                )
        self.assertEqual(mock_cds.fetch.call_count, 1)

    @mock.patch('weather_dl.download_pipeline.clients.download_with_aria2')
    @mock.patch('weather_dl.download_pipeline.clients.cds_api.Client')
    def test_split_cds_download_does_not_retry_stale_url(self, mock_api_cls, mock_aria2):
        mock_aria2.side_effect = StaleDownloadUrlError('HTTP 403')
        splitter = SplitCDSRequest(url='https://cds.example', key='k')
        with self.assertRaises(StaleDownloadUrlError):
            splitter._download('https://cache/dead.nc', '/tmp/out.nc', 10)
        mock_aria2.assert_called_once_with('https://cache/dead.nc', '/tmp/out.nc', raise_stale_url_error=True)


if __name__ == '__main__':
    unittest.main()
