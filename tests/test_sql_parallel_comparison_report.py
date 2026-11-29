"""Offline checks of allocation and sparse-arrival model boundaries."""
import unittest
from unittest.mock import patch
from pathlib import Path

from evaluation.sql.parallel_comparison_report import allocation_rates, periodic_cost, markdown, object_identity


class ParallelComparisonReportTests(unittest.TestCase):
    def test_allocations_include_disk_and_ipv4_and_keep_driver_separate(self):
        inventory = {'resources': {role: {
            'instance': {'InstanceType': 'kind', 'PlatformDetails': 'Linux/UNIX',
                         'Placement': {'Tenancy': 'default'}, **({'PublicIpAddress': 'ip'} if role == 'server' else {})},
            'volumes': [{'VolumeType': 'gp3', 'Size': 30, 'Iops': 3000, 'Throughput': 125}],
        } for role in ['server', 'driver']}}
        def rate(catalog, usage, unit):
            value = {'BoxUsage:kind': .1, 'EBS:VolumeUsage.gp3': .08,
                     'USE1-PublicIPv4:InUseAddress': .005}.get(usage, 1)
            return {'usd_per_unit': value}
        catalog = {'request': {'Filters': [{'Field': 'regionCode', 'Value': 'us-east-1'}]}}
        with patch('evaluation.sql.parallel_comparison_report.read', return_value=catalog), \
             patch('evaluation.sql.parallel_comparison_report.rate', side_effect=rate):
            _, costs = allocation_rates(Path('.'), inventory)
        self.assertAlmostEqual(costs['server']['subtotal'], .1 + 2.4 / 720 + .005)
        self.assertAlmostEqual(costs['driver']['subtotal'], .1 + 2.4 / 720)
        self.assertEqual(costs['driver']['public_ipv4'], 0)

    def test_periodic_model_charges_idle_time_and_refuses_overload(self):
        self.assertAlmostEqual(periodic_cost(.12, 60, 10), .002)
        self.assertIsNone(periodic_cost(.12, 5, 10))
        for invalid in [0, -1, float('nan')]:
            with self.assertRaises(ValueError): periodic_cost(.12, invalid, 10)

    def test_identity_ignores_annotation_but_checks_etag_size_and_duplicates(self):
        minimal = {'key': 'file', 'bytes': 123, 'etag': 'hash'}
        annotated = dict(minimal, table='lineitem', version_id=None)
        self.assertEqual(object_identity([minimal]), object_identity([annotated]))
        self.assertNotEqual(object_identity([minimal]), object_identity([dict(annotated, bytes=124)]))
        self.assertNotEqual(object_identity([minimal]), object_identity([dict(annotated, etag='changed')]))
        with self.assertRaises(ValueError): object_identity([minimal, minimal])

    def test_render_keeps_subtotal_scope_visible(self):
        data = {'scope': 'not total cost', 'allocation_hourly_usd': {}, 'rows': [],
                'periodic_model': [], 'notes': ['Historical S3 counts unknown']}
        text = markdown(data)
        self.assertIn('not total cost', text)
        self.assertIn('not total-cost break-even', text)
        self.assertIn('Historical S3 counts unknown', text)


if __name__ == '__main__':
    unittest.main()
