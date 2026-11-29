"""Offline tests for owned allocation/pricing collection; all cloud access mocked."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from evaluation.sql import parallel_cost_evidence as module


class ParallelCostEvidenceTests(unittest.TestCase):
    def test_collect_separates_server_and_driver_and_keeps_unknown_costs(self):
        plan = {'region': 'us-east-1', 'account': 'account', 'stack_id': 'owned',
                'resources': {'Server': 'server', 'Driver': 'driver'}}
        clients = {name: Mock() for name in ['cloudformation', 'ec2', 'pricing']}
        def inventory(ec2, instance, owned):
            self.assertIs(ec2, clients['ec2'])
            self.assertEqual(owned, {'resources': 'owned'})
            return {'instance': {'InstanceId': instance, 'InstanceType': 'm7i-flex.large',
                                 'State': {'Name': 'running'}},
                    'volumes': [{'Size': 30}]}
        status = {'product_counts': {'compute-m7i-flex.large': 1, 's3': 10},
                  'errors': {}, 'complete': True}
        with tempfile.TemporaryDirectory() as folder, \
             patch.object(module, 'live_context', return_value=(Path('.'), plan, clients.__getitem__)), \
             patch.object(module, 'stack_inventory', return_value={'resources': 'owned'}), \
             patch.object(module, 'instance_inventory', side_effect=inventory) as collect_instances, \
             patch.object(module, 'collect_prices', return_value=status) as prices:
            report, result = module.collect(Path('.'), Path(folder))
            self.assertEqual(set(report['resources']), {'server', 'driver'})
            self.assertEqual(collect_instances.call_count, 2)
            self.assertEqual(report['resources']['server']['instance']['InstanceId'], 'server')
            self.assertEqual(result, status)
            self.assertTrue((Path(folder) / 'latest.json').exists())
            queries = prices.call_args.args[1]
            self.assertIn('compute-m7i-flex.large', queries)
            self.assertIn('gp3-storage', queries)
            self.assertIn('vpc', queries)
            self.assertIn('s3', queries)
            self.assertIn('lambda', queries)
            self.assertTrue(any('unknown, not zero' in note for note in report['notes']))
            for name, client in clients.items():
                client.assert_not_called()

    def test_unsupported_region_stops_before_inventory_or_prices(self):
        client = Mock()
        with patch.object(module, 'live_context', return_value=(Path('.'), {'region': 'eu-west-1'}, client)), \
             patch.object(module, 'stack_inventory') as inventory, \
             patch.object(module, 'collect_prices') as prices:
            with self.assertRaises(ValueError):
                module.collect(Path('.'), Path('/unused'))
            inventory.assert_not_called()
            prices.assert_not_called()
            client.assert_not_called()


if __name__ == '__main__':
    unittest.main()
