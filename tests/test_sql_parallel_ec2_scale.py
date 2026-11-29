"""Scale options count the driver, additional VMs and unrelated regional usage."""
import unittest
from evaluation.sql.parallel_ec2_scale import options


class ScaleOptionsTests(unittest.TestCase):
    def test_physical_capacity_and_fixed_allocation(self):
        candidates=options(8,18,128,.1,.1)
        self.assertEqual([r['additional_vms'] for r in candidates],[8,24])
        self.assertEqual([r['study_vcpus_including_driver'] for r in candidates],[34,66])
        self.assertEqual([r['regional_estimate_after'] for r in candidates],[34,66])
        self.assertTrue(all(r['quota_headroom'] for r in candidates))
        self.assertAlmostEqual(candidates[1]['with_shared_driver_usd_per_hour'],3.3)
        self.assertFalse(any(r['quota_headroom'] for r in options(8,18,32,.1,.1)))
        self.assertFalse(options(8,100,128,.1,.1)[1]['quota_headroom'])
        with self.assertRaises(ValueError):options(8,18,None,.1,.1)


if __name__=='__main__':unittest.main()
