"""Larger-VM cases change memory first, then threads with a fixed allocation."""
import unittest
from evaluation.sql.parallel_ec2_vertical import profiles,eligible_for_account


class VerticalProfilesTests(unittest.TestCase):
    def test_account_eligibility_is_independent_of_quota(self):
        self.assertFalse(eligible_for_account({'FreeTierEligible':False},{'accountPlanType':'FREE'}))
        self.assertFalse(eligible_for_account({'FreeTierEligible':False},{'accountPlanType':'UNKNOWN'}))
        self.assertTrue(eligible_for_account({'FreeTierEligible':False},{'accountPlanType':'PAID'}))
        self.assertTrue(eligible_for_account({'FreeTierEligible':True},{'accountPlanType':'FREE'}))

    def test_memory_then_thread_isolation(self):
        rows=profiles({'memory':3008,'duckdb-memory-mb':1536,'threads':2})
        self.assertEqual(len(rows),5)
        self.assertEqual(len(set(r['name'] for r in rows)),5)
        self.assertEqual([r['threads'] for r in rows],[2,2,4,8,16])
        self.assertTrue(all(r['container_cpus']==16 for r in rows))
        self.assertEqual(rows[0]['container_memory_mib'],3008)
        for r in rows[1:]:
            self.assertEqual(r['container_memory_mib'],8*3008)
            self.assertEqual(r['duckdb_memory_mb'],8*1536)
            self.assertLess(r['duckdb_memory_mb'],r['container_memory_mib']*.75)
        with self.assertRaises(ValueError):profiles({'memory':2048,'duckdb-memory-mb':1536,'threads':2})


if __name__=='__main__':unittest.main()
