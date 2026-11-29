"""Compute and request pricing preserve scope, zero counts and unknown evidence."""
import unittest
from evaluation.sql.parallel_complete_cost_report import price_query,csv_text,label


class CompleteCostsTests(unittest.TestCase):
    def rates(self):return {'read':{'usd_per_unit':.0000004},'write':{'usd_per_unit':.000005}}

    def test_compute_and_each_request_class_are_priced(self):
        row=price_query(3600,1,{'get':100,'head':2,'put':3},self.rates())
        self.assertEqual(row['backend_usd_per_query'],1)
        self.assertAlmostEqual(row['diagnostic_s3_usd_per_query'],102*.0000004+3*.000005)
        self.assertAlmostEqual(row['modeled_backend_plus_s3_usd'],1+102*.0000004+3*.000005)
        zero=price_query(1,1,{'get':0,'head':0,'put':0},self.rates())
        self.assertEqual(zero['diagnostic_s3_usd_per_query'],0)

    def test_unknown_and_invalid_evidence_are_not_free(self):
        for counts in (None,{'get':True,'head':0,'put':0},{'get':-1,'head':0,'put':0},{}):
            with self.assertRaises(ValueError):price_query(1,1,counts,self.rates())
        for seconds,hourly in ((0,1),(1,0),(-1,1)):
            with self.assertRaises(ValueError):price_query(seconds,hourly,{'get':0,'head':0,'put':0},self.rates())

    def test_cpu_unknown_stays_empty_in_export_and_profile_is_named(self):
        data={'rows':[{'platform':'lambda','query':'q6','mode':'parallel','workers':8,
                       'allocated_query_vcpus':None,'profile':'native-2-thread'}]}
        output=csv_text(data)
        self.assertIn('allocated_query_vcpus',output)
        self.assertNotIn('None',output)
        self.assertIn('aggregate-eight-t32',label({'platform':'ec2-vertical-32','profile':'aggregate-eight-t32'}))


if __name__=='__main__':unittest.main()
