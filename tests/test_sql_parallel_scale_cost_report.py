"""Preserve earlier small-worker curves and price the new controls consistently."""
import unittest
from evaluation.sql.parallel_scale_cost_report import extend_rows


class ScaleCostsTests(unittest.TestCase):
    def original(self):
        return [dict(platform='ec2',query='q6',mode='single',workers=1,observations=3,mean_s=4,
                     backend_usd_per_query=.1,diagnostic_s3_usd_per_query=.2,modeled_backend_plus_s3_usd=.3),
                dict(platform='ec2',query='q6',mode='parallel',workers=2,observations=3,mean_s=2,
                     backend_usd_per_query=.1,diagnostic_s3_usd_per_query=.2,modeled_backend_plus_s3_usd=.3),
                dict(platform='lambda',query='q6',mode='single',workers=1,observations=3,mean_s=5,
                     backend_usd_per_query=.2,diagnostic_s3_usd_per_query=.2,modeled_backend_plus_s3_usd=.4)]

    def test_replace_controls_keep_old_small_pool_and_count_physical_vms(self):
        new=[dict(platform='ec2',query='q6',mode='single',workers=1,observations=3,mean_s=3),
             dict(platform='ec2',query='q6',mode='parallel',workers=32,observations=3,mean_s=1)]
        rows=extend_rows(self.original(),new,{('q6','parallel',32):.2},.1,'extension')
        self.assertEqual(len(rows),4)
        single=next(r for r in rows if r['platform']=='ec2' and r['mode']=='single')
        self.assertEqual(single['mean_s'],3)
        small=next(r for r in rows if r['workers']==2)
        self.assertEqual(small['performance_campaign'],'original-ec2')
        largest=next(r for r in rows if r['workers']==32)
        self.assertAlmostEqual(largest['backend_usd_per_query'],32*.1/3600)
        self.assertEqual(largest['speedup_vs_single'],3)
        self.assertAlmostEqual(largest['modeled_backend_plus_s3_usd'],32*.1/3600+.2)

    def test_unknown_requests_cannot_become_zero(self):
        new=[dict(platform='ec2',query='q6',mode='parallel',workers=32,observations=3,mean_s=1)]
        with self.assertRaisesRegex(ValueError,'Missing measured'):extend_rows(self.original(),new,{},.1,'extension')
        old=self.original()
        with self.assertRaisesRegex(ValueError,'Duplicate'):extend_rows(old+[old[0]],[],{},.1,'extension')


if __name__=='__main__':unittest.main()
