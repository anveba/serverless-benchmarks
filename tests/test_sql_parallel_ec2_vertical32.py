"""32-vCPU sweep keeps memory fixed and retains the completed 16-vCPU experiment."""
import unittest
from evaluation.sql.parallel_ec2_vertical import profiles,candidate
from evaluation.sql.parallel_ec2_vertical_provision import template
from evaluation.sql.parallel_ec2_vertical_install import config_and_health
from evaluation.sql.parallel_ec2_vertical_run import batches,aggregate_health
from tests import test_sql_parallel_ec2_vertical_provision as fixtures


class Vertical32Tests(unittest.TestCase):
    def allocation(self):return {'memory':3008,'duckdb-memory-mb':1536,'threads':2}

    def test_size_and_profiles_have_no_memory_confound(self):
        self.assertEqual(candidate(32),('m7i-flex.8xlarge',131072))
        rows=profiles(self.allocation(),32)
        self.assertEqual([r['threads'] for r in rows],[2,4,8,16,32])
        self.assertEqual({r['container_cpus'] for r in rows},{32})
        self.assertEqual({r['container_memory_mib'] for r in rows},{24064})
        self.assertEqual({r['duckdb_memory_mb'] for r in rows},{12288})
        old=profiles(self.allocation())
        self.assertEqual(old[0]['name'],'small-memory-t2')
        self.assertEqual([r['threads'] for r in old],[2,2,4,8,16])
        for value in (True,8,64):
            with self.assertRaises(ValueError):candidate(value)

    def test_template_allocation_and_initial_health(self):
        plan=fixtures.plan();plan.update(instance_type='m7i-flex.8xlarge',vcpus=32,host_memory_mib=131072,
            profiles=profiles(self.allocation(),32),input_objects=[],secret_id='secret')
        document=template(plan)
        self.assertEqual(len(document['Resources']),1)
        self.assertEqual(document['Resources']['Server']['Properties']['InstanceType'],'m7i-flex.8xlarge')
        frozen,health=config_and_health(plan,'i-32','10.0.0.1',{'native':'sha'},
                                        {'parallel_ec2_vertical_runtime.py':'runtime','parallel_ec2_runtime.py':'base'})
        self.assertEqual(health['cpu_max'],'3200000 100000')
        self.assertEqual(health['memory_max'],str(24064*1024*1024))
        self.assertEqual(health['profile']['name'],'aggregate-eight-t2')
        self.assertEqual(aggregate_health(health,plan['profiles']),health)

    def test_one_fixed_memory_batch_contains_45_cases(self):
        result=batches(profiles(self.allocation(),32),3)
        self.assertEqual([r['name'] for r in result],['aggregate'])
        self.assertEqual(len(result[0]['cases']),45)
        for query in ('q6','q1','q12'):
            for threads in (2,4,8,16,32):
                self.assertEqual(sum(c['query']==query and c['profile']['threads']==threads for c in result[0]['cases']),3)
        self.assertEqual([len(r['cases']) for r in batches(profiles(self.allocation()),3)],[9,36])


if __name__=='__main__':unittest.main()
