"""Reference/parity and Azure quota checks without cloud access."""
import contextlib
import io
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch
from evaluation.sql import parallel_azure_preflight as host


def rows():
    result=[]
    for platform in ('lambda','ec2'):
        for query in ('q6','q1','q12'):
            for mode,count in [('single',1)]+[('parallel',n) for n in (1,2,4,8,16,32)]:
                result.append({'platform':platform,'query':query,'mode':mode,'workers':count,'profile':'native-2-thread','observations':3,'mean_s':1})
    for platform in ('ec2-vertical-16','ec2-vertical-32'):
        for query in ('q6','q1','q12'):
            for index in range(5):
                result.append({'platform':platform,'query':query,'mode':'single','workers':1,'profile':str(index),'observations':3,'mean_s':1})
    return result


def skus():
    return [{'name':name,'resourceType':'virtualMachines','family':'standardDSv5Family',
             'capabilities':[{'name':'vCPUs','value':str(cpu)},{'name':'MemoryGB','value':str(memory)},
                             {'name':'CpuArchitectureType','value':'x64'}],
             'restrictions':[],'locationInfo':[{'location':'swedencentral','zones':['1','2','3']}]} for name,cpu,memory in host.CANDIDATES.values()]


def usages(limit='4'):
    return [{'name':{'value':key},'currentValue':'0','limit':limit} for key in ('cores','standardDSv5Family')]


class AzureParallelPreflightTests(unittest.TestCase):
    def test_unsupported_memory_fails_before_cloud_access(self):
        control=Mock()
        with self.assertRaisesRegex(ValueError,'Unsupported Azure Flex'):
            host.collect('subscription','swedencentral',Path('/unused'),control=control,function_memory_mb=3008)
        control.assert_not_called()

    def test_complete_matrix_preserves_all_worker_counts(self):
        self.assertEqual(len(host.matrix(rows())),72)
        values=rows();values[1]=dict(values[0])
        with self.assertRaisesRegex(ValueError,'Duplicate'):host.matrix(values)
        with self.assertRaisesRegex(ValueError,'72-configuration'):host.matrix(rows()[:-1])

    def test_string_quota_initial_fits_but_full_cluster_does_not(self):
        result=host.capacity(skus(),usages(),'swedencentral')
        self.assertTrue(result['phases'][0]['quota_headroom'])
        self.assertFalse(result['phases'][3]['quota_headroom'])
        self.assertEqual(result['phases'][3]['new_vcpus_in_phase'],66)
        self.assertEqual(result['staged_peak_new_vcpus'],66)
        self.assertEqual(result['all_at_once_new_vcpus'],114)

    def test_missing_family_quota_does_not_pass(self):
        result=host.capacity(skus(),usages('128')[:1],'swedencentral')
        self.assertFalse(result['phases'][0]['quota_headroom'])

    def test_restricted_or_wrong_cpu_candidate_not_silently_substituted(self):
        candidates=skus();candidates[0]['restrictions']=[{'type':'Location'}]
        result=host.capacity(candidates,usages('128'),'swedencentral')
        self.assertFalse(result['phases'][0]['candidate_available'])
        candidates=skus();candidates[0]['capabilities'][0]['value']='4'
        with self.assertRaisesRegex(ValueError,'differs'):host.capacity(candidates,usages(),'swedencentral')

    def test_collect_only_reads_and_cannot_mark_unresolved_parity_ready(self):
        cli=Mock();operations=[]
        def run(args):
            operations.append(args)
            if args[:2]==['provider','show']:return {'registrationState':'Registered'}
            if args[:2]==['vm','list-skus']:return skus()
            if args[:2]==['vm','list-usage']:return usages('128')
            if args[:3]==['rest','--method','get']:return {'value':[{'name':'Sweden Central'}]}
            raise AssertionError('Unexpected control operation: '+str(args))
        cli.run.side_effect=run
        control=Mock();control.return_value.__enter__=Mock(return_value=cli);control.return_value.__exit__=Mock(return_value=False)
        frozen={'verified_source_hashes':79,'input':{'size_matching_local_files':0}}
        with tempfile.TemporaryDirectory() as folder,patch.object(host,'reference',return_value=frozen),contextlib.redirect_stdout(io.StringIO()):
            report=host.collect('subscription','swedencentral',Path(folder),control=control,function_memory_mb=4096)
            self.assertEqual(len(list(Path(folder).glob('preflight-*.json'))),1)
        self.assertFalse(report['ready_for_measurement'])
        self.assertEqual(report['selected_function_memory_mb'],4096)
        self.assertEqual(report['selected_duckdb_threads'],2)
        self.assertEqual(report['selected_duckdb_memory_mb'],1536)
        self.assertNotIn('Resolve function-memory comparison',report['blockers'])
        self.assertEqual(report['differences'][0]['aws'],3008)
        self.assertEqual(report['resources_created'],0)
        self.assertEqual(report['benchmark_queries_submitted'],0)
        self.assertTrue(operations)
        for operation in operations:
            self.assertTrue(operation[:2] in (['provider','show'],['vm','list-skus'],['vm','list-usage']) or operation[:3]==['rest','--method','get'])


if __name__=='__main__':unittest.main()
