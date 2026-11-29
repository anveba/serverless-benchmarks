"""Reject missing, duplicate-classification, retry and failed request evidence."""
import copy
import unittest
from evaluation.sql.parallel_s3_report import request_counts


def fixture():
    return {'get_requests': 3, 'head_requests': 2, 's3_requests': {
        'duckdb_http': [{'method': 'GET', 'status': '206', 'count': 3},
                        {'method': 'HEAD', 'status': '200', 'count': 2}],
        'sdk': {'PutObject': {'api_calls': 1, 'http_attempts': 1, 'http_statuses': {'200': 1}}}}}


class S3ReportTests(unittest.TestCase):
    def test_count_distinct_duckdb_and_sdk_requests(self):
        self.assertEqual(request_counts(fixture()), {'get': 3, 'head': 2, 'put': 1})
        data = fixture()
        data['s3_requests']['sdk']['GetObject'] = {'api_calls': 1, 'http_attempts': 1, 'http_statuses': {'206': 1}}
        self.assertEqual(request_counts(data), {'get': 4, 'head': 2, 'put': 1})

    def test_multipart_requests_and_objects_are_distinct(self):
        data = fixture()
        sdk = data['s3_requests']['sdk']
        for operation, n in [('CreateMultipartUpload', 1), ('UploadPart', 3), ('CompleteMultipartUpload', 1)]:
            sdk[operation] = {'api_calls': n, 'http_attempts': n, 'http_statuses': {'200': n}}
        self.assertEqual(request_counts(data), {'get': 3, 'head': 2, 'put': 6})
        self.assertEqual(request_counts(data, include_completed=True)['completed_uploads'], 2)
        del sdk['CompleteMultipartUpload']
        with self.assertRaisesRegex(ValueError, 'multipart'):
            request_counts(data)
        del sdk['CreateMultipartUpload']
        with self.assertRaisesRegex(ValueError, 'multipart'):
            request_counts(data)

    def test_mismatches_errors_and_unmapped_operations_require_review(self):
        for problem in ['duckdb_error', 'sdk_error', 'retry', 'missing_status', 'unmapped', 'bad_count', 'mismatch']:
            with self.subTest(problem=problem):
                data = fixture(); sdk = data['s3_requests']['sdk']['PutObject']
                if problem == 'duckdb_error': data['s3_requests']['duckdb_http'][0]['status'] = '503'
                elif problem == 'sdk_error': sdk['http_statuses'] = {'403': 1}
                elif problem == 'retry': sdk.update(http_attempts=2, http_statuses={'200': 2})
                elif problem == 'missing_status': sdk['http_statuses'] = {}
                elif problem == 'unmapped': data['s3_requests']['sdk']['RestoreObject'] = sdk
                elif problem == 'bad_count': sdk['api_calls'] = True
                elif problem == 'mismatch': data['get_requests'] = 4
                with self.assertRaises(ValueError): request_counts(data)


if __name__ == '__main__': unittest.main()
