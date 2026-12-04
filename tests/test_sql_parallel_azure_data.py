"""Historical S3 identity checks for local input reconstruction; no cloud calls."""
import hashlib
from pathlib import Path
import tempfile
import unittest
from evaluation.sql.parallel_azure_data import etag,restore


class AzureParallelDataTests(unittest.TestCase):
    def test_single_part_checks_full_bytes_and_records_sha256(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'data.parquet';path.write_bytes(b'abcdefghij')
            expected=hashlib.md5(path.read_bytes()).hexdigest()
            actual,sha=etag(path,'"'+expected+'"',chunk_bytes=4)
            self.assertEqual(actual,expected)
            self.assertEqual(sha,hashlib.sha256(path.read_bytes()).hexdigest())
            path.write_bytes(b'abcdEfghij')
            self.assertNotEqual(etag(path,expected,chunk_bytes=4)[0],expected)

    def test_multipart_uses_binary_chunk_digests_and_count(self):
        with tempfile.TemporaryDirectory() as folder:
            path=Path(folder)/'data.parquet';path.write_bytes(b'abcdefghij')
            expected=hashlib.md5(b''.join(hashlib.md5(block).digest() for block in [b'abcd',b'efgh',b'ij'])).hexdigest()+'-3'
            self.assertEqual(etag(path,'"'+expected+'"',chunk_bytes=4)[0],expected)
            self.assertNotEqual(etag(path,expected,chunk_bytes=5)[0],expected)

    def test_recorded_reconstruction_is_not_silently_repeated(self):
        with tempfile.TemporaryDirectory() as folder:
            (Path(folder)/'reconstruction.json').write_text('{"state":"generating"}')
            with self.assertRaisesRegex(ValueError,'already recorded'):
                restore(Path(folder))


if __name__=='__main__':unittest.main()
