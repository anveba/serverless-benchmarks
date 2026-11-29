"""Resource lookup for wheel installs, Git checkouts and Gitless source exports."""
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from sebs import utils


class SourceLayoutTests(unittest.TestCase):
    def test_gitless_source_export_resolves_benchmark_outside_sebs_package(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            package=root/'sebs';package.mkdir()
            (root/'pyproject.toml').write_text('[project]\nname="serverless-benchmarks"\n')
            (root/'configs').mkdir();(root/'configs/systems.json').write_text('{}')
            benchmark=root/'benchmarks/700.analytics/710.sql-query/input.py'
            benchmark.parent.mkdir(parents=True);benchmark.write_text('# fixture')
            self.assertTrue(utils.is_source_layout(package))
            with patch.object(utils,'PROJECT_DIR',package),patch.object(utils,'IS_PACKAGE_INSTALL',False):
                self.assertEqual(utils.get_resource_path('benchmarks','700.analytics','710.sql-query','input.py'),benchmark)

    def test_ordinary_installed_package_is_not_misclassified(self):
        with tempfile.TemporaryDirectory() as folder:
            package=Path(folder)/'site-packages/sebs';package.mkdir(parents=True)
            (package/'benchmarks').mkdir()
            self.assertFalse(utils.is_source_layout(package))

    def test_git_checkouts_keep_original_detection(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder);(root/'.git').mkdir();(root/'sebs').mkdir()
            self.assertTrue(utils.is_source_layout(root/'sebs'))


if __name__=='__main__':unittest.main()
