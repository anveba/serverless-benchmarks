"""Prompt privately for Azure login credentials; never print credential values."""
import getpass
import json
import os
from pathlib import Path
import tempfile

ROOT = Path(__file__).resolve().parents[2]


def main():
    folder = ROOT / 'results/sql-parallel-azure/private'
    folder.mkdir(parents=True, exist_ok=True)
    if folder.is_symlink():
        raise ValueError('Private credential directory must not be a symlink')
    os.chmod(folder, 0o700)
    values = {}
    for name, label in (
        ('AZURE_SECRET_APPLICATION_ID', 'Application (client) ID'),
        ('AZURE_SECRET_TENANT', 'Directory (tenant) ID'),
        ('AZURE_SECRET_PASSWORD', 'Client secret VALUE'),
    ):
        value = getpass.getpass(label + ': ').strip()
        if not value:
            raise ValueError('Credential values must not be empty')
        values[name] = value
    descriptor, path = tempfile.mkstemp(prefix='azure-login-', suffix='.json', dir=folder)
    os.fchmod(descriptor, 0o600)
    with os.fdopen(descriptor, 'w') as stream:
        json.dump(values, stream)
    print('Saved:', path)


if __name__ == '__main__':
    main()
