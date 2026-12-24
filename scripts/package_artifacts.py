#!/usr/bin/env python3
"""Collect binary outputs and their license notices for distribution."""
import argparse
import os
from pathlib import Path
import shutil
import tempfile

ROOT = Path(__file__).resolve().parents[1]


def package_artifacts(files, output, copy=shutil.copy2):
    sources = [*(Path(source) for source in files), ROOT / 'LICENSE', ROOT / 'THIRD_PARTY_LICENSES.txt']
    names = set()
    for source in sources:
        if not source.is_file():
            raise FileNotFoundError(f'Build output or license notice is missing: {source}')
        if source.name in names:
            raise ValueError(f'Duplicate distribution filename: {source.name}')
        names.add(source.name)
    output = Path(output)
    if output.exists() or output.is_symlink():
        if output.is_symlink() or not output.is_dir():
            raise ValueError(f'Output path is not a directory: {output}')
        if any(output.iterdir()):
            raise ValueError(f'Output directory is not empty: {output}')
    output.parent.mkdir(parents=True, exist_ok=True)
    temporary = Path(tempfile.mkdtemp(prefix=f'.{output.name}.', dir=output.parent))
    try:
        for source in sources:
            copy(source, temporary / source.name)
        if output.exists():
            output.rmdir()
        os.replace(temporary, output)
    except BaseException:
        if temporary.exists():
            shutil.rmtree(temporary, ignore_errors=True)
        raise


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, required=True)
    parser.add_argument('files', type=Path, nargs='+')
    args = parser.parse_args()
    try:
        package_artifacts(args.files, args.output)
    except (OSError, ValueError) as error:
        parser.error(str(error))
    print(f'Packaged {len(args.files)} binary file(s) and license notices')


if __name__ == '__main__':
    main()
