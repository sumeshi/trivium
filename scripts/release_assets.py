#!/usr/bin/env python3
"""Assemble release downloads from the tested platform artifacts."""
import argparse
from pathlib import Path
import plistlib
import shutil
import zipfile


def package_binary(root, pattern, target):
    binaries = list(root.glob(pattern))
    if len(binaries) != 1:
        raise SystemExit(f'Expected one binary in {root}: {pattern}')
    binary = binaries[0]
    files = [binary, root / 'LICENSE', root / 'THIRD_PARTY_LICENSES.txt']
    if any(not path.is_file() or not path.stat().st_size for path in files):
        raise SystemExit(f'Missing binary or license in {root}')
    if set(root.iterdir()) != set(files):
        raise SystemExit(f'Unexpected files in {root}')
    if target.suffix == '.deb':
        shutil.copyfile(binary, target)
        return
    with zipfile.ZipFile(target, 'w') as archive:
        for path in files:
            info = zipfile.ZipInfo.from_file(path, arcname=path.name)
            info.create_system = 3
            executable = path == binary and path.suffix != '.exe'
            info.external_attr = (0o100755 if executable else 0o100644) << 16
            info.compress_type = zipfile.ZIP_DEFLATED
            with path.open('rb') as source, archive.open(info, 'w') as destination:
                shutil.copyfileobj(source, destination)


def copy_macos_app(root, target, version):
    source = root / f'{root.name}-v{version}.zip'
    if not source.is_file() or list(root.iterdir()) != [source]:
        raise SystemExit(f'Expected only {source} in {root}')
    contents = 'Trivium.app/Contents/'
    with zipfile.ZipFile(source) as archive:
        plist = plistlib.loads(archive.read(contents + 'Info.plist'))
        if plist['CFBundleShortVersionString'] != version:
            raise SystemExit(f'Wrong application version in {source}')
        binary = archive.getinfo(contents + 'MacOS/' + plist['CFBundleExecutable'])
        if not binary.file_size or archive.testzip() is not None:
            raise SystemExit(f'Invalid app bundle in {source}')
    shutil.copyfile(source, target)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('version')
    version = parser.parse_args().version
    artifacts = Path('artifacts')
    output = Path('release-assets')
    output.mkdir()
    packages = [
        ('trivium-windows-exe', f'Trivium-v{version}.exe', f'trivium-windows-x64-v{version}.zip'),
        ('trivium-deb', f'*_{version}_*.deb', f'trivium-linux-x64-v{version}.deb'),
        ('trivium-appimage', f'*_{version}_*.AppImage', f'trivium-linux-x64-v{version}.zip'),
        ('trivium-cli-x86_64-pc-windows-msvc', 'trivium-cli.exe', f'trivium-cli-windows-x64-v{version}.zip'),
        ('trivium-cli-linux-x86_64', 'trivium-cli', f'trivium-cli-linux-x64-v{version}.zip'),
    ]
    for artifact, pattern, filename in packages:
        package_binary(artifacts / artifact, pattern, output / filename)
    for arch, label in [('arm64', 'arm64'), ('x86_64', 'x64')]:
        name = f'macos-{label}-v{version}.zip'
        copy_macos_app(artifacts / f'trivium-macos-{arch}', output / f'trivium-{name}', version)
        package_binary(artifacts / f'trivium-cli-macos-{arch}', 'trivium-cli', output / f'trivium-cli-{name}')


if __name__ == '__main__':
    main()
