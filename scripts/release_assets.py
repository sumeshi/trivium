#!/usr/bin/env python3
"""Assemble release downloads from the tested platform artifacts."""
import argparse
import io
from pathlib import Path
import plistlib
import shutil
import tarfile
import zipfile

DEB_NOTICE_ENTRIES = (
    'usr/share/doc/trivium/copyright',
    'usr/share/doc/trivium/LICENSE',
    'usr/lib/Trivium/LICENSE',
    'usr/lib/Trivium/THIRD_PARTY_LICENSES.txt',
)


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
        validate_deb(binary)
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


def deb_members(source):
    data = Path(source).read_bytes()
    if not data.startswith(b'!<arch>\n'):
        raise SystemExit(f'Invalid Debian archive: {source}')
    offset = 8
    members = []
    while offset < len(data):
        if offset + 60 > len(data):
            raise SystemExit(f'Truncated Debian archive: {source}')
        header = data[offset:offset + 60]
        if header[58:60] != b'`\n':
            raise SystemExit(f'Invalid Debian archive header: {source}')
        name = header[:16].decode('ascii', errors='replace').strip().rstrip('/')
        size_field = header[48:58].strip()
        if not size_field.isdigit():
            raise SystemExit(f'Invalid Debian archive member size: {source}')
        size = int(size_field)
        start = offset + 60
        end = start + size
        if end > len(data):
            raise SystemExit(f'Truncated Debian archive member: {source}')
        if size % 2:
            if end >= len(data) or data[end] != 0x0a:
                raise SystemExit(f'Invalid Debian archive member padding: {source}')
            offset = end + 1
        else:
            offset = end
        members.append((name, data[start:end]))
    return members


def validate_control_archive(payload, source):
    try:
        with tarfile.open(fileobj=io.BytesIO(payload), mode='r:*') as archive:
            for member in archive.getmembers():
                if not member.isfile():
                    continue
                name = member.name
                while name.startswith('./'):
                    name = name[2:]
                if name.lstrip('/') == 'control' and member.size > 0:
                    return
    except (tarfile.TarError, OSError, EOFError) as error:
        raise SystemExit(f'Invalid Debian control archive: {source}') from error
    raise SystemExit(f'Debian control archive is missing control: {source}')


def validate_deb(source):
    members = deb_members(source)
    binaries = [payload for name, payload in members if name == 'debian-binary']
    if len(binaries) != 1 or binaries[0] != b'2.0\n':
        raise SystemExit(f'Invalid Debian binary marker: {source}')
    controls = [payload for name, payload in members if name.startswith('control.tar')]
    if len(controls) != 1:
        raise SystemExit(f'Expected one control archive in Debian package: {source}')
    validate_control_archive(controls[0], source)
    data_archives = [payload for name, payload in members if name.startswith('data.tar')]
    if len(data_archives) != 1:
        raise SystemExit(f'Expected one data archive in Debian package: {source}')
    payload = data_archives[0]
    try:
        with tarfile.open(fileobj=io.BytesIO(payload), mode='r:*') as archive:
            members = {}
            for member in archive.getmembers():
                if not member.isfile():
                    continue
                name = member.name
                while name.startswith('./'):
                    name = name[2:]
                members[name.lstrip('/')] = member
    except (tarfile.TarError, OSError, EOFError) as error:
        raise SystemExit(f'Invalid Debian data archive: {source}') from error
    for required in DEB_NOTICE_ENTRIES:
        member = members.get(required)
        if member is None or member.size <= 0:
            raise SystemExit(f'Debian package is missing required notice {required}: {source}')


def require_archive_file(archive, name, source, description):
    try:
        info = archive.getinfo(name)
    except KeyError as error:
        raise SystemExit(f'Missing {description} ({name}) in {source}') from error
    if info.is_dir() or info.file_size <= 0:
        raise SystemExit(f'Empty or invalid {description} ({name}) in {source}')
    return info


def copy_macos_app(root, target, version):
    source = root / f'{root.name}-v{version}.zip'
    if not source.is_file() or list(root.iterdir()) != [source]:
        raise SystemExit(f'Expected only {source} in {root}')
    contents = 'Trivium.app/Contents/'
    with zipfile.ZipFile(source) as archive:
        if (corrupt := archive.testzip()) is not None:
            raise SystemExit(f'Corrupt entry {corrupt} in {source}')
        plist_name = contents + 'Info.plist'
        require_archive_file(archive, plist_name, source, 'Info.plist')
        try:
            plist = plistlib.loads(archive.read(plist_name))
        except (plistlib.InvalidFileException, ValueError, KeyError) as error:
            raise SystemExit(f'Invalid Info.plist in {source}') from error
        if plist.get('CFBundleShortVersionString') != version:
            raise SystemExit(f'Wrong application version in {source}')
        executable = plist.get('CFBundleExecutable')
        if not executable or '/' in executable or '\\' in executable or executable in {'.', '..'}:
            raise SystemExit(f'Invalid CFBundleExecutable in {source}')
        binary_name = contents + 'MacOS/' + executable
        binary = require_archive_file(archive, binary_name, source, 'application executable')
        if not (binary.external_attr >> 16) & 0o111:
            raise SystemExit(f'Application executable is not executable ({binary_name}) in {source}')
        for resource in ('Resources/LICENSE', 'Resources/THIRD_PARTY_LICENSES.txt'):
            require_archive_file(archive, contents + resource, source, 'license resource')
        require_archive_file(archive, contents + '_CodeSignature/CodeResources', source, 'code signature')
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
