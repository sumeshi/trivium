#!/usr/bin/env python3
"""Assemble release downloads from the tested platform artifacts."""
import argparse
from contextlib import contextmanager
from email.parser import BytesHeaderParser
import io
from pathlib import Path
import plistlib
import shutil
import stat
import subprocess
import tarfile
import zipfile

DEB_NOTICE_ENTRIES = (
    'usr/share/doc/trivium/copyright',
    'usr/share/doc/trivium/LICENSE',
    'usr/lib/Trivium/LICENSE',
    'usr/lib/Trivium/THIRD_PARTY_LICENSES.txt',
)


def artifact_files(root, pattern):
    binaries = list(root.glob(pattern))
    if len(binaries) != 1:
        raise SystemExit(f'Expected one binary in {root}: {pattern}')
    binary = binaries[0]
    files = [binary, root / 'LICENSE', root / 'THIRD_PARTY_LICENSES.txt']
    if any(not path.is_file() or not path.stat().st_size for path in files):
        raise SystemExit(f'Missing binary or license in {root}')
    if set(root.iterdir()) != set(files):
        raise SystemExit(f'Unexpected files in {root}')
    return files


def package_binary(root, pattern, target):
    files = artifact_files(root, pattern)
    with zipfile.ZipFile(target, 'w') as archive:
        for path in files:
            info = zipfile.ZipInfo.from_file(path, arcname=path.name)
            info.create_system = 3
            executable = path == files[0] and path.suffix != '.exe'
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


def decompress_zstd(source, kind):
    # Release packaging runs on Ubuntu, where dpkg-deb supports zstd natively.
    option = '--ctrl-tarfile' if kind == 'control' else '--fsys-tarfile'
    try:
        return subprocess.run(
            ['dpkg-deb', option, str(source)], capture_output=True, check=True,
        ).stdout
    except OSError as error:
        raise SystemExit(f'Cannot inspect zstd archive without dpkg-deb: {source}') from error
    except subprocess.CalledProcessError as error:
        raise SystemExit(f'Invalid Debian {kind} archive: {source}') from error


@contextmanager
def deb_tar_files(source, kind, member):
    name, payload = member
    prefix, _, extension = name.partition('.')
    modes = {'tar': 'r:', 'tar.gz': 'r:gz', 'tar.xz': 'r:xz'}
    if kind == 'data':
        modes['tar.bz2'] = 'r:bz2'
    if prefix != kind or extension not in {*modes, 'tar.zst'}:
        raise SystemExit(f'Expected Debian {kind} archive, found {name}: {source}')
    if extension == 'tar.zst':
        payload = decompress_zstd(source, kind)
        mode = 'r:'
    else:
        mode = modes[extension]
    try:
        with tarfile.open(fileobj=io.BytesIO(payload), mode=mode) as archive:
            files = {}
            for item in archive:
                if not item.isfile() or item.size <= 0:
                    continue
                name = item.name
                while name.startswith('./'):
                    name = name[2:]
                name = name.lstrip('/')
                if name in files:
                    raise SystemExit(f'Duplicate Debian {kind} entry {name}: {source}')
                files[name] = item
            yield archive, files
    except (tarfile.TarError, OSError, EOFError) as error:
        raise SystemExit(f'Invalid Debian {kind} archive: {source}') from error


def validate_deb(source, version):
    if not source.name.endswith(f'_{version}_amd64.deb'):
        raise SystemExit(f'Expected Debian filename ending in _{version}_amd64.deb: {source}')
    members = deb_members(source)
    if not members or members[0] != ('debian-binary', b'2.0\n'):
        raise SystemExit(f'Invalid Debian binary marker: {source}')
    archives = [member for member in members[1:] if not member[0].startswith('_')]
    if len(archives) != 2:
        raise SystemExit(f'Expected one control archive and one data archive in Debian package: {source}')
    with deb_tar_files(source, 'control', archives[0]) as (archive, files):
        if 'control' not in files:
            raise SystemExit(f'Debian control archive is missing control: {source}')
        with archive.extractfile(files['control']) as stream:
            fields = BytesHeaderParser().parse(stream)
        for field, expected in [('Version', version), ('Architecture', 'amd64')]:
            if fields.get_all(field) != [expected]:
                raise SystemExit(f'Expected Debian {field} {expected}: {source}')
    with deb_tar_files(source, 'data', archives[1]) as (_, files):
        binary = 'usr/bin/trivium-desktop'
        if binary not in files or not files[binary].mode & stat.S_IXOTH:
            raise SystemExit(f'Debian package requires a nonempty executable {binary} for all users: {source}')
        for required in DEB_NOTICE_ENTRIES:
            if required not in files:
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
    deb = artifact_files(artifacts / 'trivium-deb', '*.deb')[0]
    validate_deb(deb, version)
    shutil.copyfile(deb, output / f'trivium-linux-x64-v{version}.deb')
    packages = [
        ('trivium-windows-exe', f'Trivium-v{version}.exe', f'trivium-windows-x64-v{version}.zip'),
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
