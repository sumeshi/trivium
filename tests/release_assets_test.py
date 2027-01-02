"""Exercise the release workflow's artifact layout on disk."""
import io
from pathlib import Path
import plistlib
import shutil
import subprocess
import sys
import tarfile
import tempfile
import unittest
import zipfile

SCRIPT = Path(__file__).resolve().parents[1] / 'scripts/release_assets.py'
BINARIES = {
    'trivium-windows-exe': ('Trivium-v1.2.3.exe', 'windows-x64'),
    'trivium-appimage': ('Trivium_1.2.3_amd64.AppImage', 'linux-x64'),
    'trivium-cli-x86_64-pc-windows-msvc': ('trivium-cli.exe', 'cli-windows-x64'),
    'trivium-cli-linux-x86_64': ('trivium-cli', 'cli-linux-x64'),
    'trivium-cli-macos-arm64': ('trivium-cli', 'cli-macos-arm64'),
    'trivium-cli-macos-x86_64': ('trivium-cli', 'cli-macos-x64'),
}
DEB_BINARY = 'usr/bin/trivium-desktop'
DEB_CONTROL = 'Package: trivium\nVersion: 1.2.3\nArchitecture: amd64\n'
DEB_FILES = {
    f'./{DEB_BINARY}': 'application',
    './usr/share/doc/trivium/copyright': 'trivium deb copyright',
    './usr/share/doc/trivium/LICENSE': 'trivium license',
    './usr/lib/Trivium/LICENSE': 'trivium license',
    './usr/lib/Trivium/THIRD_PARTY_LICENSES.txt': 'trivium third party notices',
}


def write_zip_entry(archive, name, content, mode=0o100644):
    info = zipfile.ZipInfo(name)
    info.create_system = 3
    info.external_attr = mode << 16
    archive.writestr(info, content)


def write_ar(path, members, *, pad_last=True):
    package = bytearray(b'!<arch>\n')
    for index, (name, payload) in enumerate(members):
        header = f'{name:<16}{0:<12}{0:<6}{0:<6}{"100644":<8}{len(payload):<10}`\n'.encode('ascii')
        package.extend(header)
        package.extend(payload)
        if len(payload) % 2 and (index < len(members) - 1 or pad_last):
            package.extend(b'\n')
    path.write_bytes(bytes(package))


def tar_payload(entries, binary_mode=0o755):
    buffer = io.BytesIO()
    with tarfile.open(fileobj=buffer, mode='w:gz') as archive:
        for name, content in entries.items():
            payload = content.encode()
            info = tarfile.TarInfo(name)
            info.size = len(payload)
            info.mode = binary_mode if name.removeprefix('./') == DEB_BINARY else 0o644
            archive.addfile(info, io.BytesIO(payload))
    return buffer.getvalue()


def deb_members(entries=DEB_FILES, *, binary_mode=0o755, control=DEB_CONTROL):
    return [
        ('debian-binary', b'2.0\n'),
        ('control.tar.gz', tar_payload({'./control': control})),
        ('data.tar.gz', tar_payload(entries, binary_mode)),
    ]


class ReleaseAssets(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.artifacts = self.root / 'artifacts'
        files = {name: binary for name, (binary, _) in BINARIES.items()}
        files['trivium-deb'] = 'Trivium_1.2.3_amd64.deb'
        for artifact, binary in files.items():
            directory = self.artifacts / artifact
            directory.mkdir(parents=True)
            for name in (binary, 'LICENSE', 'THIRD_PARTY_LICENSES.txt'):
                (directory / name).write_text(artifact)
            if artifact == 'trivium-deb':
                self.deb = directory / binary
                write_ar(self.deb, deb_members())
        self.apps = {}
        for arch, label in [('arm64', 'arm64'), ('x86_64', 'x64')]:
            directory = self.artifacts / f'trivium-macos-{arch}'
            directory.mkdir()
            self.apps[label] = directory / f'trivium-macos-{arch}-v1.2.3.zip'
            self.write_app(label, '1.2.3')

    def write_app(self, label, version, *, include_resources=True, include_signature=True,
                  executable=True, binary=b'application', omit_resource=None):
        plist = {'CFBundleShortVersionString': version, 'CFBundleExecutable': 'Trivium'}
        with zipfile.ZipFile(self.apps[label], 'w') as archive:
            write_zip_entry(archive, 'Trivium.app/Contents/Info.plist', plistlib.dumps(plist))
            write_zip_entry(archive, 'Trivium.app/Contents/MacOS/Trivium', binary,
                            0o100755 if executable else 0o100644)
            if include_signature:
                write_zip_entry(archive, 'Trivium.app/Contents/_CodeSignature/CodeResources', 'signature')
            if include_resources:
                if omit_resource != 'LICENSE':
                    write_zip_entry(archive, 'Trivium.app/Contents/Resources/LICENSE', 'license')
                if omit_resource != 'THIRD_PARTY_LICENSES.txt':
                    write_zip_entry(archive, 'Trivium.app/Contents/Resources/THIRD_PARTY_LICENSES.txt', 'notices')

    def prepare(self):
        return subprocess.run([sys.executable, str(SCRIPT), '1.2.3'], cwd=self.root, capture_output=True, text=True)

    def test_publishes_all_platforms_preserving_signed_zips_and_executable_modes(self):
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        output = self.root / 'release-assets'
        self.assertEqual(len(list(output.iterdir())), 9)
        self.assertEqual((output / 'trivium-linux-x64-v1.2.3.deb').read_bytes(), self.deb.read_bytes())
        for label, source in self.apps.items():
            self.assertEqual((output / f'trivium-macos-{label}-v1.2.3.zip').read_bytes(), source.read_bytes())
        for artifact, (binary, label) in BINARIES.items():
            with zipfile.ZipFile(output / f'trivium-{label}-v1.2.3.zip') as archive:
                self.assertEqual(set(archive.namelist()), {binary, 'LICENSE', 'THIRD_PARTY_LICENSES.txt'})
                self.assertEqual(archive.read(binary), artifact.encode())
                mode = archive.getinfo(binary).external_attr >> 16
                self.assertEqual(mode, 0o100644 if binary.endswith('.exe') else 0o100755)

    def test_rejects_stale_app_even_in_correctly_named_archive(self):
        self.write_app('x64', '1.2.2')
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Wrong application version', result.stderr)

    def test_rejects_missing_cli_license(self):
        (self.artifacts / 'trivium-cli-macos-arm64/LICENSE').unlink()
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Missing binary or license', result.stderr)

    def test_rejects_missing_macos_license_resources(self):
        for missing in ('LICENSE', 'THIRD_PARTY_LICENSES.txt'):
            with self.subTest(missing=missing):
                shutil.rmtree(self.root / 'release-assets', ignore_errors=True)
                for label in self.apps:
                    self.write_app(label, '1.2.3', omit_resource=missing)
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(f'Resources/{missing}', result.stderr)

    def test_rejects_non_executable_macos_binary(self):
        self.write_app('arm64', '1.2.3', executable=False)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('not executable', result.stderr)

    def test_rejects_empty_macos_binary(self):
        self.write_app('x64', '1.2.3', binary=b'')
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('application executable', result.stderr)

    def test_rejects_missing_macos_code_signature(self):
        self.write_app('arm64', '1.2.3', include_signature=False)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('_CodeSignature/CodeResources', result.stderr)

    def test_rejects_negative_deb_member_size(self):
        data = bytearray(self.deb.read_bytes())
        data[56:66] = b'-1        '
        self.deb.write_bytes(data)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Invalid Debian archive member size', result.stderr)

    def test_rejects_wrong_deb_architecture_or_version(self):
        for control, message in (
            (DEB_CONTROL.replace('1.2.3', '1.2.2'), 'Version'),
            (DEB_CONTROL.replace('amd64', 'arm64'), 'Architecture'),
            (DEB_CONTROL.replace('Architecture: amd64\n', ''), 'Architecture'),
            (DEB_CONTROL + 'Architecture: arm64\n', 'Architecture'),
        ):
            with self.subTest(control=control):
                shutil.rmtree(self.root / 'release-assets', ignore_errors=True)
                write_ar(self.deb, deb_members(control=control))
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def test_rejects_mislabeled_deb(self):
        self.deb.rename(self.deb.with_name('Trivium_1.2.3_arm64.deb'))
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('_1.2.3_amd64.deb', result.stderr)

    def test_rejects_deb_without_a_usable_desktop_executable(self):
        for binary, mode in ((None, 0o755), ('', 0o755), ('application', 0o644), ('application', 0o700)):
            with self.subTest(binary=binary, mode=mode):
                shutil.rmtree(self.root / 'release-assets', ignore_errors=True)
                entries = dict(DEB_FILES)
                if binary is None:
                    del entries[f'./{DEB_BINARY}']
                else:
                    entries[f'./{DEB_BINARY}'] = binary
                write_ar(self.deb, deb_members(entries, binary_mode=mode))
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(DEB_BINARY, result.stderr)

    def test_rejects_deb_missing_copyright_notice(self):
        entries = dict(DEB_FILES)
        del entries['./usr/share/doc/trivium/copyright']
        write_ar(self.deb, deb_members(entries))
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('usr/share/doc/trivium/copyright', result.stderr)

    def test_accepts_deb_notices_without_dot_slash_prefix(self):
        entries = {name.removeprefix('./'): content for name, content in DEB_FILES.items()}
        write_ar(self.deb, deb_members(entries))
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)

    def test_rejects_deb_missing_resource_notice(self):
        entries = dict(DEB_FILES)
        del entries['./usr/lib/Trivium/THIRD_PARTY_LICENSES.txt']
        write_ar(self.deb, deb_members(entries))
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('usr/lib/Trivium/THIRD_PARTY_LICENSES.txt', result.stderr)

    def test_rejects_invalid_deb_structure(self):
        marker, control, data = deb_members()
        for members, message in (
            ([control, data], 'Invalid Debian binary marker'),
            ([('debian-binary', b'1.0\n'), control, data], 'Invalid Debian binary marker'),
            ([marker, data], 'Expected one control archive'),
            ([marker, data, control], 'Expected Debian control archive'),
            ([marker, ('control.tar.bad', control[1]), data], 'Expected Debian control archive'),
            ([marker, control, ('data.tar.gz.bak', data[1])], 'Expected Debian data archive'),
        ):
            with self.subTest(members=[name for name, _ in members]):
                shutil.rmtree(self.root / 'release-assets', ignore_errors=True)
                write_ar(self.deb, members)
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def test_rejects_invalid_deb_control_archive(self):
        marker, _, data = deb_members()
        for payload, message in (
            (b'corrupt', 'Invalid Debian control archive'),
            (tar_payload({'./other': 'content'}), 'missing control'),
            (tar_payload({'./control': ''}), 'missing control'),
        ):
            with self.subTest(message=message):
                shutil.rmtree(self.root / 'release-assets', ignore_errors=True)
                write_ar(self.deb, [marker, ('control.tar.gz', payload), data])
                result = self.prepare()
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def test_rejects_deb_odd_final_member_without_padding(self):
        write_ar(self.deb, [*deb_members(), ('_trailing', b'x')], pad_last=False)
        result = self.prepare()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn('Invalid Debian archive member padding', result.stderr)

    @unittest.skipUnless(shutil.which('dpkg-deb'), 'Requires dpkg-deb')
    def test_accepts_zstd_compressed_deb_members(self):
        root = self.root / 'zstd-deb'
        control = root / 'DEBIAN'
        control.mkdir(parents=True)
        control.chmod(0o755)
        (control / 'control').write_text(
            DEB_CONTROL + 'Maintainer: Test <test@example.invalid>\nDescription: zstd fixture\n',
            encoding='utf-8',
        )
        for name, content in DEB_FILES.items():
            path = root / name.removeprefix('./')
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(content, encoding='utf-8')
        (root / DEB_BINARY).chmod(0o755)
        subprocess.run(['dpkg-deb', '-Zzstd', '--build', str(root), str(self.deb)], check=True, capture_output=True)
        package = self.deb.read_bytes()
        self.assertIn(b'control.tar.zst', package)
        self.assertIn(b'data.tar.zst', package)
        prepared = self.prepare()
        self.assertEqual(prepared.returncode, 0, prepared.stderr)
        self.assertEqual(
            (self.root / 'release-assets' / 'trivium-linux-x64-v1.2.3.deb').read_bytes(),
            package,
        )


if __name__ == '__main__':
    unittest.main()
