"""Exercise the release workflow's artifact layout on disk."""
from pathlib import Path
import plistlib
import subprocess
import sys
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
        self.apps = {}
        for arch, label in [('arm64', 'arm64'), ('x86_64', 'x64')]:
            directory = self.artifacts / f'trivium-macos-{arch}'
            directory.mkdir()
            self.apps[label] = directory / f'trivium-macos-{arch}-v1.2.3.zip'
            self.write_app(label, '1.2.3')

    def write_app(self, label, version):
        plist = {'CFBundleShortVersionString': version, 'CFBundleExecutable': 'Trivium'}
        with zipfile.ZipFile(self.apps[label], 'w') as archive:
            archive.writestr('Trivium.app/Contents/Info.plist', plistlib.dumps(plist))
            archive.writestr('Trivium.app/Contents/MacOS/Trivium', label)
            archive.writestr('Trivium.app/Contents/_CodeSignature/CodeResources', 'signature')

    def prepare(self):
        return subprocess.run([sys.executable, str(SCRIPT), '1.2.3'], cwd=self.root, capture_output=True, text=True)

    def test_publishes_all_platforms_preserving_signed_zips_and_executable_modes(self):
        result = self.prepare()
        self.assertEqual(result.returncode, 0, result.stderr)
        output = self.root / 'release-assets'
        self.assertEqual(len(list(output.iterdir())), 9)
        self.assertEqual((output / 'trivium-linux-x64-v1.2.3.deb').read_text(), 'trivium-deb')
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


if __name__ == '__main__':
    unittest.main()
