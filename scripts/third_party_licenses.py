#!/usr/bin/env python3
"""Collect shipped dependency notices; refresh after updating either lockfile."""
import argparse
import hashlib
from html.parser import HTMLParser
import json
import os
from pathlib import Path
import re
import subprocess
import tomllib
from urllib.parse import quote

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = Path(__file__).resolve()
OUTPUT = ROOT / 'THIRD_PARTY_LICENSES.txt'
TITLE = 'Trivium third-party copyright notices and license terms'
BODY_INTRO = (
    'Includes Rust dependencies (including build tools) and npm production dependencies.\n'
    'License alternatives are reproduced as supplied; inclusion does not imply that every component is used on every platform.\n'
    'Source archives are available from https://crates.io/crates/<name>/<version> and https://www.npmjs.com/package/<name>/v/<version>.'
)
SYSTEM_MARKER = '\n=== Linux distribution components ===\n'
RUST_TARGETS = ('x86_64-unknown-linux-gnu', 'x86_64-pc-windows-msvc', 'aarch64-apple-darwin', 'x86_64-apple-darwin')
PACKAGE_OVERRIDE_KEY = re.compile(r'^(?:@[^/@\s]+/)?[^/@\s]+@[^/@\s]+$')
GENERATION_FILES = (
    'Cargo.lock',
    'package-lock.json',
    'package.json',
    'rust-toolchain.toml',
    'scripts/license_overrides.json',
)


class LicenseHTML(HTMLParser):
    def __init__(self):
        super().__init__()
        self.parts = []

    def handle_data(self, data):
        self.parts.append(data)

    def handle_starttag(self, tag, attrs):
        if tag in ('p', 'pre', 'li', 'h1', 'h2', 'h3', 'br'):
            self.parts.append('\n')


def manifest_paths():
    manifests = []
    for directory, subdirectories, filenames in os.walk(ROOT):
        subdirectories[:] = sorted(
            name for name in subdirectories if name not in {'.git', 'node_modules', 'target'}
        )
        if 'Cargo.toml' in filenames:
            manifests.append(Path(directory) / 'Cargo.toml')
    return sorted(manifests, key=lambda path: path.relative_to(ROOT).as_posix())


def generation_inputs():
    inputs = [(name, ROOT / name) for name in GENERATION_FILES]
    inputs.extend((manifest.relative_to(ROOT).as_posix(), manifest) for manifest in manifest_paths())
    inputs.append(('scripts/third_party_licenses.py', SCRIPT))
    return sorted(inputs)


def input_digest(path):
    return hashlib.sha256(path.read_text(encoding='utf-8').encode('utf-8')).hexdigest()


def dependency_header():
    hashes = []
    for name, path in generation_inputs():
        if not path.is_file():
            raise FileNotFoundError(f'License generation input is missing: {name}')
        hashes.append(f'{name} SHA256: {input_digest(path)}')
    return '\n'.join([*hashes, 'Rust targets: ' + ', '.join(RUST_TARGETS)])


def output_for_body(body):
    digest = hashlib.sha256(body.encode('utf-8')).hexdigest()
    return f'{TITLE}\n{dependency_header()}\nBody SHA256: {digest}\n{body}'


def refresh_body_digest(content):
    """Update the declared digest after appending distribution-only sections."""
    prefix = f'{TITLE}\n{dependency_header()}\nBody SHA256: '
    if not content.startswith(prefix):
        raise RuntimeError('Dependency notices metadata is stale; regenerate the notices first')
    rest = content[len(prefix):]
    _, separator, body = rest.partition('\n')
    if not separator:
        raise RuntimeError('Dependency notices checksum is malformed')
    digest = hashlib.sha256(body.encode('utf-8')).hexdigest()
    return f'{prefix}{digest}\n{body}'


def license_files(directory):
    files = (path for path in directory.rglob('*') if path.is_file()
                  and re.match(r'^(?:licen[cs]e|copying|copyright|notice|unlicense)(?:[._-]|$)|^third[-_ ]?party[-_ ]?(?:notices?|licen[cs]es?)', path.name, re.I)
                  and path.suffix != '.rs' and 'node_modules' not in path.relative_to(directory).parts)
    return sorted(files, key=lambda path: path.relative_to(directory).parts)


def license_notice(directory, file):
    name = file.relative_to(directory).as_posix()
    return f'\n--- {name} ---\n' + file.read_text(encoding='utf-8', errors='replace')


def cargo_packages():
    packages = {}
    for target in RUST_TARGETS:
        metadata = json.loads(subprocess.check_output([
            'cargo', 'metadata', '--locked', '--offline', '--format-version', '1',
            '--filter-platform', target], cwd=ROOT, encoding='utf-8'))
        nodes = {node['id']: node for node in metadata['resolve']['nodes']}
        pending = list(metadata['workspace_members'])
        seen = set()
        while pending:
            package = pending.pop()
            if package in seen:
                continue
            seen.add(package)
            pending.extend(dep['pkg'] for dep in nodes[package]['deps']
                           if any(kind['kind'] != 'dev' for kind in dep['dep_kinds']))
        packages.update({package['id']: package for package in metadata['packages']
                         if package['id'] in seen and package['source']})
    return sorted(packages.values(), key=lambda package: (package['name'], package['version']))


def locked_package_versions(cargo_lock=None, package_lock=None):
    cargo_lock = Path(cargo_lock) if cargo_lock else ROOT / 'Cargo.lock'
    package_lock = Path(package_lock) if package_lock else ROOT / 'package-lock.json'
    cargo = tomllib.loads(cargo_lock.read_text(encoding='utf-8'))
    packages = {f"{package['name']}@{package['version']}" for package in cargo.get('package', [])}
    lock = json.loads(package_lock.read_text(encoding='utf-8'))
    for path, record in lock.get('packages', {}).items():
        if not path or 'version' not in record:
            continue
        name = path.rsplit('node_modules/', 1)[-1] if 'node_modules/' in path else record.get('name', path)
        packages.add(f"{name}@{record['version']}")
    return packages


def stale_overrides(overrides, locked=None):
    if locked is None:
        locked = locked_package_versions()
    return sorted(name for name in overrides
                  if PACKAGE_OVERRIDE_KEY.fullmatch(name) and name not in locked)


def render():
    overrides = json.loads((ROOT / 'scripts/license_overrides.json').read_text(encoding='utf-8'))
    sections = [BODY_INTRO]
    sysroot = Path(subprocess.check_output(['rustc', '--print', 'sysroot'], encoding='utf-8').strip())
    rust_notice = sysroot / 'share/doc/rust/COPYRIGHT-library.html'
    if not rust_notice.is_file():
        raise RuntimeError('Install the rust-docs component to collect Rust standard library licenses')
    rust = LicenseHTML()
    rust.feed(rust_notice.read_text(encoding='utf-8'))
    sections.append('\n=== Rust Standard Library ===\n' + ''.join(rust.parts))
    shared = {}
    for package in cargo_packages():
        name = f"{package['name']}@{package['version']}"
        directory = Path(package['manifest_path']).parent
        files = license_files(directory)
        text = f"\n=== Rust: {name} ===\nLicense: {package['license']}\nSource: https://crates.io/crates/{package['name']}/{package['version']}\n"
        if files:
            for file in files:
                text += license_notice(directory, file) + '\n'
        elif notice := overrides.get(name):
            text += f"\nUpstream license: {notice['source']}\n\n{notice['text']}\n"
        elif (notice := overrides.get(package['repository'])) and notice['license'] in (package['license'] or '').split(' OR '):
            shared[notice['source']] = notice['text']
            text += f"\nShared {notice['license']} license: {notice['source']}\n"
        else:
            raise RuntimeError(f'Missing license text for {name}; add its upstream license to scripts/license_overrides.json')
        sections.append(text)
    for source, terms in shared.items():
        sections.append(f'\n=== Shared Rust license: {source} ===\n\n{terms}\n')
    lock = json.loads((ROOT / 'package-lock.json').read_text(encoding='utf-8'))
    for path, record in sorted(lock['packages'].items()):
        if not path or record.get('dev') or record.get('optional'):
            continue
        directory = ROOT / path
        package = json.loads((directory / 'package.json').read_text(encoding='utf-8'))
        files = license_files(directory)
        sections.append(f"\n=== npm: {package['name']}@{package['version']} ===\nLicense: {package.get('license', 'See license text')}\n")
        if not any(file.suffix != '.spdx' for file in files):
            notice = overrides.get(f"{package['name']}@{package['version']}")
            if not notice:
                raise RuntimeError(f'Missing npm license text: {path}')
            sections.append(f"\nUpstream license: {notice['source']}\n\n{notice['text']}\n")
        for file in files:
            sections.append(license_notice(directory, file))
    return output_for_body('\n'.join(sections) + '\n')


def write_notices(content):
    OUTPUT.write_bytes(content.encode('utf-8'))


def verify():
    if not OUTPUT.is_file():
        raise ValueError('Dependency notices are missing; run npm ci, cargo fetch, and python scripts/third_party_licenses.py')
    content = OUTPUT.read_bytes().decode('utf-8')
    if SYSTEM_MARKER in content:
        raise ValueError('Dependency notices include Linux system components; regenerate without --include-system')
    try:
        header = dependency_header()
    except OSError as error:
        raise ValueError(f'Cannot read license generation inputs: {error}') from error
    prefix = f'{TITLE}\n{header}\nBody SHA256: '
    if not content.startswith(prefix):
        raise ValueError('Dependency notices metadata is stale; run npm ci, cargo fetch, and python scripts/third_party_licenses.py')
    declared, separator, body = content[len(prefix):].partition('\n')
    if not separator or not re.fullmatch(r'[0-9a-f]{64}', declared):
        raise ValueError('Dependency notices checksum is missing or malformed; regenerate with python scripts/third_party_licenses.py')
    if not body.startswith(BODY_INTRO + '\n'):
        raise ValueError('Dependency notices body has an unexpected start; regenerate with python scripts/third_party_licenses.py')
    if hashlib.sha256(body.encode('utf-8')).hexdigest() != declared:
        raise ValueError('Dependency notices body is modified or stale; run npm ci, cargo fetch, and python scripts/third_party_licenses.py')
    overrides = json.loads((ROOT / 'scripts/license_overrides.json').read_text(encoding='utf-8'))
    if stale := stale_overrides(overrides):
        raise ValueError('Stale license overrides for packages absent from the lockfiles: ' + ', '.join(stale))
    # A checksum stored in the same file can be updated alongside a manual body
    # edit. Regenerate the notices in memory from the hashed inputs and compare
    # the complete body, including license texts and package manifests.
    try:
        expected = render()
    except (OSError, RuntimeError, KeyError, subprocess.CalledProcessError, json.JSONDecodeError) as error:
        raise ValueError(
            'Cannot regenerate license notices to verify their body: '
            f'{error}; run npm ci, cargo fetch --locked, and python scripts/third_party_licenses.py'
        ) from error
    if content != expected:
        raise ValueError(
            'Dependency notices body does not match generated dependency inputs; '
            'run npm ci, cargo fetch, and python scripts/third_party_licenses.py'
        )


def distribution_notices(share):
    # AppImage carries system libraries as well as the application. Preserve the
    # distro's original copyright/license/source notices, including dlopen libs.
    # Include all installed notices conservatively; identical texts appear once.
    notices = {}
    for path in sorted((share / 'doc').glob('*/copyright')):
        if path.is_file():
            contents = path.read_text(encoding='utf-8', errors='replace')
            notices.setdefault(contents, []).append(path.parent.name)
    if not notices:
        raise RuntimeError('No Linux distribution copyright notices found')
    # Debian notices refer to these texts by path, which may not exist on an AppImage host.
    common = share / 'common-licenses'
    if not (common / 'LGPL-2.1').is_file():
        raise RuntimeError('Missing common license text for GTK (LGPL-2.1)')
    for path in sorted(common.iterdir()):
        if path.is_file():
            contents = path.read_text(encoding='utf-8', errors='replace')
            notices.setdefault(contents, []).append(str(path))
    return notices


def include_system():
    notices = distribution_notices(Path('/usr/share'))
    text = OUTPUT.read_bytes().decode('utf-8').split(SYSTEM_MARKER)[0]
    text += SYSTEM_MARKER
    packages = subprocess.check_output([
        'dpkg-query', '--show', '--showformat',
        '${binary:Package}\t${Version}\t${source:Package}\t${source:Version}\n'], text=True)
    # Preserve exact source versions for obtaining the corresponding library
    # sources, including distribution patches, rather than linking only upstream.
    ubuntu = 'ID=ubuntu' in Path('/etc/os-release').read_text()
    text += '\nInstalled package versions and corresponding source archives:\n'
    for record in packages.splitlines():
        binary, version, source, source_version = record.split('\t')
        source = source or binary.split(':')[0]
        source_version = source_version or version
        base = 'https://launchpad.net/ubuntu/+source/' if ubuntu else 'https://sources.debian.org/src/'
        text += f'{binary} {version}: {base}{quote(source, safe="")}/{quote(source_version, safe="")}\n'
    for contents, packages in notices.items():
        text += '\n--- ' + ', '.join(packages) + ' ---\n' + contents + '\n'
    # Distribution copies include the appended system notices, so the declared
    # digest must cover the complete body that ships with the application.
    write_notices(refresh_body_digest(text))
    print(f'Included {len(notices)} distinct Linux copyright/license notices')


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--check', action='store_true', help='Check generation inputs, body checksum, target coverage and override freshness')
    mode.add_argument('--include-system', action='store_true', help='Append original Linux runtime component notices before bundling')
    args = parser.parse_args()
    if args.check:
        try:
            verify()
        except (OSError, ValueError, json.JSONDecodeError) as error:
            parser.error(str(error))
    elif args.include_system:
        include_system()
    else:
        write_notices(render())
        print(f'Wrote {OUTPUT.name} ({OUTPUT.stat().st_size:,} bytes)')


if __name__ == '__main__':
    main()
