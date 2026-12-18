#!/usr/bin/env python3
"""set_version.py <version>: the version the two packages say, in their manifests and their lock files.

Run from the repository's root, before a release is cut (scripts/release_node.sh refuses a checkout that does
not say the version it is asked to release). Nothing else is changed: the changelog's entry is written by hand.
"""
import pathlib, re, sys

new = sys.argv[1]
assert re.fullmatch(r'\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?', new), f'{new} is not a version'
root = pathlib.Path(__file__).resolve().parent.parent
manifest = (root / 'Cargo.toml').read_text()
name = re.search(r'^name = "([^"]+)"$', manifest, re.M).group(1)
old = re.search(r'^version = "([^"]+)"$', manifest, re.M).group(1)
# Each file, and the packages of ours it names.
files = {'Cargo.toml': None, 'query/Cargo.toml': None, 'Cargo.lock': [name], 'query/Cargo.lock': [name, f'{name}-query']}
texts = {}
for path, packages in files.items():
    text = (root / path).read_text()
    if packages is None:
        was, now = f'\nversion = "{old}"\n', f'\nversion = "{new}"\n'
        assert text.count(was) == 1, f'{path} does not say {old} once'
        text = text.replace(was, now)
    else:
        for package in packages:
            was, now = f'name = "{package}"\nversion = "{old}"\n', f'name = "{package}"\nversion = "{new}"\n'
            assert text.count(was) == 1, f'{path} does not have {package} {old} once'
            text = text.replace(was, now)
    texts[path] = text
for path, text in texts.items():
    (root / path).write_text(text)
print(f'{name} and {name}-query: {old} -> {new}')
