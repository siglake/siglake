#!/usr/bin/env python3
"""set_version.py <version> [<day>]: the version the three packages say, in their manifests and their lock files.

The packages are siglake, siglake-query (query/) and siglake-client (client/, which siglake has for its
commands that ask a reader and which is built alone as well): each lock file names those of them it holds.

A release, which is a version without a suffix, is also the newest release that README.md names: the image's
tag, the release's page and its tarball, and the line that says which release is the newest and of what day.
And the changelog's entry for it, whose heading says "not yet released" until then, is given its day. The day
is the second argument as those two write it ("18 December 2026"), or today's by UTC. A version with a suffix
(1.0.1-rc.1) changes neither file: the newest release is still the one before it.

Run from the repository's root, before a release is cut (scripts/release_node.sh refuses a checkout that does
not say the version it is asked to release). Nothing else is changed: the changelog's entry is written by hand.
"""
import datetime, pathlib, re, sys

new = sys.argv[1]
assert re.fullmatch(r'\d+\.\d+\.\d+(-[0-9A-Za-z.-]+)?', new), f'{new} is not a version'
root = pathlib.Path(__file__).resolve().parent.parent
manifest = (root / 'Cargo.toml').read_text()
name = re.search(r'^name = "([^"]+)"$', manifest, re.M).group(1)
old = re.search(r'^version = "([^"]+)"$', manifest, re.M).group(1)
# Each file, and the packages of ours it names.
files = {
    'Cargo.toml': None, 'query/Cargo.toml': None, 'client/Cargo.toml': None,
    'Cargo.lock': [name, f'{name}-client'], 'query/Cargo.lock': [name, f'{name}-query', f'{name}-client'], 'client/Cargo.lock': [f'{name}-client'],
}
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
said = ''
if '-' not in new:
    months = 'January February March April May June July August September October November December'.split()
    changelog = (root / 'CHANGELOG.md').read_text()
    headings = re.findall(rf'^## {re.escape(new)}, (.*)$', changelog, re.M)
    assert len(headings) == 1, f'CHANGELOG.md does not have an entry for {new} once'
    # The day: the one given, or the one the entry has already, or today's.
    today = datetime.datetime.now(datetime.timezone.utc).date()
    waiting = headings[0] == 'not yet released'
    day = sys.argv[2] if len(sys.argv) > 2 else f'{today.day} {months[today.month - 1]} {today.year}' if waiting else headings[0]
    assert re.fullmatch(rf'[1-9]\d? ({"|".join(months)}) \d{{4}}', day), f'{day} is not a day as the changelog writes one'
    assert waiting or day == headings[0], f'the entry for {new} is of {headings[0]} already'
    texts['CHANGELOG.md'] = changelog.replace(f'## {new}, {headings[0]}\n', f'## {new}, {day}\n')
    readme = (root / 'README.md').read_text()
    image = re.search(r'`ghcr\.io/siglake/siglake:(\d+\.\d+\.\d+)`', readme)
    assert image, 'README.md names no image of a release'
    was = image.group(1)
    # Each place that names the newest release, as it is written with the release before and with this one.
    for before, after in (
        (f'`ghcr.io/siglake/siglake:{was}`', f'`ghcr.io/siglake/siglake:{new}`'),
        (f'/releases/tag/v{was})', f'/releases/tag/v{new})'),
        (f'/releases/download/v{was}/siglake-{was}-linux-', f'/releases/download/v{new}/siglake-{new}-linux-'),
    ):
        assert readme.count(before) == 1, f'README.md does not have {before} once'
        readme = readme.replace(before, after)
    newest = re.findall(rf'The newest release is {re.escape(was)}, of [^.]+\.', readme)
    assert len(newest) == 1, 'README.md does not say once which release is the newest'
    texts['README.md'] = readme.replace(newest[0], f'The newest release is {new}, of {day}.')
    said = f'; README.md names {new} where it named {was}, and the entry of the changelog is of {day}'
for path, text in texts.items():
    (root / path).write_text(text)
print(f'{name}, {name}-query and {name}-client: {old} -> {new}{said}')
