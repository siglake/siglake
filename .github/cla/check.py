"""The contributor license agreement check. Goes to .github/cla/check.py in the product's repository.

    check.py collect <signatures>   write a file for every new signature found in the comments
    check.py report  <signatures>   say on every open pull request whether everyone in it is covered

<signatures> is a checkout of the private repository that keeps the signatures. Between the two commands
the workflow commits and pushes what `collect` wrote, so nobody is reported as signed whose signature is
not kept. Both commands look at ALL open pull requests and take nothing from the event that started the
run: no text a stranger wrote is ever a command, a path or a part of a workflow expression.

Who has to be covered: the account that opened the pull request (GitHub vouches for it) and every author
and co-author of its commits (git does not: anyone can write any e-mail address into a commit, which is
why the opener is always asked, whoever the commits say wrote them).

Covered means one of: on the allow list of config.json; a signature kept under signatures/; named in the
list of a company that signed, under companies/. Co-authors that are AI tools (config.json, "tools") are
passed over: a tool cannot sign, and the person who opens the pull request answers for its output.

It writes as a GitHub App of our own, made for this alone (config.json, "app"). An app's comments start
workflows, which those of a workflow's built-in token do not, so it has to know its own.

Reads GITHUB_TOKEN (the App's), CLA_APP_SLUG (the App it belongs to), GITHUB_REPOSITORY and, where they
are set, GITHUB_API_URL, GITHUB_GRAPHQL_URL, GITHUB_SERVER_URL, GITHUB_RUN_ID, GITHUB_SHA. Standard
library only. The log of a public repository is public, so it is given logins and numbers, never names
or e-mail addresses."""
import datetime
import hashlib
import json
import os
import pathlib
import re
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = pathlib.Path(__file__).resolve().parent
MARK = '<!-- siglake-cla -->'
MOST_COMMITS = 250                # a pull request this long is left to a maintainer, not read in part
LOGIN = r'[A-Za-z0-9](?:[A-Za-z0-9-]*)(?:\[bot\])?'
NOREPLY = re.compile(r'^(\d+)\+(' + LOGIN + r')@users\.noreply\.github\.com$', re.I)

COMMITS = """query($owner:String!,$name:String!,$number:Int!,$after:String){
 repository(owner:$owner,name:$name){pullRequest(number:$number){
  commits(first:100,after:$after){pageInfo{hasNextPage endCursor}
   nodes{commit{oid authors(first:100){totalCount nodes{name email user{databaseId login}}}}}}}}}"""


class Stop(Exception):
    """Something a maintainer has to mend; nothing was changed on GitHub."""


class GitHub:
    def __init__(self, repo, token, api, graphql):
        self.repo, self.token, self.api, self.graph = repo, token, api.rstrip('/'), graphql

    def _send(self, method, url, body=None):
        for wait in (2, 5, None):
            req = urllib.request.Request(url, method=method, data=None if body is None else json.dumps(body).encode())
            req.add_header('Authorization', 'Bearer ' + self.token)
            req.add_header('Accept', 'application/vnd.github+json')
            req.add_header('User-Agent', 'cla-check')
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    return json.loads(r.read() or b'null')
            except urllib.error.HTTPError as e:
                if e.code < 500 or wait is None:
                    raise
            time.sleep(wait)

    def call(self, method, path, body=None):
        return self._send(method, f'{self.api}/repos/{self.repo}{path}', body)

    def user(self, login):
        return self._send('GET', f'{self.api}/users/{urllib.parse.quote(login)}')

    def pages(self, path):
        n = 1
        while True:
            got = self.call('GET', f"{path}{'&' if '?' in path else '?'}per_page=100&page={n}")
            yield from got
            if len(got) < 100:
                return
            n += 1

    def commits(self, number):
        """[(sha, [author, co-author, ...])], or None where the pull request is too long to be read whole."""
        owner, name = self.repo.split('/')
        found, after = [], None
        while True:
            r = self._send('POST', self.graph, {'query': COMMITS, 'variables': {
                'owner': owner, 'name': name, 'number': number, 'after': after}})
            if r.get('errors'):
                raise RuntimeError('GraphQL: ' + '; '.join(str(e.get('type') or 'error') for e in r['errors']))
            page = r['data']['repository']['pullRequest']['commits']
            for node in page['nodes']:
                authors = node['commit']['authors']
                if authors['totalCount'] > len(authors['nodes']):
                    return None
                found.append((node['commit']['oid'], authors['nodes']))
            if len(found) >= MOST_COMMITS:
                return None
            if not page['pageInfo']['hasNextPage']:
                return found
            after = page['pageInfo']['endCursor']


def load_config(root):
    """config.json, once it is filled in and the agreement is, byte for byte, the text it names."""
    text = (HERE / 'config.json').read_text(encoding='utf-8')
    left = sorted(set(re.findall(r'\[[A-Z][A-Z0-9 ]+\]', text)))
    if left:
        raise Stop('config.json still has to be filled in: ' + ', '.join(left))
    c = json.loads(text)
    for a in [c['app'], *c['allow']['accounts']]:
        if not isinstance(a.get('id'), int) or not re.fullmatch(LOGIN, a.get('login', '')):
            raise Stop('config.json: the App and every account on the allow list need a login and a number')
    one = c['individual']
    is_now = hashlib.sha256((root / one['document']).read_bytes()).hexdigest()
    if is_now != one['sha256']:
        raise Stop(f"{one['document']} is not the text config.json names (its sha256 is {is_now}). A changed text "
                   'is a new version: give it a new number, and take the old one out of "accepted" if those who '
                   'signed it must sign again.')
    if one['version'] not in one['accepted']:
        raise Stop('config.json: the version now asked for is not among those accepted')
    return c


def know_ourselves(gh, c):
    """Stop unless the token is that of the App config.json names, under the number it gives. The check finds its own
    comment by that number: with a wrong one it would not know it again, and would post another at every run."""
    login, slug = c['app']['login'], os.environ['CLA_APP_SLUG']
    if f'{slug}[bot]' != login:
        raise Stop(f'the token is that of the App {slug}, and config.json names {login}')
    number = gh.user(login)['id']
    if number != c['app']['id']:
        raise Stop(f"the number of {login} is {number}, and config.json says {c['app']['id']}")


def load_signed(where, c, today):
    """The numbers of the accounts covered by a signature of their own or by their company's."""
    signed, by_company = set(), set()
    for f in sorted((where / 'signatures').glob('*.json')):
        s = json.loads(f.read_text(encoding='utf-8'))
        if s['version'] in c['individual']['accepted']:
            signed.add(int(s['github_id']))
    for f in sorted((where / 'companies').glob('*.json')):
        s = json.loads(f.read_text(encoding='utf-8'))
        if s['version'] in c['company']['accepted']:
            for p in s['people']:
                if p['from'] <= today and (p.get('until') is None or today <= p['until']):
                    by_company.add(int(p['github_id']))
    return signed, by_company


def account(author):
    """(number, login) of a commit's author, or None. An app has no `user` here: its address says who it is."""
    if author.get('user'):
        return int(author['user']['databaseId']), author['user']['login']
    m = NOREPLY.match(author.get('email') or '')
    return (int(m[1]), m[2]) if m else None


def missing(gh, pr, c, covered):
    """What keeps this pull request from being covered: accounts {number: login}, commits whose author has no
    account, and a reason only a maintainer can clear."""
    allowed = {(a['id'], a['login'].lower()) for a in [c['app'], *c['allow']['accounts']]}
    ours = {e.lower() for e in c['allow']['unlinked_emails']}
    tools = {e.lower() for e in c['tools']}
    accounts, unlinked = {}, []

    def need(number, login):
        if (number, login.lower()) not in allowed and number not in covered:
            accounts[number] = login

    opener = pr.get('user')
    if not opener:
        return {}, [], 'the account that opened it is gone'
    trusted = (opener['id'], opener['login'].lower()) in allowed
    if opener['type'] != 'User' and not trusted:
        return {}, [], 'it was opened by an app, and an app cannot sign'
    need(opener['id'], opener['login'])
    commits = gh.commits(pr['number'])
    if commits is None:
        return accounts, [], 'it is too long for the check to read'
    for sha, authors in commits:
        for a in authors:
            mail = (a.get('email') or '').lower()
            if mail in tools:
                continue
            who = account(a)
            if who:
                need(*who)
            elif not (trusted and mail in ours):     # our own machines' address counts in our own pull requests only
                unlinked.append(sha)
    return accounts, sorted(set(unlinked)), None


def sentence(c, name):
    return c['sentence'].replace('{version}', c['individual']['version']).replace('{name}', name)


def signature_in(comment, c):
    """The name a comment signs with, or None. The whole comment has to be the sentence, as it was first posted:
    anyone who can write to the repository can edit anyone's comment, so an edited one does not count. Nor does
    an app's, our own above all: its comment holds the very sentence it asks for."""
    user = comment.get('user')
    if not user or user.get('type') != 'User' or comment['created_at'] != comment['updated_at']:
        return None
    said = ' '.join((comment.get('body') or '').strip().strip('`').split())
    before = ' '.join(sentence(c, '').split())
    if said[:len(before)].lower() != before.lower():
        return None
    name = said[len(before):].strip()
    if not 2 <= len(name) <= 100 or not any(ch.isalpha() for ch in name) or re.search(r'[<>\[\]`@]', name):
        return None
    return None if name.lower().strip('. ') == c['name_shown'].lower() else name


def collect(gh, c, where, today):
    signed, by_company = load_signed(where, c, today)
    version, new = c['individual']['version'], 0

    def keep(comment, name, number):
        nonlocal new
        user = comment['user']
        f = where / 'signatures' / f"{int(user['id'])}-{version}.json"
        if f.exists():
            return
        f.parent.mkdir(exist_ok=True)
        f.write_text(json.dumps({
            'agreement': 'individual', 'version': version, 'agreement_sha256': c['individual']['sha256'],
            'agreement_document': c['individual']['document'], 'agreement_commit': os.environ.get('GITHUB_SHA'),
            'github_id': user['id'], 'github_login': user['login'], 'full_name': name,
            'signed_at': comment['created_at'], 'comment_url': comment['html_url'], 'comment_id': comment['id'],
            'comment_body': comment['body'], 'repository': gh.repo, 'issue_or_pull_request': number,
            'recorded_at': datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%dT%H:%M:%SZ'),
            'recorded_by_run': os.environ.get('GITHUB_RUN_ID'),
        }, indent=1, ensure_ascii=False) + '\n', encoding='utf-8')
        signed.add(int(user['id']))
        new += 1
        print(f"signed: {user['login']} in #{number}")

    failed = 0
    for pr in gh.pages('/pulls?state=open'):
        try:
            accounts, _, _ = missing(gh, pr, c, signed | by_company)
            if accounts:
                for comment in gh.pages(f"/issues/{pr['number']}/comments"):
                    name = signature_in(comment, c)
                    if name and comment['user']['id'] in accounts:
                        keep(comment, name, pr['number'])
        except (urllib.error.URLError, RuntimeError, KeyError, TypeError, TimeoutError) as e:
            failed += 1
            print(f"#{pr['number']} could not be read: {type(e).__name__} {getattr(e, 'code', '')}")
    if c['signing_issue']:      # where someone with no open pull request signs
        try:
            for comment in gh.pages(f"/issues/{int(c['signing_issue'])}/comments"):
                name = signature_in(comment, c)
                if name and comment['user']['id'] not in signed:
                    keep(comment, name, int(c['signing_issue']))
        except (urllib.error.URLError, RuntimeError, KeyError, TypeError, TimeoutError) as e:
            failed += 1
            print(f"the signing issue could not be read: {type(e).__name__} {getattr(e, 'code', '')}")
    print(f'new signatures: {new}; not read this time: {failed}')
    return 0        # one pull request that cannot be read must not keep `report` from the others: it ends red there


def link(gh, path):
    return f"{os.environ.get('GITHUB_SERVER_URL', 'https://github.com')}/{gh.repo}/blob/HEAD/{path}"


def words(gh, c, accounts, unlinked, reason):
    """The comment's text. Logins, numbers of commits and our own words only: the name in a commit is whatever
    its author typed, and has no place in a comment of ours."""
    if not (accounts or unlinked or reason):
        text = (HERE / 'comment-signed.md').read_text(encoding='utf-8')
    else:
        text = (HERE / 'comment.md').read_text(encoding='utf-8')
        lines = [f'- [{login}](https://github.com/{login}) has not signed yet' for _, login in sorted(accounts.items())]
        lines += [f'- the author of commit {sha[:12]} has an e-mail address that belongs to no GitHub account' for sha in unlinked]
        lines += [f'- a maintainer has to look at this pull request: {reason}'] if reason else []
        text = text.replace('{who}', '\n'.join(lines))
    for k, v in {'{agreement}': link(gh, c['individual']['document']), '{company_agreement}': link(gh, c['company']['document']),
                 '{version}': c['individual']['version'], '{contact}': c['contact'],
                 '{sentence}': sentence(c, c['name_shown'])}.items():
        text = text.replace(k, v)
    return MARK + '\n' + text.strip() + '\n'


def report(gh, c, where, today):
    signed, by_company = load_signed(where, c, today)
    failed = 0
    for pr in gh.pages('/pulls?state=open'):
        n = pr['number']
        try:
            accounts, unlinked, reason = missing(gh, pr, c, signed | by_company)
            waits = len(accounts) + len(unlinked) + bool(reason)
            state = 'pending' if waits else 'success'
            if reason:
                said = 'A maintainer has to look: ' + reason
            elif waits:
                said = f'Waiting for the license agreement ({waits} to go); see the comment'
            else:
                said = 'Everyone in this pull request is covered'
            sha = pr['head']['sha']
            # The newest of that name. One somebody else made does not do, whatever it says: the ruleset takes ours only.
            now = next((s for s in gh.pages(f'/commits/{sha}/statuses') if s['context'] == c['status']), None)
            by_us = now and (now.get('creator') or c['app'])['id'] == c['app']['id']
            if not by_us or (now['state'], now['description']) != (state, said):
                gh.call('POST', f'/statuses/{sha}', {'state': state, 'context': c['status'], 'description': said,
                                                     'target_url': link(gh, c['individual']['document'])})
            ours = [m for m in gh.pages(f'/issues/{n}/comments')
                    if m.get('user') and m['user']['id'] == c['app']['id'] and (m.get('body') or '').startswith(MARK)]
            text = words(gh, c, accounts, unlinked, reason)
            if ours and ours[0]['body'].strip() != text.strip():
                gh.call('PATCH', f"/issues/comments/{ours[0]['id']}", {'body': text})
            elif not ours and waits:
                gh.call('POST', f'/issues/{n}/comments', {'body': text})
            print(f'#{n}: {state}, {waits} to go')
        except (urllib.error.URLError, RuntimeError, KeyError, TypeError, TimeoutError) as e:
            failed += 1       # its status stays as it was, and a commit without one cannot be merged once the check is required
            print(f'#{n} could not be reported: {type(e).__name__} {getattr(e, "code", "")}')
    return 1 if failed else 0


def main(argv):
    if len(argv) != 2 or argv[0] not in ('collect', 'report'):
        print(__doc__)
        return 2
    where = pathlib.Path(argv[1])
    if not where.is_dir():
        print(f'no directory {where}')
        return 2
    gh = GitHub(os.environ['GITHUB_REPOSITORY'], os.environ['GITHUB_TOKEN'],
                os.environ.get('GITHUB_API_URL', 'https://api.github.com'),
                os.environ.get('GITHUB_GRAPHQL_URL', 'https://api.github.com/graphql'))
    try:
        c = load_config(pathlib.Path(os.environ.get('CLA_ROOT') or HERE.parent.parent))
        know_ourselves(gh, c)
    except (Stop, urllib.error.URLError, TimeoutError) as e:
        print(f'stopped, nothing changed: {e}')
        return 1
    today = datetime.datetime.now(datetime.timezone.utc).strftime('%Y-%m-%d')
    return (collect if argv[0] == 'collect' else report)(gh, c, where, today)


if __name__ == '__main__':
    sys.exit(main(sys.argv[1:]))
