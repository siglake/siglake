"""python3 -I .github/cla/test_check.py : check.py against a stand-in for GitHub on this machine. No network, no account."""
import contextlib
import hashlib
import http.server
import importlib.util
import io
import json
import os
import pathlib
import re
import shutil
import tempfile
import threading
import unittest
import urllib.parse

HERE = pathlib.Path(__file__).resolve().parent
OWNER, MANAGER, DEPENDABOT = (1, 'the-owner'), (327690314, 'siglake-manager[bot]'), (49699333, 'dependabot[bot]')
SELF = (5150, 'our-cla[bot]')         # the App the check runs as
ANN, BEN, CY = (1001, 'ann'), (1002, 'ben'), (1003, 'cy')
SAY = 'I have read the Siglake Contributor License Agreement, version 1.0, and I agree to it. Full name: '


def user(who):
    return {'id': who[0], 'login': who[1], 'type': 'Bot' if who[1].endswith('[bot]') else 'User'}


def by(who, mail=None):
    """A commit's author as GraphQL gives it: an app has no `user`, only its address."""
    app = who[1].endswith('[bot]')
    return {'name': who[1], 'email': mail or f'{who[0]}+{who[1]}@users.noreply.github.com',
            'user': None if app else {'databaseId': who[0], 'login': who[1]}}


def stranger(mail, name='x'):
    return {'name': name, 'email': mail, 'user': None}


class World:
    def __init__(self):
        self.prs, self.commits, self.comments, self.statuses, self.writes, self.broken = [], {}, {}, {}, [], set()
        self.ids, self.users = 0, {SELF[1]: SELF[0]}

    def pr(self, number, opener, *commits):
        self.prs.append({'number': number, 'user': user(opener), 'head': {'sha': f'{number:040x}'}})
        self.commits[number] = [(f'{number:020x}{i:020x}', list(a)) for i, a in enumerate(commits)]

    def says(self, number, who, body, edited=False):
        self.ids += 1
        self.comments.setdefault(number, []).append({
            'id': self.ids, 'user': user(who), 'body': body, 'html_url': f'https://example.invalid/{number}#{self.ids}',
            'created_at': '2027-01-01T00:00:00Z', 'updated_at': '2027-01-02T00:00:00Z' if edited else '2027-01-01T00:00:00Z'})

    def states(self, sha, who, body):
        self.statuses.setdefault(sha, []).insert(0, {**body, 'creator': user(who)})      # newest first

    def answer(self, method, path, query, body):
        if path == '/graphql':
            v = body['variables']
            if v['number'] in self.broken:
                return {'errors': [{'type': 'INTERNAL'}]}
            at, all_ = int(v['after'] or 0), self.commits[v['number']]
            return {'data': {'repository': {'pullRequest': {'commits': {
                'pageInfo': {'hasNextPage': at + 100 < len(all_), 'endCursor': str(at + 100)},
                'nodes': [{'commit': {'oid': s, 'authors': {'totalCount': len(a), 'nodes': a[:100]}}} for s, a in all_[at:at + 100]]}}}}}
        if path.startswith('/users/'):
            return {'id': self.users[urllib.parse.unquote(path.removeprefix('/users/'))]}
        path = path.removeprefix('/repos/siglake/siglake')
        per, page = int(query.get('per_page', 30)), int(query.get('page', 1))
        cut = lambda rows: rows[(page - 1) * per:page * per]
        if method != 'GET':
            self.writes.append((method, path, body))
        if path == '/pulls':
            return cut(self.prs)
        if m := re.fullmatch(r'/issues/(\d+)/comments', path):
            if method == 'POST':
                self.says(int(m[1]), SELF, body['body'])
                return {}
            return cut(self.comments.get(int(m[1]), []))
        if m := re.fullmatch(r'/issues/comments/(\d+)', path):
            next(c for cs in self.comments.values() for c in cs if c['id'] == int(m[1]))['body'] = body['body']
            return {}
        if m := re.fullmatch(r'/statuses/(\w+)', path):
            self.states(m[1], SELF, body)
            return {}
        if m := re.fullmatch(r'/commits/(\w+)/statuses', path):
            return cut(self.statuses.get(m[1], []))
        raise KeyError(path)


class Check(unittest.TestCase):
    def setUp(self):
        self.dir = pathlib.Path(tempfile.mkdtemp(prefix='cla-test-'))
        self.addCleanup(shutil.rmtree, self.dir)
        here = self.dir / '.github' / 'cla'
        here.mkdir(parents=True)
        for f in ('check.py', 'comment.md', 'comment-signed.md'):
            shutil.copy(HERE / f, here / f)
        (self.dir / 'CLA.md').write_text('the agreement\n')
        self.c = json.loads((HERE / 'config.json').read_text())
        self.c['individual']['sha256'] = hashlib.sha256(b'the agreement\n').hexdigest()
        self.c['contact'] = 'cla@example.invalid'
        self.c['allow']['accounts'][0].update(login=OWNER[1], id=OWNER[0])
        self.c['app'] = {'login': SELF[1], 'id': SELF[0]}
        self.config = here / 'config.json'
        self.config.write_text(json.dumps(self.c))
        spec = importlib.util.spec_from_file_location('check', here / 'check.py')
        self.check = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(self.check)
        self.kept = self.dir / 'kept'
        self.kept.mkdir()
        self.w = w = World()

        class Handler(http.server.BaseHTTPRequestHandler):
            def do(self):
                u = urllib.parse.urlsplit(self.path)
                n = int(self.headers.get('Content-Length') or 0)
                out = json.dumps(w.answer(self.command, u.path, dict(urllib.parse.parse_qsl(u.query)),
                                          json.loads(self.rfile.read(n)) if n else None)).encode()
                self.send_response(200)
                self.send_header('Content-Length', str(len(out)))
                self.end_headers()
                self.wfile.write(out)
            do_GET = do_POST = do_PATCH = do

            def log_message(self, *a):
                pass
        server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        threading.Thread(target=server.serve_forever, daemon=True).start()
        self.addCleanup(server.server_close)
        self.addCleanup(server.shutdown)
        base = f'http://127.0.0.1:{server.server_port}'
        os.environ.update(GITHUB_REPOSITORY='siglake/siglake', GITHUB_TOKEN='none', GITHUB_API_URL=base,
                          GITHUB_GRAPHQL_URL=base + '/graphql', GITHUB_RUN_ID='7', CLA_ROOT=str(self.dir), CLA_APP_SLUG='our-cla')

    def run_(self, *what):
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            code = [self.check.main([w, str(self.kept)]) for w in what or ('collect', 'report')]
        self.log = out.getvalue()
        return code

    def state(self, number):
        return self.w.statuses[f'{number:040x}'][0]['state']

    def bot(self, number):
        return [c['body'] for c in self.w.comments.get(number, []) if c['user']['id'] == SELF[0]]

    def files(self):
        return sorted(f.name for f in self.kept.rglob('*.json'))

    def test_first_time_contributor_is_asked_signs_and_is_kept(self):
        self.w.pr(20, ANN, [by(ANN)])
        self.assertEqual(self.run_(), [0, 0])
        self.assertEqual(self.state(20), 'pending')
        self.assertEqual(len(self.bot(20)), 1)
        self.assertIn(SAY + 'YOUR FULL NAME', self.bot(20)[0])
        self.assertNotRegex(self.bot(20)[0], r'\{\w+\}')       # every blank of the text is filled
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.run_()
        self.assertEqual(self.state(20), 'success')
        self.assertEqual(len(self.bot(20)), 1)
        self.assertIn('Everyone in this pull request is covered', self.bot(20)[0])
        kept = json.loads((self.kept / 'signatures' / '1001-1.0.json').read_text())
        self.assertEqual((kept['full_name'], kept['github_id'], kept['comment_body'], kept['agreement_sha256']),
                         ('Ann Example', 1001, SAY + 'Ann Example', self.c['individual']['sha256']))
        self.assertNotIn('Ann Example', self.log)              # the log is public
        self.w.pr(21, ANN, [by(ANN)])                          # and never again
        self.run_()
        self.assertEqual((self.state(21), self.bot(21)), ('success', []))

    def test_nothing_is_written_twice(self):
        self.w.pr(20, ANN, [by(ANN)])
        self.run_()
        n = len(self.w.writes)
        self.run_()
        self.assertEqual(len(self.w.writes), n)

    def test_reported_as_signed_only_once_it_is_kept(self):
        self.w.pr(20, ANN, [by(ANN)])
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.run_('report')
        self.assertEqual(self.state(20), 'pending')

    def test_what_is_not_a_signature(self):
        self.w.pr(20, ANN, [by(ANN)])
        for body in ('> ' + SAY + 'Ann Example', SAY + 'YOUR FULL NAME', SAY + 'YOUR FULL NAME.', SAY, 'I agree',
                     SAY.replace('1.0', '0.9') + 'Ann Example', 'No. ' + SAY + 'Ann Example', SAY + '<img src=x>', SAY + '12345'):
            self.w.says(20, ANN, body)
        self.w.says(20, ANN, SAY + 'Ann Example', edited=True)   # someone with write access may have done it
        self.w.says(20, BEN, SAY + 'Ann Example')                # not hers to give
        self.run_()
        self.assertEqual((self.state(20), self.files()), ('pending', []))

    def test_how_people_type_it(self):
        for i, body in enumerate(('```\n' + SAY + 'Ann Example\n```', '  ' + SAY.lower() + 'ann example \n', SAY.replace(' and ', '\nand ') + 'Áñń Ëxample-O’Neil Jr.')):
            self.w.pr(20 + i, (2000 + i, f'p{i}'), [by((2000 + i, f'p{i}'))])
            self.w.says(20 + i, (2000 + i, f'p{i}'), body)
        self.run_()
        self.assertEqual([self.state(20 + i) for i in range(3)], ['success'] * 3)

    def test_ours_pass_without_a_word(self):
        claude = stranger('noreply@anthropic.com', 'Claude')
        self.w.pr(1, OWNER, [by(OWNER), claude], [stranger('lm@localhost')])
        self.w.pr(2, MANAGER, [by(MANAGER)], [stranger('lm@localhost'), claude])
        self.w.pr(3, DEPENDABOT, [by(DEPENDABOT)])
        self.w.pr(4, SELF, [by(SELF)])
        self.run_()
        for n in (1, 2, 3, 4):
            self.assertEqual((self.state(n), self.bot(n)), ('success', []))

    def test_a_tool_named_as_co_author_needs_no_signature(self):
        tools = self.c['tools']
        self.assertIn('noreply@openai.com', tools)
        for i, mail in enumerate(tools):
            self.w.pr(30 + i, OWNER, [by(OWNER), stranger(mail, 'a tool')])
        self.run_()
        for i in range(len(tools)):
            self.assertEqual((self.state(30 + i), self.bot(30 + i)), ('success', []))

    def test_an_address_written_into_a_commit_proves_nothing(self):
        self.w.pr(20, ANN, [by(OWNER)], [by(DEPENDABOT)], [stranger('noreply@anthropic.com')])
        self.run_()
        self.assertEqual(self.state(20), 'pending')
        self.assertIn('[ann](https://github.com/ann) has not signed yet', self.bot(20)[0])

    def test_a_login_another_account_took_over_is_not_ours(self):
        self.w.pr(20, (77, OWNER[1]), [by((77, OWNER[1]))])
        self.run_()
        self.assertEqual(self.state(20), 'pending')

    def test_our_machines_address_counts_only_in_ours(self):
        self.w.pr(20, ANN, [stranger('lm@localhost', '@qqzz <img src=x>')])
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.run_()
        self.assertEqual(self.state(20), 'pending')
        self.assertIn('belongs to no GitHub account', self.bot(20)[0])
        self.assertNotIn('qqzz', self.bot(20)[0])                # a name in a commit is a stranger's text
        self.assertNotIn('lm@localhost', self.bot(20)[0] + self.log)

    def test_everyone_who_wrote_a_part_is_asked(self):
        self.w.pr(20, ANN, [by(ANN), by(BEN)], [by(CY)])
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.w.says(20, CY, SAY + 'Cy Example')
        self.run_()
        self.assertEqual(self.state(20), 'pending')
        self.assertIn('/ben)', self.bot(20)[0])
        self.assertNotIn('/ann)', self.bot(20)[0])
        self.w.says(20, BEN, SAY + 'Ben Example')
        self.run_()
        self.assertEqual(self.state(20), 'success')

    def test_an_app_we_do_not_know_waits_for_a_maintainer(self):
        self.w.pr(20, (5, 'some-agent[bot]'), [by((5, 'some-agent[bot]'))])
        self.run_()
        self.assertEqual(self.state(20), 'pending')
        self.assertIn('an app cannot sign', self.bot(20)[0])

    def test_company_list_with_its_dates(self):
        (self.kept / 'companies').mkdir()
        people = [{'github_login': 'ann', 'github_id': 1001, 'from': '2026-01-01', 'until': None},
                  {'github_login': 'ben', 'github_id': 1002, 'from': '2026-01-01', 'until': '2026-02-01'},
                  {'github_login': 'cy', 'github_id': 1003, 'from': '2999-01-01', 'until': None}]
        (self.kept / 'companies' / 'example.json').write_text(json.dumps({'version': '1.0', 'people': people}))
        for i, who in enumerate((ANN, BEN, CY)):
            self.w.pr(20 + i, who, [by(who)])
        self.run_()
        self.assertEqual([self.state(20 + i) for i in range(3)], ['success', 'pending', 'pending'])

    def test_the_signing_issue(self):
        self.c['signing_issue'] = 5
        self.config.write_text(json.dumps(self.c))
        self.w.says(5, ANN, SAY + 'Ann Example')
        self.run_()
        self.assertEqual(self.files(), ['1001-1.0.json'])

    def test_a_signature_far_down_the_page(self):
        self.w.pr(20, ANN, [by(ANN)])
        for i in range(130):
            self.w.says(20, BEN, f'remark {i}')
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.run_()
        self.assertEqual(self.state(20), 'success')

    def test_long_pull_requests(self):
        self.w.pr(20, OWNER, *[[by(OWNER)]] * 150, [by(BEN)])
        self.w.pr(21, OWNER, *[[by(OWNER)]] * 260)
        self.run_()
        self.assertIn('/ben)', self.bot(20)[0])
        self.assertIn('too long', self.bot(21)[0])

    def test_one_that_cannot_be_read_does_not_hide_the_others(self):
        self.w.pr(20, ANN, [by(ANN)])
        self.w.pr(21, OWNER, [by(OWNER)])
        self.w.broken.add(20)
        self.assertEqual(self.run_(), [0, 1])                   # the run ends red
        self.assertNotIn(f'{20:040x}', self.w.statuses)         # nothing is said that is not known
        self.assertEqual(self.state(21), 'success')

    def test_the_check_never_signs_for_itself_or_for_an_app(self):
        self.c['signing_issue'] = 5                              # where whoever comments may sign
        self.config.write_text(json.dumps(self.c))
        self.w.pr(20, ANN, [by(ANN)], [by((5, 'some-agent[bot]'))])
        self.run_()
        for who in (SELF, (5, 'some-agent[bot]')):
            for number in (5, 20):
                self.w.says(number, who, SAY + 'Ann Example')
        self.run_()
        self.assertEqual((self.state(20), self.files()), ('pending', []))

    def test_only_its_own_comment_is_ever_changed(self):
        self.w.pr(20, ANN, [by(ANN)])
        for who in (BEN, MANAGER, (41898282, 'github-actions[bot]')):
            self.w.says(20, who, '<!-- siglake-cla -->\nnot ours')
        self.run_()
        self.assertEqual(len(self.bot(20)), 1)
        self.w.says(20, ANN, SAY + 'Ann Example')
        self.run_()
        self.assertEqual(len(self.bot(20)), 1)
        self.assertIn('Everyone in this pull request is covered', self.bot(20)[0])
        self.assertEqual([m['body'] for m in self.w.comments[20]].count('<!-- siglake-cla -->\nnot ours'), 3)

    def test_a_status_someone_else_set_is_answered_with_ours(self):
        self.w.pr(20, OWNER, [by(OWNER)])
        said = 'Everyone in this pull request is covered'
        self.w.states(f'{20:040x}', BEN, {'context': 'cla/signed', 'state': 'success', 'description': said})
        for _ in range(2):
            self.run_()
            self.assertEqual([s['creator']['id'] for s in self.w.statuses[f'{20:040x}']], [SELF[0], BEN[0]])

    def test_it_writes_nothing_as_another_app_or_under_a_wrong_number(self):
        self.w.pr(20, ANN, [by(ANN)])
        self.w.says(20, ANN, SAY + 'Ann Example')
        os.environ['CLA_APP_SLUG'] = 'siglake-manager'
        self.assertEqual(self.run_(), [1, 1])
        self.assertIn('the token is that of the App siglake-manager', self.log)
        os.environ['CLA_APP_SLUG'] = 'our-cla'
        self.w.users[SELF[1]] = 5151
        self.assertEqual(self.run_(), [1, 1])
        self.assertIn('the number of our-cla[bot] is 5151', self.log)     # so the first run says what to write there
        self.assertEqual((self.w.writes, self.files()), ([], []))

    def test_a_changed_agreement_stops_the_check(self):
        self.w.pr(20, ANN, [by(ANN)])
        (self.dir / 'CLA.md').write_text('another agreement\n')
        self.assertEqual(self.run_(), [1, 1])
        self.assertEqual(self.w.writes, [])

    def test_a_new_version_asks_again_unless_the_old_is_accepted(self):
        (self.kept / 'signatures').mkdir()
        (self.kept / 'signatures' / '1001-1.0.json').write_text(json.dumps({'version': '1.0', 'github_id': 1001}))
        self.w.pr(20, ANN, [by(ANN)])
        for accepted, state in ((['1.1', '1.0'], 'success'), (['1.1'], 'pending')):
            self.c['individual'].update(version='1.1', accepted=accepted)
            self.config.write_text(json.dumps(self.c))
            self.run_()
            self.assertEqual(self.state(20), state)

    def test_as_delivered_it_refuses_to_run(self):
        shutil.copy(HERE / 'config.json', self.config)
        if re.search(r'\[[A-Z][A-Z0-9 ]+\]', self.config.read_text()):
            self.assertEqual(self.run_('report'), [1])
            self.assertIn('still has to be filled in', self.log)


if __name__ == '__main__':
    unittest.main()
