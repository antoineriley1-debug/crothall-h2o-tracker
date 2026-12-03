#!/usr/bin/env python3
# CROTHALL H2O TRACKER - the whole backend in one file.
# Needs only Python 3 (already on the server). No other software to install.
# It keeps the database, the sign-ins, the missed-shift alarms, the alert
# emails and the nightly backups, and it hands the web page to the browser.

import hashlib, json, os, py_compile, re, secrets, sqlite3, sys, threading, time, uuid
import urllib.error, urllib.request
from datetime import datetime, timedelta, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from zoneinfo import ZoneInfo

VERSION = '1.0'
APP = 'Crothall H2O Tracker'
BASE = os.path.dirname(os.path.abspath(__file__))
DATA = os.environ.get('WC_DATA', os.path.join(BASE, 'data'))
PORT = int(os.environ.get('WC_PORT', '8000'))
SETUP_CODE = os.environ.get('WC_SETUP_CODE', '')
REPO = os.environ.get('WC_REPO', '')
RESEND_URL = os.environ.get('WC_RESEND_URL', 'https://api.resend.com/emails')
TZ = ZoneInfo('America/New_York')
SHIFTS = {'Day': 6, 'Evening': 14, 'Night': 22}   # hour each 8-hour shift starts, Eastern
FILES = ['server.py', 'index.html', 'sw.js']
ROLES = ['pending', 'mechanic', 'lead', 'master']

os.makedirs(os.path.join(DATA, 'backups'), exist_ok=True)
DB_PATH = os.path.join(DATA, 'tracker.db')
LOCK = threading.RLock()
CONN = sqlite3.connect(DB_PATH, check_same_thread=False)
CONN.row_factory = sqlite3.Row


class Err(Exception):
    def __init__(self, message, code='error'):
        super().__init__(message)
        self.message, self.code = message, code


def q(sql, args=()):
    with LOCK:
        rows = [dict(r) for r in CONN.execute(sql, args).fetchall()]
        CONN.commit()
        return rows


def x(sql, args=()):
    with LOCK:
        n = CONN.execute(sql, args).rowcount
        CONN.commit()
        return n


def iso(dt=None):
    dt = (dt or datetime.now(timezone.utc)).astimezone(timezone.utc)
    return dt.strftime('%Y-%m-%dT%H:%M:%S.') + '%03dZ' % (dt.microsecond // 1000)


def cfg(k, default=None):
    r = q('select v from config where k=?', (k,))
    return r[0]['v'] if r and r[0]['v'] not in (None, '') else default


def set_cfg(k, v):
    x('insert into config (k, v) values (?, ?) on conflict(k) do update set v=excluded.v', (k, v))


# ---------------------------------------------------------------- database
N = lambda k, label, unit, **o: dict({'k': k, 'label': label, 'unit': unit, 'type': 'num'}, **o)
TXT = lambda k, label: {'k': k, 'label': label, 'unit': '', 'type': 'text'}
COND = [N('ph', 'pH', '', lo=8.3, hi=9.2, chem='1820'), N('cond', 'Conductivity', 'µS/cm', lt=40),
        N('hard', 'Hardness', 'ppm', lt=1), N('total', 'Analyzer total /1000', '')]
BOILER = [N('cond', 'Conductivity', 'µS/cm', lo=3500, hi=5000), N('trasar', 'TRASAR', 'ppm', lo=300, hi=700, chem='22310'),
          N('ohalk', 'OH Alkalinity', 'ppm', lo=50, hi=300), N('sulfite', 'Sulfite', 'ppm', lo=30, hi=100, chem='1720')]
SEED_SITES = [('MWHC', 'MedStar Washington Hospital Center'), ('MGUH', 'MedStar Georgetown University Hospital'),
              ('MNRH', 'MedStar National Rehabilitation Hospital'), ('MUMH', 'MedStar Union Memorial Hospital'),
              ('MGSH', 'MedStar Good Samaritan Hospital'), ('MHH', 'MedStar Harbor Hospital'),
              ('MFSMC', 'MedStar Franklin Square Medical Center'), ('MMMC', 'MedStar Montgomery Medical Center'),
              ('MSMHC', 'MedStar Southern Maryland Hospital Center'), ('MSMH', "MedStar St. Mary's Hospital")]
SEED_MWHC = [('Softener', 'Softener', 10, [TXT('vessel', 'Vessel (Upper/Lower #)'), N('volume', 'Volume', 'gal'),
                                           N('hard', 'Hardness', 'ppm', lt=1), N('total', 'Analyzer total /1000', '')]),
             ('Feedwater', 'Feedwater', 20, [N('cond', 'Conductivity', 'µS/cm', lt=400), N('hard', 'Hardness', 'ppm', lt=1)])] + \
            [('Boiler %d' % b, 'Boiler', 29 + b, BOILER) for b in range(1, 7)] + \
            [('Main Condensate', 'Condensate', 40, COND), ('VA Condensate', 'Condensate', 50, COND),
             ('Childrens Condensate', 'Condensate', 60, COND)]
MWHC_NOTE = ('Flush the sample lines for 1-2 min. before grabbing an official sample. '
             'Rinse designated bottle with sample water 2-3 times before grabbing official sample.')


def init_db():
    with LOCK:
        CONN.executescript('''
        pragma journal_mode=wal;
        create table if not exists config (k text primary key, v text);
        create table if not exists sites (code text primary key, name text not null, note text, alert_emails text);
        create table if not exists users (id text primary key, email text unique not null, pw text not null,
          salt text not null, role text not null default 'pending', site text, created_at text);
        create table if not exists sessions (token text primary key, user_id text not null, created_at text not null);
        create table if not exists equipment (id text primary key, site text not null, name text not null,
          kind text not null, tests text not null default '[]', sort integer not null default 100,
          active integer not null default 1, created_by text, created_at text not null);
        create table if not exists logs (id text primary key, site text not null, log_date text not null,
          shift text not null, initials text not null, vals text not null default '{}', flags integer not null default 0,
          notes text, created_by text, created_at text not null, entry_secs integer, taken_at text,
          queued integer not null default 0);
        create index if not exists logs_site_date on logs (site, log_date desc);
        create table if not exists missed (site text not null, shift_date text not null, shift text not null,
          created_at text not null, primary key (site, shift_date, shift));
        create table if not exists checked (shift_date text not null, shift text not null, primary key (shift_date, shift));
        create table if not exists alerts (id integer primary key autoincrement, site text, kind text, subject text,
          recipients text, status text, created_at text not null);
        ''')
        CONN.commit()
    if not cfg('installed_at'):
        for code, name in SEED_SITES:
            x('insert or ignore into sites (code, name) values (?, ?)', (code, name))
        x('update sites set note=? where code=? and note is null', (MWHC_NOTE, 'MWHC'))
        for name, kind, sort, tests in SEED_MWHC:
            x('insert into equipment (id, site, name, kind, tests, sort, created_at) values (?,?,?,?,?,?,?)',
              (str(uuid.uuid4()), 'MWHC', name, kind, json.dumps(tests), sort, iso()))
        set_cfg('master_emails', 'Antoine.Riley@crothall.com')
        set_cfg('installed_at', iso())


# ---------------------------------------------------------------- sign-ins
def hash_pw(pw, salt):
    return hashlib.scrypt(pw.encode(), salt=bytes.fromhex(salt), n=2 ** 14, r=8, p=1).hex()


def clean_email(e):
    e = str(e or '').strip().lower()
    if not re.fullmatch(r'[^@\s]+@[^@\s]+\.[^@\s]+', e) or len(e) > 120:
        raise Err('Enter a full email address, like name@example.com.')
    return e


def check_pw(pw):
    if not isinstance(pw, str) or len(pw) < 8 or len(pw) > 200:
        raise Err('The password must be at least 8 characters.')
    return pw


def make_user(email, pw, role, site):
    email, pw = clean_email(email), check_pw(pw)
    if role not in ROLES:
        raise Err('Unknown role.')
    if site and not q('select 1 from sites where code=?', (site,)):
        raise Err('Unknown hospital.')
    if q('select 1 from users where email=?', (email,)):
        raise Err('That email already has a sign-in.')
    salt = secrets.token_hex(16)
    uid = str(uuid.uuid4())
    x('insert into users (id, email, pw, salt, role, site, created_at) values (?,?,?,?,?,?,?)',
      (uid, email, hash_pw(pw, salt), salt, role, site or None, iso()))
    return public_user(q('select * from users where id=?', (uid,))[0])


def public_user(u):
    return {'id': u['id'], 'email': u['email'], 'role': u['role'], 'site': u['site']}


def new_session(uid):
    tok = secrets.token_urlsafe(32)
    x('insert into sessions (token, user_id, created_at) values (?,?,?)',
      (hashlib.sha256(tok.encode()).hexdigest(), uid, iso()))
    return tok


def user_for(token):
    if not token:
        return None
    cutoff = iso(datetime.now(timezone.utc) - timedelta(days=30))
    r = q('select u.* from sessions s join users u on u.id = s.user_id where s.token=? and s.created_at>?',
          (hashlib.sha256(token.encode()).hexdigest(), cutoff))
    return r[0] if r else None


# ---------------------------------------------------------------- readings and limits
def is_out(t, v):
    if t.get('type') != 'num' or isinstance(v, bool) or not isinstance(v, (int, float)):
        return False
    if t.get('lt') is not None and not v < t['lt']:
        return True
    if t.get('lo') is not None and v < t['lo']:
        return True
    return t.get('hi') is not None and v > t['hi']


def limit_text(t):
    if t.get('lt') is not None:
        return 'less than %g' % t['lt']
    if t.get('lo') is not None and t.get('hi') is not None:
        return '%g to %g' % (t['lo'], t['hi'])
    return ('at least %g' % t['lo']) if t.get('lo') is not None else ('at most %g' % t['hi'])


def out_lines(site, vals):
    out = []
    for e in q('select id, name, tests from equipment where site=? order by sort', (site,)):
        got = vals.get(e['id']) or {}
        for t in json.loads(e['tests']):
            v = got.get(t['k'])
            if is_out(t, v):
                out.append((e['name'], t['label'], v, t.get('unit', ''), limit_text(t)))
    return out


def num(v):
    return v if isinstance(v, (int, float)) and not isinstance(v, bool) else None


def clean_tests(tests):
    if not isinstance(tests, list) or not tests or len(tests) > 30:
        raise Err('Add at least one test (30 at most).')
    out, seen = [], set()
    for t in tests:
        k, label = str(t.get('k', '')), str(t.get('label', '')).strip()
        if not re.fullmatch(r'[A-Za-z0-9_]{1,40}', k) or k in seen or not label:
            raise Err('Every test needs a name.')
        seen.add(k)
        c = {'k': k, 'label': label[:60], 'unit': str(t.get('unit', '')).strip()[:20],
             'type': 'text' if t.get('type') == 'text' else 'num'}
        if c['type'] == 'num':
            for lim in ('lt', 'lo', 'hi'):
                if num(t.get(lim)) is not None:
                    c[lim] = t[lim]
        if str(t.get('chem', '')).strip():
            c['chem'] = str(t['chem']).strip()[:20]
        out.append(c)
    return out


def clean_vals(vals):
    if not isinstance(vals, dict) or len(json.dumps(vals)) > 20000:
        raise Err('The readings could not be read.')
    out = {}
    for eid, d in vals.items():
        if not isinstance(d, dict):
            continue
        keep = {str(k)[:40]: (v if num(v) is not None else str(v)[:60]) for k, v in d.items() if v is not None and v != ''}
        if keep:
            out[str(eid)[:40]] = keep
    if not out:
        raise Err('Enter at least one reading before saving.')
    return out


def clean_log(row, full=True):
    out = {}
    if full or 'log_date' in row:
        if not re.fullmatch(r'\d{4}-\d{2}-\d{2}', str(row.get('log_date', ''))):
            raise Err('Pick a date.')
        out['log_date'] = row['log_date']
    if full or 'shift' in row:
        if row.get('shift') not in SHIFTS:
            raise Err('Pick a shift.')
        out['shift'] = row['shift']
    if full or 'initials' in row:
        ini = re.sub(r'[^A-Za-z0-9]', '', str(row.get('initials', ''))).upper()[:5]
        if not ini:
            raise Err('Enter your initials.')
        out['initials'] = ini
    if full or 'vals' in row:
        out['vals'] = clean_vals(row.get('vals'))
    if full or 'notes' in row:
        out['notes'] = (str(row['notes']).strip()[:2000] or None) if row.get('notes') else None
    return out


# ---------------------------------------------------------------- email alerts
def esc(s):
    return str('' if s is None else s).replace('&', '&amp;').replace('<', '&lt;').replace('>', '&gt;')


def send_email(site, kind, subject, html):
    """Sends through Resend to the master list plus that hospital's list. Never raises."""
    key, frm = cfg('resend_key'), cfg('from_email')
    if not key or not frm:
        return {'sent': False, 'status': 'Not sent. Save the Resend key and the Send from address first.'}
    extra = q('select alert_emails from sites where code=?', (site,))
    raw = (cfg('master_emails', '') or '') + ',' + ((extra[0]['alert_emails'] if extra else '') or '')
    rcpt = sorted({e.strip().lower() for e in raw.split(',') if '@' in e})
    if not rcpt:
        return {'sent': False, 'status': 'Not sent. There is nobody on the alert list.'}
    body = json.dumps({'from': frm, 'to': rcpt, 'subject': subject, 'html': html}).encode()
    req = urllib.request.Request(RESEND_URL, data=body, method='POST', headers={
        'Authorization': 'Bearer ' + key, 'Content-Type': 'application/json', 'User-Agent': 'crothall-h2o-tracker/' + VERSION})
    try:
        with urllib.request.urlopen(req, timeout=20) as r:
            ok, status = True, 'Accepted by Resend (status %d)' % r.status
    except urllib.error.HTTPError as e:
        ok, status = False, 'Refused by Resend (status %d): %s' % (e.code, e.read().decode('utf-8', 'replace')[:300])
    except Exception as e:
        ok, status = False, 'Could not reach Resend: %s' % e
    x('insert into alerts (site, kind, subject, recipients, status, created_at) values (?,?,?,?,?,?)',
      (site, kind, subject, ', '.join(rcpt), status, iso()))
    return {'sent': ok, 'status': status}


def email_later(*args):
    threading.Thread(target=send_email, args=args, daemon=True).start()


def site_name(code):
    r = q('select name from sites where code=?', (code,))
    return r[0]['name'] if r else code


def alert_out_of_range(log, lines):
    name, d = site_name(log['site']), log['log_date']
    when = '%s/%s/%s' % (d[5:7], d[8:10], d[2:4])
    items = ''.join('<li>%s, %s: <b>%g</b> %s (limit %s)</li>' % (esc(a), esc(b), v, esc(u), lim) for a, b, v, u, lim in lines)
    email_later(log['site'], 'out_of_range', 'OUT OF RANGE water chemistry: %s, %s shift %s' % (name, log['shift'], when),
                '<p><b>%s</b><br>%s shift, %s, entered by %s</p><ul>%s</ul><p><b>Corrective action noted:</b> %s</p>'
                % (esc(name), log['shift'], when, esc(log['initials']), items, esc(log.get('notes') or 'none')))


# ---------------------------------------------------------------- missed shifts
def check_missed(now=None):
    """30 minutes after a shift ends, record and email every hospital that has
    equipment set up and did not log a round during that shift."""
    now = now or datetime.now(TZ)
    installed = cfg('installed_at', iso())
    for back in (0, 1, 2):
        day = now.date() - timedelta(days=back)
        for shift, hour in SHIFTS.items():
            start = datetime(day.year, day.month, day.day, hour, tzinfo=TZ)
            end = start + timedelta(hours=8)
            if now < end + timedelta(minutes=30) or now > end + timedelta(hours=12):
                continue
            ws, sd = iso(start), day.isoformat()
            if ws < installed or not x('insert or ignore into checked (shift_date, shift) values (?, ?)', (sd, shift)):
                continue
            for s in q('select code, name from sites'):
                if not q('select 1 from equipment where site=? and active=1 and created_at<=? limit 1', (s['code'], ws)):
                    continue
                if q('select 1 from logs where site=? and shift=? and coalesce(taken_at, created_at)>=? limit 1',
                     (s['code'], shift, ws)):
                    continue
                if x('insert or ignore into missed (site, shift_date, shift, created_at) values (?,?,?,?)',
                     (s['code'], sd, shift, iso())):
                    when = '%s/%s/%s' % (sd[5:7], sd[8:10], sd[2:4])
                    send_email(s['code'], 'missed', 'MISSED water chemistry round: %s, %s shift %s' % (s['name'], shift, when),
                               '<p><b>%s</b> did not record a water chemistry round for the <b>%s</b> shift that started %s.</p>'
                               '<p>Readings are required once per shift.</p>' % (esc(s['name']), shift, when))


def backup():
    path = os.path.join(DATA, 'backups', 'tracker-%s.db' % datetime.now(TZ).strftime('%Y-%m-%d'))
    if os.path.exists(path):
        return
    with LOCK:
        dest = sqlite3.connect(path)
        CONN.backup(dest)
        dest.close()
    old = sorted(f for f in os.listdir(os.path.join(DATA, 'backups')) if f.endswith('.db'))[:-14]
    for f in old:
        os.remove(os.path.join(DATA, 'backups', f))


def ticker():
    while True:
        for job in (check_missed, backup):
            try:
                job()
            except Exception as e:
                print('background job failed:', job.__name__, e, flush=True)
        time.sleep(60)


# ---------------------------------------------------------------- who may see and change what
TABLES = {
    'wc_sites': ('sites', ['code', 'name', 'note', 'alert_emails']),
    'wc_profiles': ('users', ['id', 'email', 'role', 'site']),
    'wc_equipment': ('equipment', ['id', 'site', 'name', 'kind', 'tests', 'sort', 'active', 'created_by', 'created_at']),
    'wc_logs': ('logs', ['id', 'site', 'log_date', 'shift', 'initials', 'vals', 'flags', 'notes', 'created_by',
                         'created_at', 'entry_secs', 'taken_at', 'queued']),
    'wc_missed': ('missed', ['site', 'shift_date', 'shift', 'created_at']),
    'wc_alerts': ('alerts', ['id', 'site', 'kind', 'subject', 'recipients', 'status', 'created_at']),
}
JSON_COLS, BOOL_COLS = ('tests', 'vals'), ('active', 'queued')


def scope(u, name):
    """The rows this person may read. Each hospital sees only its own; master sees all."""
    role = u['role']
    if name == 'wc_profiles':
        return ('1=1', []) if role == 'master' else ('id=?', [u['id']])
    if role == 'master':
        return '1=1', []
    if name == 'wc_alerts' or role not in ('mechanic', 'lead') or not u['site']:
        return None
    if name == 'wc_sites':
        return '1=1', []
    return 'site=?', [u['site']]


def at_site(u, site, roles=('mechanic', 'lead')):
    return u['role'] == 'master' or (u['role'] in roles and u['site'] == site)


def shape(name, u, r):
    for c in JSON_COLS:
        if c in r:
            r[c] = json.loads(r[c])
    for c in BOOL_COLS:
        if c in r:
            r[c] = bool(r[c])
    if name == 'wc_sites' and u['role'] != 'master':
        r.pop('alert_emails', None)
    return r


def select(u, name, filters=(), order=(), limit=1000):
    table, cols = TABLES[name]
    sc = scope(u, name)
    if sc is None:
        return []
    where, args = [sc[0]], list(sc[1])
    for f in filters or ():
        c, op, v = f
        if c not in cols or op not in ('eq', 'gte') or isinstance(v, (dict, list)):
            raise Err('That request is not allowed.')
        where.append('%s %s ?' % (c, '=' if op == 'eq' else '>='))
        args.append(int(v) if isinstance(v, bool) else v)
    ords = []
    for o in order or ():
        if o[0] not in cols:
            raise Err('That request is not allowed.')
        ords.append('%s %s' % (o[0], 'asc' if o[1] else 'desc'))
    sql = 'select %s from %s where %s' % (', '.join(cols), table, ' and '.join(where))
    if ords:
        sql += ' order by ' + ', '.join(ords)
    sql += ' limit %d' % max(1, min(int(limit or 1000), 1000))
    return [shape(name, u, r) for r in q(sql, args)]


def by_id(u, name, rid):
    return select(u, name, [['id', 'eq', rid]])


def insert(u, name, row):
    if name == 'wc_logs':
        if not at_site(u, row.get('site')) or not q('select 1 from sites where code=?', (row.get('site'),)):
            raise Err('You do not have permission to log for this hospital.')
        c = clean_log(row)
        rid = str(row.get('id') or uuid.uuid4())
        if not re.fullmatch(r'[0-9a-fA-F-]{36}', rid):
            raise Err('That request is not allowed.')
        if q('select 1 from logs where id=?', (rid,)):
            raise Err('This round was already saved.', '23505')
        taken = row.get('taken_at') if re.fullmatch(r'\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z', str(row.get('taken_at'))) else None
        secs = row.get('entry_secs') if isinstance(row.get('entry_secs'), int) else None
        lines = out_lines(row['site'], c['vals'])
        x('insert into logs (id, site, log_date, shift, initials, vals, flags, notes, created_by, created_at, entry_secs, taken_at, queued) '
          'values (?,?,?,?,?,?,?,?,?,?,?,?,?)',
          (rid, row['site'], c['log_date'], c['shift'], c['initials'], json.dumps(c['vals']), len(lines), c['notes'],
           u['id'], iso(), secs, taken, 1 if row.get('queued') else 0))
        if row.get('queued') and taken:   # taken offline during the shift and sent later: not a missed shift
            d = datetime.strptime(c['log_date'], '%Y-%m-%d').date()
            x('delete from missed where site=? and shift=? and shift_date in (?, ?)',
              (row['site'], c['shift'], d.isoformat(), (d - timedelta(days=1)).isoformat()))
        if lines:
            alert_out_of_range(dict(c, site=row['site']), lines)
        return by_id(u, name, rid)
    if name == 'wc_equipment':
        if not at_site(u, row.get('site')) or not q('select 1 from sites where code=?', (row.get('site'),)):
            raise Err('You do not have permission to add equipment for this hospital.')
        nm = str(row.get('name', '')).strip()[:60]
        if not nm:
            raise Err('Give the equipment a name.')
        rid = str(uuid.uuid4())
        x('insert into equipment (id, site, name, kind, tests, sort, created_by, created_at) values (?,?,?,?,?,?,?,?)',
          (rid, row['site'], nm, str(row.get('kind', 'Other'))[:40], json.dumps(clean_tests(row.get('tests'))),
           int(row.get('sort') or 100), u['id'], iso()))
        return by_id(u, name, rid)
    raise Err('That request is not allowed.')


def update(u, name, filters, row):
    out = []
    if name == 'wc_logs':
        day_ago = iso(datetime.now(timezone.utc) - timedelta(hours=24))
        for r in select(u, name, filters):
            own = u['role'] == 'mechanic' and r['created_by'] == u['id'] and r['created_at'] > day_ago
            if not (at_site(u, r['site'], ('lead',)) or (own and u['site'] == r['site'])):
                continue
            c = clean_log(row, full=False)
            if 'vals' in c:
                c['flags'] = len(out_lines(r['site'], c['vals']))
                c['vals'] = json.dumps(c['vals'])
            if c:
                x('update logs set %s where id=?' % ', '.join(k + '=?' for k in c), list(c.values()) + [r['id']])
            out += by_id(u, name, r['id'])
    elif name == 'wc_equipment':
        for r in select(u, name, filters):
            if not at_site(u, r['site'], ('lead',)):
                continue
            c = {}
            if 'name' in row and str(row['name']).strip():
                c['name'] = str(row['name']).strip()[:60]
            if 'kind' in row:
                c['kind'] = str(row['kind'])[:40]
            if 'tests' in row:
                c['tests'] = json.dumps(clean_tests(row['tests']))
            if 'active' in row:
                c['active'] = 1 if row['active'] else 0
            if c:
                x('update equipment set %s where id=?' % ', '.join(k + '=?' for k in c), list(c.values()) + [r['id']])
            out += by_id(u, name, r['id'])
    elif name == 'wc_profiles' and u['role'] == 'master':
        for r in select(u, name, filters):
            c = {}
            if 'role' in row and row['role'] in ROLES and r['id'] != u['id']:
                c['role'] = row['role']
            if 'site' in row and (not row['site'] or q('select 1 from sites where code=?', (row['site'],))):
                c['site'] = row['site'] or None
            if c:
                x('update users set %s where id=?' % ', '.join(k + '=?' for k in c), list(c.values()) + [r['id']])
            out += by_id(u, name, r['id'])
    elif name == 'wc_sites' and u['role'] == 'master':
        for r in select(u, name, filters):
            if 'alert_emails' in row:
                x('update sites set alert_emails=? where code=?', ((str(row['alert_emails']).strip()[:500] if row['alert_emails'] else None), r['code']))
            out += select(u, name, [['code', 'eq', r['code']]])
    return out


def delete(u, name, filters):
    if name != 'wc_logs' or u['role'] != 'master':
        return []
    rows = select(u, name, filters)
    for r in rows:
        x('delete from logs where id=?', (r['id'],))
    return rows


# ---------------------------------------------------------------- master-only actions
def self_update():
    """Pulls the three app files from the GitHub repository and restarts."""
    if not re.fullmatch(r'[\w.-]+/[\w.-]+', REPO):
        raise Err('No GitHub repository is set on this server.')
    got = {}
    for f in FILES:
        url = 'https://raw.githubusercontent.com/%s/main/%s?t=%d' % (REPO, f, time.time())
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers={'User-Agent': 'crothall-h2o-tracker'}), timeout=30) as r:
                got[f] = r.read()
        except Exception as e:
            raise Err('Could not download %s from GitHub (%s). Nothing was changed.' % (f, e))
    if b'CROTHALL H2O TRACKER' not in got['server.py'] or b'</html>' not in got['index.html']:
        raise Err('The files on GitHub do not look complete. Nothing was changed.')
    test = os.path.join(DATA, 'server_check.py')
    with open(test, 'wb') as fh:
        fh.write(got['server.py'])
    try:
        py_compile.compile(test, doraise=True)
    except Exception as e:
        raise Err('server.py on GitHub has an error, so nothing was changed: %s' % str(e)[:300])
    m = re.search(rb"VERSION = '([^']+)'", got['server.py'])
    for f in FILES:
        with open(os.path.join(BASE, f + '.new'), 'wb') as fh:
            fh.write(got[f])
        os.replace(os.path.join(BASE, f + '.new'), os.path.join(BASE, f))
    threading.Timer(1.0, lambda: os._exit(0)).start()   # the server restarts itself with the new files
    return {'version': m.group(1).decode() if m else '?'}


def rpc(u, fn, a):
    if u['role'] != 'master':
        raise Err('Master only.')
    if fn == 'wc_get_config':
        return {'has_key': bool(cfg('resend_key')), 'from_email': cfg('from_email'), 'master_emails': cfg('master_emails'),
                'version': VERSION, 'repo': REPO}
    if fn == 'wc_save_config':
        if str(a.get('p_key') or '').strip():
            set_cfg('resend_key', a['p_key'].strip())
        set_cfg('from_email', str(a.get('p_from') or '').strip())
        set_cfg('master_emails', str(a.get('p_master') or '').strip())
        return True
    if fn == 'wc_test_email':
        return send_email(a.get('p_site'), 'test', 'TEST alert from ' + APP,
                          '<p>This is a test. If you received it, alerts are working for this hospital.</p>')
    if fn == 'wc_create_user':
        return make_user(a.get('p_email'), a.get('p_password'), a.get('p_role') or 'mechanic', a.get('p_site'))
    if fn == 'wc_set_password':
        salt = secrets.token_hex(16)
        if not x('update users set pw=?, salt=? where id=?', (hash_pw(check_pw(a.get('p_password')), salt), salt, a.get('p_id'))):
            raise Err('That sign-in was not found.')
        if a.get('p_id') != u['id']:
            x('delete from sessions where user_id=?', (a.get('p_id'),))
        return True
    if fn == 'wc_update':
        return self_update()
    raise Err('That request is not allowed.')


# ---------------------------------------------------------------- web server
FAILS = {}


class H(BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, *a):
        pass

    def send(self, code, body, ctype='application/json', extra=None):
        if not isinstance(body, bytes):
            body = json.dumps(body).encode()
        self.send_response(code)
        self.send_header('Content-Type', ctype)
        self.send_header('Content-Length', str(len(body)))
        self.send_header('Cache-Control', 'no-store')
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def user(self):
        a = self.headers.get('Authorization', '')
        return user_for(a[7:]) if a.startswith('Bearer ') else None

    def do_GET(self):
        path = self.path.split('?')[0]
        try:
            if path in ('/', '/index.html', '/sw.js'):
                f = 'sw.js' if path == '/sw.js' else 'index.html'
                with open(os.path.join(BASE, f), 'rb') as fh:
                    return self.send(200, fh.read(), 'application/javascript' if f == 'sw.js' else 'text/html; charset=utf-8')
            if path == '/api/state':
                u = self.user()
                return self.send(200, {'data': {'setup_needed': not q('select 1 from users limit 1'),
                                                'user': public_user(u) if u else None, 'version': VERSION}, 'error': None})
            if path == '/api/backup':
                u = self.user()
                if not u or u['role'] != 'master':
                    return self.send(403, {'data': None, 'error': {'message': 'Master only.'}})
                tmp = os.path.join(DATA, 'download.db')
                with LOCK:
                    if os.path.exists(tmp):
                        os.remove(tmp)
                    dest = sqlite3.connect(tmp)
                    CONN.backup(dest)
                    dest.close()
                    with open(tmp, 'rb') as fh:
                        blob = fh.read()
                return self.send(200, blob, 'application/octet-stream')
            self.send(404, {'data': None, 'error': {'message': 'Not found.'}})
        except Exception as e:
            self.send(500, {'data': None, 'error': {'message': 'Server problem: %s' % e}})

    def do_POST(self):
        try:
            n = int(self.headers.get('Content-Length') or 0)
            if n > 1000000:
                raise Err('That is too much data.')
            b = json.loads(self.rfile.read(n) or b'{}')
            self.send(200, {'data': self.route(self.path.split('?')[0], b), 'error': None})
        except Err as e:
            self.send(200, {'data': None, 'error': {'message': e.message, 'code': e.code}})
        except Exception as e:
            self.send(200, {'data': None, 'error': {'message': 'Server problem: %s' % e}})

    def route(self, path, b):
        if path == '/api/setup':
            if q('select 1 from users limit 1'):
                raise Err('Setup was already done. Sign in instead.')
            if not SETUP_CODE or not secrets.compare_digest(str(b.get('code', '')).strip(), SETUP_CODE):
                time.sleep(1)
                raise Err('That setup code is not right.')
            u = make_user(b.get('email'), b.get('password'), 'master', None)
            return {'token': new_session(u['id']), 'user': u}
        if path == '/api/login':
            email = str(b.get('email', '')).strip().lower()
            bad = FAILS.get(email, [0, 0])
            if bad[0] >= 8 and time.time() - bad[1] < 600:
                raise Err('Too many wrong passwords. Wait 10 minutes and try again.')
            r = q('select * from users where email=?', (email,))
            if not r or not secrets.compare_digest(hash_pw(str(b.get('password', '')), r[0]['salt']), r[0]['pw']):
                FAILS[email] = [bad[0] + 1 if time.time() - bad[1] < 600 else 1, time.time()]
                time.sleep(1)
                raise Err('Wrong email or password.')
            FAILS.pop(email, None)
            return {'token': new_session(r[0]['id']), 'user': public_user(r[0])}
        u = self.user()
        if not u:
            raise Err('Your sign-in has expired. Sign in again.', 'auth')
        if path == '/api/logout':
            x('delete from sessions where token=?', (hashlib.sha256(self.headers['Authorization'][7:].encode()).hexdigest(),))
            return True
        if path == '/api/rpc':
            return rpc(u, b.get('fn'), b.get('args') or {})
        if path == '/api/q':
            name, op = b.get('table'), b.get('op')
            if name not in TABLES:
                raise Err('That request is not allowed.')
            if op == 'select':
                rows = select(u, name, b.get('filters'), b.get('order'), b.get('limit'))
            elif op == 'insert':
                rows = insert(u, name, b.get('row') or {})
            elif op == 'update':
                rows = update(u, name, b.get('filters'), b.get('row') or {})
            elif op == 'delete':
                rows = delete(u, name, b.get('filters'))
            else:
                raise Err('That request is not allowed.')
            return (rows[0] if rows else None) if b.get('single') else rows
        raise Err('Not found.')


if __name__ == '__main__':
    init_db()
    threading.Thread(target=ticker, daemon=True).start()
    print('%s %s listening on port %d' % (APP, VERSION, PORT), flush=True)
    ThreadingHTTPServer(('127.0.0.1', PORT), H).serve_forever()
