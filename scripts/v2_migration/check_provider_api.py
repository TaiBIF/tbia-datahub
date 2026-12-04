"""
夥伴單位資料提供 API（provider API v2）檢查。只讀，只用 requests，不需要 datahub DB，可在本機執行。
規格依 provider.html（夥伴單位資料提供 API 規格），以交接文件的決定為準：
  - taxonRank 控制詞彙為 TaiCOL ranks 表 en-us 57 個（D26，同 /api/doc 與 provider.html）
  - 多值分隔只檢查網頁 /api/doc（v2）有註明以 | 分隔的欄位（8.0b）：associatedMedia、mediaLicense、
    dataset 的 datasetTaxonGroup、resourceContacts；其他欄位（recordedBy、partner 等來源原始值）不檢查
每項印 PASS / FAIL / WARN / SKIP / INFO，編號對應交接文件「provider API 測試清單」。

用法：
  python scripts/v2_migration/check_provider_api.py --name hast --base https://hast.biodiv.tw/tbia/v2
  python scripts/v2_migration/check_provider_api.py --name taibif --base <TaiBIF v2 根網址> [--token xxx]

選項：
  --pages N       Occurrence 抽樣頁數（預設 5，limit=1000 時約 5,000 筆）
  --full          走完全部分頁，核對總筆數 = meta.total、無重複 ID（資料量大時很久）
  --sleep S       每次請求間隔秒數（預設 1）
  --out DIR       報告輸出目錄（預設 ./provider_check_reports）：<name>_<日期>.md（可回報給單位）與 .json（值分布）
"""
import argparse
import datetime as dt
import json
import os
import re
import sys
import time
import traceback
from collections import Counter, defaultdict
from urllib.parse import urlencode, urlparse, parse_qs

import requests

# ---------------------------------------------------------------------------
# 規格（provider.html）
# ---------------------------------------------------------------------------
S, I, N, B = 'string', 'integer', 'number', 'boolean'
TAXON_COLS = ['kingdom', 'phylum', 'class', 'order', 'family', 'genus']

OCC_FIELDS = [  # (欄位, 型別, 必要性)
    ('occurrenceID', S, 'M'), ('catalogNumber', S, 'O'), ('eventID', S, 'O'), ('created', S, 'O'),
    ('modified', S, 'M'), ('selfProduced', B, 'M'), ('license', S, 'M'), ('basisOfRecord', S, 'O'),
    ('recordNumber', S, 'O'), ('recordedBy', S, 'O'), ('samplingProtocol', S, 'O'), ('partner', S, 'O'),
    ('identifiedBy', S, 'O'), ('datasetName', S, 'M'), ('datasetID', S, 'M'),
    ('resourceCitationIdentifier', S, 'O'), ('resourceContacts', S, 'O'), ('associatedMedia', S, 'O'),
    ('mediaLicense', S, 'C'), ('individualCount', I, 'O'), ('organismQuantity', N, 'O'),
    ('organismQuantityType', S, 'C'), ('references', S, 'O'), ('typeStatus', S, 'O'),
    ('preparations', S, 'O'), ('institutionCode', S, 'O'), ('institutionID', S, 'O'),
    ('collectionCode', S, 'O'), ('collectionID', S, 'O'), ('locality', S, 'O'),
    ('verbatimLongitude', S, 'O'), ('verbatimLatitude', S, 'O'), ('verbatimCoordinateSystem', S, 'O'),
    ('verbatimSRS', S, 'O'), ('geodeticDatum', S, 'O'), ('coordinateUncertaintyInMeters', N, 'O'),
    ('dataGeneralizations', S, 'O'), ('decimalLatitude', N, 'O'), ('decimalLongitude', N, 'O'),
    ('countryCode', S, 'O'), ('county', S, 'O'), ('countyCode', S, 'O'), ('municipality', S, 'O'),
    ('verbatimEventDate', S, 'O'), ('year', I, 'C'), ('month', I, 'O'), ('day', I, 'O'),
    ('eventTime', S, 'O'), ('verbatimIdentification', S, 'C'), ('verbatimScientificName', S, 'O'),
    ('verbatimVernacularName', S, 'O'), ('taxonID', S, 'O'), ('scientificName', S, 'M'),
    ('scientificNameAuthorship', S, 'O'), ('vernacularName', S, 'O'), ('scientificNameID', S, 'O'),
    ('nameAccordingTo', S, 'O'), ('taxonRank', S, 'M'), ('taxonGroup', S, 'O'), ('sensitiveCategory', S, 'O'),
] + [(f, S, 'O') for c in TAXON_COLS for f in (c, c + 'Chinese')]

DS_FIELDS = [
    ('datasetName', S, 'M'), ('datasetID', S, 'M'), ('gbifDatasetID', S, 'O'), ('resourceContacts', S, 'O'),
    ('occurrenceCount', I, 'O'), ('datasetDateStart', S, 'O'), ('datasetDateEnd', S, 'O'),
    ('resourceCitationIdentifier', S, 'O'), ('datasetPublisher', S, 'O'), ('datasetLicense', S, 'O'),
    ('datasetTaxonGroup', S, 'O'), ('created', S, 'O'), ('modified', S, 'O'),
]

LICENSES = {'CC0', 'CC-BY', 'CC-BY-NC', '政府資料開放授權條款'}
VOCAB = {
    'license': LICENSES,
    'basisOfRecord': {'PreservedSpecimen', 'FossilSpecimen', 'LivingSpecimen', 'MaterialSample', 'Event',
                      'HumanObservation', 'MachineObservation', 'Taxon', 'Occurrence', 'MaterialCitation',
                      'MaterialEntity'},
    'verbatimCoordinateSystem': {'DecimalDegrees', 'DegreesDecimalMinutes', 'DegreesMinutesSeconds', 'TM2'},
    'verbatimSRS': {'EPSG:4326', 'EPSG:3824', 'EPSG:3825', 'EPSG:3826', 'EPSG:3827', 'EPSG:3828', 'EPSG:4236'},
    'geodeticDatum': {'EPSG:4326'},
    'county': {'臺北市', '臺中市', '基隆市', '臺南市', '高雄市', '新北市', '宜蘭縣', '桃園市', '嘉義市', '新竹縣',
               '苗栗縣', '南投縣', '彰化縣', '新竹市', '雲林縣', '嘉義縣', '屏東縣', '花蓮縣', '臺東縣', '金門縣',
               '澎湖縣', '連江縣'},
    'sensitiveCategory': {'輕度', '重度', '縣市', '坐標不開放', '物種不開放', '無'},
}
# 多值欄位：每段各自對照詞彙
MULTI_VOCAB = {
    'mediaLicense': LICENSES,
    'typeStatus': {'HOLOTYPE', 'PARATYPE', 'ISOTYPE', 'ALLOTYPE', 'SYNTYPE', 'LECTOTYPE', 'PARALECTOTYPE',
                   'NEOTYPE', 'TOPOTYPE'},
}
DS_VOCAB = {'datasetLicense': LICENSES}
# TaiCOL ranks 表的 en-us 57 個（同 portal data/search_params.py 的 TAICOL_RANKS、/api/doc 與 provider.html，D26）
RANKS_PROVIDER = {'Species', 'Subspecies', 'Nothosubspecies', 'Variety', 'Subvariety', 'Nothovariety',
                  'Form', 'Subform', 'Special Form', 'Race', 'Stirp', 'Morph', 'Aberration', 'Lusus',
                  'Hybrid Formula', 'Group', 'Cultivar', 'Genus', 'Subgenus', 'Section', 'Subsection',
                  'Family', 'Subfamily', 'Tribe', 'Subtribe', 'Order', 'Suborder', 'Infraorder',
                  'Superfamily', 'Epifamily', 'Class', 'Subclass', 'Infraclass', 'Superorder', 'Phylum',
                  'Subphylum', 'Infraphylum', 'Microphylum', 'Parvphylum', 'Megaclass', 'Superclass',
                  'Grandclass', 'Mirclass', 'Division', 'Subdivision', 'Infradivision', 'Parvdivision',
                  'Superphylum', 'Kingdom', 'Subkingdom', 'Infrakingdom', 'Superdivision', 'Domain',
                  'Superkingdom', 'Realm', 'Subrealm', 'Unranked'}

# 只檢查 /api/doc（v2）註明以 | 分隔的欄位（8.0b）
MULTI_FIELDS = ['associatedMedia', 'mediaLicense']
DS_MULTI_FIELDS = ['resourceContacts', 'datasetTaxonGroup']
URL_FIELDS = ['references', 'resourceCitationIdentifier']

MISSING_TOKENS = {'', 'na', 'n/a', 'nan', 'null', 'none', '-99999', '-9999999', '-', '無資料'}
RE_DATETIME = re.compile(r'^\d{8} \d{6}$')
RE_HHMM = re.compile(r'^([01]\d|2[0-3])[0-5]\d$')
RE_TAXONID = re.compile(r'^t\d{7}$')
RE_BAD_SEP = re.compile(r'[;；、]|, ')

MAX_EXAMPLES = 5

# ---------------------------------------------------------------------------
# 結果紀錄
# ---------------------------------------------------------------------------
RESULTS = []  # (編號, 狀態, 訊息, 範例)


def report(no, status, msg='', examples=None):
    RESULTS.append((no, status, msg, examples or []))
    print(f'[{status}] {no} {msg}', flush=True)
    for e in (examples or [])[:MAX_EXAMPLES]:
        print(f'        例：{e}', flush=True)


def ok(no, cond, msg_pass, msg_fail, examples=None, level='FAIL'):
    report(no, 'PASS' if cond else level, msg_pass if cond else msg_fail, None if cond else examples)


def run(no, fn, *args):
    try:
        fn(*args)
    except Exception as e:
        report(no, 'FAIL', f'例外：{type(e).__name__}: {e}')
        traceback.print_exc()


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------
class Client:
    def __init__(self, token=None, sleep=1.0, timeout=120, retries=3):
        self.s = requests.Session()
        self.s.headers['Accept'] = 'application/json'
        if token:
            self.s.headers['Authorization'] = f'Bearer {token}'
        self.sleep, self.timeout, self.retries = sleep, timeout, retries
        self.n_requests = 0
        self.n_retries = 0
        self.elapsed = []

    def get(self, url, params=None, auth=True):
        """回傳 Response（不 raise 4xx）。連線錯誤、逾時、429 / 5xx 重試；仍失敗就回最後一次結果或 raise。"""
        headers = None if auth else {'Authorization': None}
        last_exc, r = None, None
        for attempt in range(1, self.retries + 1):
            time.sleep(self.sleep)
            t0 = time.time()
            try:
                self.n_requests += 1
                r = self.s.get(url, params=params, timeout=self.timeout, headers=headers)
                self.elapsed.append(time.time() - t0)
                if r.status_code == 429 or r.status_code >= 500:
                    raise requests.HTTPError(f'HTTP {r.status_code}')
                return r
            except (requests.ConnectionError, requests.Timeout, requests.HTTPError) as e:
                last_exc = e
                if attempt < self.retries:
                    self.n_retries += 1
                    wait = 5 * attempt
                    print(f'        （第 {attempt}/{self.retries} 次失敗：{e}，{wait} 秒後重試）', flush=True)
                    time.sleep(wait)
        if r is not None:
            return r
        raise last_exc

    def get_json(self, url, params=None):
        """JSON 解析失敗時再試一次（排除傳輸中斷）；仍失敗就 raise BadJSON，附出錯位置前後的原文。"""
        for attempt in (1, 2):
            r = self.get(url, params)
            r.raise_for_status()
            try:
                j = json.loads(r.text, parse_constant=_reject_constant)
                return r, j
            except NaNFound:
                # NaN / Infinity：Python 內建 json 可解析（TBIA update 程式不受影響），但不是標準 JSON → 記 WARN 後照常使用
                NAN_PAGES.append(r.url)
                for m in re.finditer(r'"(\w+)":\s*(?:NaN|-?Infinity)\b', r.text):
                    NAN_FIELDS[m.group(1)] += 1
                return r, json.loads(r.text, parse_constant=lambda c: None)  # NaN 視為 null 繼續檢查
            except ValueError as e:
                if attempt == 2:
                    pos = getattr(e, 'pos', None)
                    bad = re.findall(r':\s*(?:NaN|-?Infinity)\b', r.text)
                    if pos is None:
                        m = re.search(r':\s*(?:NaN|-?Infinity)\b', r.text)
                        pos = m.start() if m else 0
                    extra = f'（本頁共 {len(bad):,} 處 NaN / Infinity）' if bad else ''
                    raise BadJSON(f'{e}{extra}；長度 {len(r.text):,} 字元；網址 {r.url}；出錯處：'
                                  f'{r.text[max(0, pos - 150):pos + 80]!r}') from None
                print(f'        （JSON 解析失敗：{e}，重抓一次）', flush=True)
                time.sleep(5)


class BadJSON(Exception):
    pass


class NaNFound(ValueError):
    pass


NAN_PAGES = []
NAN_FIELDS = Counter()


def _reject_constant(c):
    # Python json 預設接受 NaN / Infinity，但這不是標準 JSON（其他語言或 simplejson 會解析失敗）
    raise NaNFound(c)


def with_params(url, **params):
    u = urlparse(url)
    q = parse_qs(u.query)
    q.update({k: [str(v)] for k, v in params.items()})
    return u._replace(query=urlencode(q, doseq=True)).geturl()


# ---------------------------------------------------------------------------
# 欄位值檢查
# ---------------------------------------------------------------------------
def type_ok(v, t):
    if v is None:
        return True
    if t == S:
        return isinstance(v, str)
    if t == I:
        return isinstance(v, int) and not isinstance(v, bool)
    if t == N:
        return isinstance(v, (int, float)) and not isinstance(v, bool)
    if t == B:
        return isinstance(v, bool)
    return True


def empty(v):
    return v is None or (isinstance(v, str) and v.strip() == '')


def valid_datetime(v):
    if not isinstance(v, str) or not RE_DATETIME.match(v):
        return False
    try:
        dt.datetime.strptime(v, '%Y%m%d %H%M%S')
        return True
    except ValueError:
        return False


def rec_id(r):
    return r.get('occurrenceID') or r.get('datasetID')


class FieldStats:
    """累計抽樣資料的欄位問題，最後一次輸出。"""

    def __init__(self, spec):
        self.spec = spec
        self.names = [f for f, _, _ in spec]
        self.n = 0
        self.missing_key = Counter()
        self.extra_key = Counter()
        self.bad_type = defaultdict(list)
        self.m_empty = defaultdict(list)
        self.missing_token = defaultdict(Counter)
        self.non_null = Counter()
        self.values = defaultdict(Counter)  # 詞彙欄位的值分布

    def add(self, r):
        self.n += 1
        keys = set(r)
        for f in self.names:
            if f not in keys:
                self.missing_key[f] += 1
        for f in keys - set(self.names):
            self.extra_key[f] += 1
        for f, t, req in self.spec:
            v = r.get(f)
            if not type_ok(v, t):
                self.bad_type[f].append(f'{rec_id(r)}: {v!r}（{type(v).__name__}）')
            if req == 'M' and empty(v):
                self.m_empty[f].append(rec_id(r))
            if isinstance(v, str) and v.strip().lower() in MISSING_TOKENS:
                self.missing_token[f][v] += 1
            if not empty(v):
                self.non_null[f] += 1


# ---------------------------------------------------------------------------
# 抓取
# ---------------------------------------------------------------------------
def fetch_pages(cli, url, max_pages, limit, mode, no='P2'):
    """依分頁方式抓取，回傳 (pages[list[(url, json)]], 是否走到最後一頁)。"""
    pages, next_url, offset = [], with_params(url, limit=limit), 0
    while next_url and (max_pages is None or len(pages) < max_pages):
        try:
            _, j = cli.get_json(next_url)
        except BadJSON as e:
            report(f'{no}-JSON', 'FAIL', f'第 {len(pages) + 1} 頁回應不是合法 JSON，之後的分頁無法繼續：{e}')
            return pages, False
        pages.append((next_url, j))
        n = len(j.get('data') or [])
        if mode == 'cursor':
            next_url = (j.get('links') or {}).get('next') or None
        else:
            offset += limit
            next_url = with_params(url, limit=limit, offset=offset) if n >= limit else None
        if max_pages is None and len(pages) % 20 == 0:
            print(f'        …已抓 {len(pages)} 頁', flush=True)
    return pages, next_url is None


# ---------------------------------------------------------------------------
# 檢查
# ---------------------------------------------------------------------------
def check_contract(cli, base, res, no):
    """A：HTTP／回傳結構。res = occurrence / dataset"""
    url = f'{base}/{res}'
    r = cli.get(with_params(url, limit=5))
    ok(f'{no}-1', url.startswith('https://'), 'HTTPS', f'不是 HTTPS：{url}')
    ok(f'{no}-2', r.status_code == 200, 'HTTP 200', f'HTTP {r.status_code}：{r.text[:200]}')
    ct = r.headers.get('Content-Type', '')
    ok(f'{no}-3', 'application/json' in ct and 'utf-8' in ct.lower(),
       f'Content-Type：{ct}', f'Content-Type 應為 application/json; charset=utf-8，實際：{ct}', level='WARN')
    j = r.json()
    missing = []
    for k, sub in (('status', ('code', 'message')), ('meta', ('total', 'limit')), ('links', ('self', 'next'))):
        if not isinstance(j.get(k), dict):
            missing.append(k)
        else:
            missing += [f'{k}.{s}' for s in sub if s not in j[k]]
    if not isinstance(j.get('data'), list):
        missing.append('data（應為陣列）')
    ok(f'{no}-4', not missing, '回傳結構含 status / meta / links / data', f'缺少：{", ".join(missing)}')
    code = (j.get('status') or {}).get('code')
    ok(f'{no}-5', code == r.status_code, 'status.code 與 HTTP 狀態碼一致',
       f'status.code={code!r}，HTTP={r.status_code}')
    meta = j.get('meta') or {}
    ok(f'{no}-6', isinstance(meta.get('total'), int) and not isinstance(meta.get('total'), bool),
       f'meta.total={meta.get("total")}', f'meta.total 應為整數：{meta.get("total")!r}')
    ok(f'{no}-7', meta.get('limit') == 5 and len(j.get('data') or []) <= 5,
       f'limit=5 生效（回傳 {len(j.get("data") or [])} 筆）',
       f'limit=5 未生效：meta.limit={meta.get("limit")!r}、回傳 {len(j.get("data") or [])} 筆')

    # 查無資料（modified 選未來日期）
    r = cli.get(with_params(url, modified='20991231'))
    try:
        j = r.json()
    except ValueError:
        j = {}
    cond = (r.status_code == 200 and (j.get('status') or {}).get('code') == 200 and j.get('data') == []
            and (j.get('meta') or {}).get('total') == 0 and (j.get('links') or {}).get('next') in (None, ''))
    ok(f'{no}-8', cond, '查無資料：HTTP 200、data=[]、meta.total=0、links.next=null',
       f'查無資料時應回 200 / [] / total 0 / next null，實際 HTTP {r.status_code}：{r.text[:200]}')

    # 錯誤參數
    r = cli.get(with_params(url, modified='abc'))
    ok(f'{no}-9', r.status_code == 400, '無效參數（modified=abc）回 400',
       f'無效參數應回 400，實際 HTTP {r.status_code}', level='WARN')
    r = cli.get(f'{base}/{res}_not_exist')
    ok(f'{no}-10', r.status_code == 404, '不存在的路徑回 404', f'不存在的路徑應回 404，實際 HTTP {r.status_code}',
       level='WARN')
    if r.status_code == 404:
        try:
            code = r.json().get('status', {}).get('code')
            ok(f'{no}-10b', code == 404, '404 也回 JSON 且 status.code=404',
               f'404 回應的 status.code={code!r}', level='WARN')
        except ValueError:
            report(f'{no}-10b', 'WARN', '404 回應不是 JSON（規格建議錯誤也回標準結構）')


def detect_mode(cli, url, limit):
    _, j = cli.get_json(with_params(url, limit=limit))
    total = (j.get('meta') or {}).get('total') or 0
    nxt = (j.get('links') or {}).get('next')
    if nxt:
        return 'cursor', j
    if total > len(j.get('data') or []):
        return 'offset', j
    return 'single', j


def check_pagination(cli, base, res, no, limit, pages_n, full):
    """B：分頁。回傳抽樣到的全部紀錄。"""
    url = f'{base}/{res}'
    mode, first = detect_mode(cli, url, limit)
    total = first['meta'].get('total')
    report(f'{no}-1', 'INFO', f'分頁方式：{ {"cursor": "links.next 游標", "offset": "offset 位移", "single": "只有一頁"}[mode] }，'
                              f'meta.total={total:,}')
    if mode == 'single':
        return first.get('data') or []

    # 下一頁連結：絕對網址、保留查詢參數
    if mode == 'cursor':
        _, j = cli.get_json(with_params(url, limit=3, modified='20200101,20991231'))
        nxt = (j.get('links') or {}).get('next') or ''
        q = parse_qs(urlparse(nxt).query)
        bad = []
        if not nxt.startswith('https://'):
            bad.append('不是 https')
        if q.get('limit') != ['3'] or 'modified' not in q:
            bad.append('未保留 limit / modified')
        ok(f'{no}-2', not bad, 'links.next 為 https 絕對網址並保留 limit / modified',
           f'links.next {"、".join(bad)}：{nxt}')
    else:
        _, j2 = cli.get_json(with_params(url, limit=limit, offset=limit))
        a = [rec_id(r) for r in first.get('data') or []]
        b = [rec_id(r) for r in j2.get('data') or []]
        ok(f'{no}-2', a and b and not (set(a) & set(b)), 'offset=limit 的第二頁與第一頁不重疊',
           f'offset 第二頁與第一頁重疊 {len(set(a) & set(b))} 筆')

    # 排序穩定：同一請求兩次，ID 順序相同
    _, again = cli.get_json(with_params(url, limit=limit))
    a = [rec_id(r) for r in first.get('data') or []]
    b = [rec_id(r) for r in again.get('data') or []]
    ok(f'{no}-3', a == b, '同一請求重複兩次，回傳順序相同（排序穩定）', '同一請求兩次順序不同，分頁可能重複或遺漏')

    # 連續翻頁：不重複、筆數 = limit
    pages, reached_end = fetch_pages(cli, url, None if full else pages_n, limit, mode, no)
    recs, ids, dup, short, totals = [], Counter(), [], [], set()
    for i, (u, j) in enumerate(pages):
        d = j.get('data') or []
        totals.add((j.get('meta') or {}).get('total'))
        if len(d) < limit and i < len(pages) - 1:
            short.append(f'第 {i + 1} 頁 {len(d)} 筆：{u}')
        for r in d:
            key = (r.get('datasetName'), rec_id(r)) if res == 'occurrence' else rec_id(r)
            ids[key] += 1
        recs += d
    dup = [f'{k}（{v} 次）' for k, v in ids.items() if v > 1]
    ok(f'{no}-4', not dup, f'連續 {len(pages)} 頁、{len(recs):,} 筆無重複',
       f'翻頁出現重複 {len(dup)} 筆（{"datasetName＋occurrenceID" if res == "occurrence" else "datasetID"}）', dup)
    ok(f'{no}-5', not short, '中間頁筆數皆等於 limit', '中間頁筆數少於 limit（TBIA 會誤判為最後一頁）', short,
       level='FAIL' if mode == 'offset' else 'WARN')
    ok(f'{no}-6', len(totals) == 1, 'meta.total 翻頁間不變', f'meta.total 翻頁間改變：{sorted(totals, key=str)}',
       level='WARN')
    if full:
        ok(f'{no}-7', reached_end and len(recs) == total,
           f'走完全部分頁：{len(recs):,} 筆 = meta.total，最後一頁 links.next 為 null',
           f'走完分頁共 {len(recs):,} 筆，meta.total={total:,}，最後一頁結束={reached_end}')
    else:
        report(f'{no}-7', 'SKIP', '未走完全部分頁（加 --full 核對總筆數與結束條件）')
    return recs


def check_fields(recs, spec, no, label):
    """C：欄位（存在、型別、M、缺值寫法）"""
    st = FieldStats(spec)
    for r in recs:
        st.add(r)
    if not st.n:
        report(f'{no}-1', 'SKIP', f'{label} 沒有資料')
        return st
    ok(f'{no}-1', not st.missing_key, f'{st.n:,} 筆皆含規格全部 {len(spec)} 個欄位（缺值以 null 表示）',
       '有欄位未出現（缺值應回 null、不可省略 key）',
       [f'{f}：{c:,} 筆缺 key' for f, c in st.missing_key.most_common()])
    if st.extra_key:
        report(f'{no}-2', 'INFO', '規格外的欄位（TBIA 不會讀）', [f'{f}（{c:,} 筆）' for f, c in st.extra_key.items()])
    else:
        report(f'{no}-2', 'PASS', '沒有規格外的欄位')
    ok(f'{no}-3', not st.bad_type, '型別皆符合（string / integer / number / boolean）', '型別不符',
       [f'{f}：{len(v):,} 筆，例 {v[0]}' for f, v in st.bad_type.items()])
    ok(f'{no}-4', not st.m_empty, '必要屬性（M）皆有值', '必要屬性（M）空值',
       [f'{f}：{len(v):,} 筆，例 {v[:3]}' for f, v in st.m_empty.items()])
    ok(f'{no}-5', not st.missing_token, '沒有以空字串 / NA / -99999 等表示缺值', '以自訂符號表示缺值（應回 null）',
       [f'{f}：{dict(c)}' for f, c in st.missing_token.items()], level='WARN')
    return st


def check_occ_values(recs, no):
    """D：Occurrence 值（條件屬性、格式、控制詞彙、多值、坐標）"""
    if not recs:
        report(no, 'SKIP', 'Occurrence 沒有資料')
        return {}
    p = defaultdict(list)
    vocab_out = defaultdict(Counter)
    ranks = Counter()
    for r in recs:
        i = rec_id(r)
        # 條件屬性
        if not empty(r.get('associatedMedia')) and empty(r.get('mediaLicense')):
            p['C mediaLicense'].append(i)
        if r.get('organismQuantity') is not None and empty(r.get('organismQuantityType')):
            p['C organismQuantityType'].append(i)
        if empty(r.get('verbatimEventDate')) and r.get('year') is None:
            p['C year'].append(i)
        if all(empty(r.get(f)) for f in ('scientificName', 'verbatimScientificName', 'verbatimVernacularName',
                                          'taxonID')) and empty(r.get('verbatimIdentification')):
            p['C verbatimIdentification'].append(i)
        # 時間
        for f in ('created', 'modified'):
            if r.get(f) is not None and not valid_datetime(r[f]):
                p[f'時間 {f}'].append(f'{i}: {r[f]!r}')
        if not empty(r.get('eventTime')) and not RE_HHMM.match(str(r['eventTime'])):
            p['時間 eventTime（HHMM）'].append(f'{i}: {r["eventTime"]!r}')
        y, m, d = r.get('year'), r.get('month'), r.get('day')
        if isinstance(y, int) and not (1500 <= y <= dt.date.today().year):
            p['範圍 year'].append(f'{i}: {y}')
        if isinstance(m, int) and not 1 <= m <= 12:
            p['範圍 month'].append(f'{i}: {m}')
        if isinstance(d, int) and not 1 <= d <= 31:
            p['範圍 day'].append(f'{i}: {d}')
        if isinstance(y, int) and isinstance(m, int) and isinstance(d, int):
            try:
                dt.date(y, m, d)
            except ValueError:
                p['範圍 year-month-day 不是有效日期'].append(f'{i}: {y}-{m}-{d}')
        # 坐標
        lat, lon = r.get('decimalLatitude'), r.get('decimalLongitude')
        if (lat is None) != (lon is None):
            p['坐標 decimalLatitude / decimalLongitude 只有一個有值'].append(i)
        if isinstance(lat, (int, float)) and not -90 <= lat <= 90:
            p['坐標 decimalLatitude 超出範圍'].append(f'{i}: {lat}')
        if isinstance(lon, (int, float)) and not -180 <= lon <= 180:
            p['坐標 decimalLongitude 超出範圍'].append(f'{i}: {lon}')
        if lat is not None and r.get('geodeticDatum') not in (None, 'EPSG:4326'):
            p['坐標 geodeticDatum 應為 EPSG:4326'].append(f'{i}: {r.get("geodeticDatum")!r}')
        if (not empty(r.get('verbatimLatitude')) or not empty(r.get('verbatimLongitude'))) and \
                empty(r.get('verbatimSRS')) and empty(r.get('verbatimCoordinateSystem')):
            p['坐標 有原始坐標但未註明 verbatimSRS / verbatimCoordinateSystem（WARN）'].append(i)
        # ID 格式
        if not empty(r.get('taxonID')) and not RE_TAXONID.match(str(r['taxonID'])):
            p['格式 taxonID（t+7 碼）'].append(f'{i}: {r["taxonID"]!r}')
        if not empty(r.get('countryCode')) and not re.fullmatch(r'[A-Z]{2}', str(r['countryCode'])):
            p['格式 countryCode（ISO 3166-1 alpha-2）'].append(f'{i}: {r["countryCode"]!r}')
        if not empty(r.get('associatedMedia')):
            bad = [u for u in str(r['associatedMedia']).split('|') if not u.strip().startswith(('http://', 'https://'))]
            if bad:
                p['格式 associatedMedia 不是網址（多值以 | 分隔）'].append(f'{i}: {bad[0][:80]!r}')
        for f in URL_FIELDS:
            if not empty(r.get(f)) and not str(r[f]).startswith(('http://', 'https://')):
                p[f'格式 {f} 不是網址'].append(f'{i}: {str(r[f])[:80]!r}')
        # 控制詞彙
        for f, allowed in VOCAB.items():
            v = r.get(f)
            if not empty(v) and v not in allowed:
                vocab_out[f][v] += 1
        for f, allowed in MULTI_VOCAB.items():
            v = r.get(f)
            if not empty(v):
                for part in str(v).split('|'):
                    if part.strip() not in allowed:
                        vocab_out[f][part.strip()] += 1
        if not empty(r.get('taxonRank')):
            ranks[r['taxonRank']] += 1
        # 多值分隔
        for f in MULTI_FIELDS:
            v = r.get(f)
            if isinstance(v, str) and RE_BAD_SEP.search(v):
                p[f'多值 {f} 疑似未用 | 分隔（WARN）'].append(f'{i}: {v[:100]!r}')

    for n, k in enumerate(sorted(p), 1):
        report(f'{no}-{n}', 'WARN' if 'WARN' in k else 'FAIL', f'{k}：{len(p[k]):,} 筆', p[k])
    if not p:
        report(f'{no}-0', 'PASS', '條件屬性、時間格式、日期範圍、坐標、ID 格式、多值分隔皆無問題')
    ok(f'{no}-詞彙', not vocab_out, '控制詞彙（license、basisOfRecord、坐標格式、SRS、county、敏感層級、typeStatus、'
                                   'mediaLicense）皆符合', '不在控制詞彙內的值',
       [f'{f}：{dict(c.most_common(10))}' for f, c in vocab_out.items()])
    other = {k: v for k, v in ranks.items() if k not in RANKS_PROVIDER}
    report(f'{no}-taxonRank', 'FAIL' if other else 'PASS',
           '不在鑑定層級控制詞彙（TaiCOL 57 個階層）內的 taxonRank' if other
           else 'taxonRank 皆在鑑定層級控制詞彙（TaiCOL 57 個階層）內',
           [f'{k}：{v:,}' for k, v in sorted(other.items(), key=lambda x: -x[1])])
    return {'vocab_out': {f: dict(c) for f, c in vocab_out.items()}, 'taxonRank': dict(ranks),
            'problems': {k: len(v) for k, v in p.items()}}


def check_ds_values(recs, no):
    p = defaultdict(list)
    for r in recs:
        i = rec_id(r)
        for f in ('created', 'modified'):
            if r.get(f) is not None and not valid_datetime(r[f]):
                p[f'時間 {f}'].append(f'{i}: {r[f]!r}')
        v = r.get('datasetLicense')
        if not empty(v) and v not in LICENSES:
            p['詞彙 datasetLicense'].append(f'{i}: {v!r}')
        for f in DS_MULTI_FIELDS:
            v = r.get(f)
            if isinstance(v, str) and RE_BAD_SEP.search(v):
                p[f'多值 {f} 疑似未用 | 分隔（WARN）'].append(f'{i}: {v[:100]!r}')
        for f in ('datasetDateStart', 'datasetDateEnd'):
            v = r.get(f)
            if not empty(v):
                p.setdefault(f'INFO {f} 格式（規格未定義）', []).append(f'{i}: {v!r}')
        v = r.get('resourceCitationIdentifier')
        if not empty(v) and not str(v).startswith(('http://', 'https://')):
            p['格式 resourceCitationIdentifier 不是網址'].append(f'{i}: {v!r}')
    for n, k in enumerate(sorted(p), 1):
        st = 'INFO' if k.startswith('INFO') else ('WARN' if 'WARN' in k else 'FAIL')
        report(f'{no}-{n}', st, f'{k}：{len(p[k]):,} 筆', p[k])
    if not [k for k in p if not k.startswith('INFO')]:
        report(f'{no}-0', 'PASS', '時間格式、授權詞彙、多值分隔、網址格式皆無問題')


def check_occ_queries(cli, base, recs, no):
    """E：Occurrence 查詢參數"""
    url = f'{base}/occurrence'
    if not recs:
        report(f'{no}', 'SKIP', '沒有樣本資料')
        return
    s = recs[len(recs) // 2]

    oid = s.get('occurrenceID')
    _, j = cli.get_json(with_params(url, occurrenceID=oid))
    d = j.get('data') or []
    ok(f'{no}-1', len(d) == 1 and d[0].get('occurrenceID') == oid and (j.get('links') or {}).get('next') in (None, ''),
       f'occurrenceID 查詢回 1 筆、links.next=null（{oid}）', f'occurrenceID={oid} 回 {len(d)} 筆')

    cn = next((r.get('catalogNumber') for r in recs if not empty(r.get('catalogNumber'))), None)
    if cn:
        _, j = cli.get_json(with_params(url, catalogNumber=cn))
        d = j.get('data') or []
        bad = [r.get('catalogNumber') for r in d if r.get('catalogNumber') != cn]
        ok(f'{no}-2', d and not bad, f'catalogNumber 查詢 {len(d)} 筆皆符合（{cn}）',
           f'catalogNumber={cn} 回 {len(d)} 筆，不符 {len(bad)} 筆', bad)
    else:
        report(f'{no}-2', 'SKIP', '樣本沒有 catalogNumber')

    ds = s.get('datasetID')
    _, j = cli.get_json(with_params(url, datasetID=ds, limit=50))
    d = j.get('data') or []
    bad = [rec_id(r) for r in d if r.get('datasetID') != ds]
    ok(f'{no}-3', d and not bad, f'datasetID 查詢皆符合（meta.total={j["meta"].get("total"):,}）',
       f'datasetID={ds} 回 {len(d)} 筆，不符 {len(bad)} 筆', bad)

    day = (s.get('modified') or '')[:8]
    if re.fullmatch(r'\d{8}', day):
        _, j = cli.get_json(with_params(url, modified=day, limit=200))
        d = j.get('data') or []
        bad = [f'{rec_id(r)}: {r.get("modified")}' for r in d if (r.get('modified') or '')[:8] != day]
        ok(f'{no}-4', d and not bad, f'modified={day} 單日查詢 {j["meta"].get("total"):,} 筆，抽 {len(d)} 筆皆為當日',
           f'modified={day} 回 {len(d)} 筆，不在當日 {len(bad)} 筆', bad)
        d0 = dt.datetime.strptime(day, '%Y%m%d')
        lo, hi = (d0 - dt.timedelta(days=30)).strftime('%Y%m%d'), (d0 + dt.timedelta(days=30)).strftime('%Y%m%d')
        _, j = cli.get_json(with_params(url, modified=f'{lo},{hi}', limit=200))
        d = j.get('data') or []
        bad = [f'{rec_id(r)}: {r.get("modified")}' for r in d if not lo <= (r.get('modified') or '')[:8] <= hi]
        tot_range = j['meta'].get('total') or 0
        ok(f'{no}-5', d and not bad, f'modified={lo},{hi} 區間查詢 {tot_range:,} 筆，抽 {len(d)} 筆皆在區間內',
           f'modified 區間回 {len(d)} 筆，不在區間 {len(bad)} 筆', bad)
        _, j = cli.get_json(with_params(url, modified=f'{day},{day}', limit=1))
        ok(f'{no}-6', j['meta'].get('total') == cli.get_json(with_params(url, modified=day, limit=1))[1]['meta'].get('total'),
           '區間起訖同一天 = 單日查詢（起訖皆含）', '區間起訖同一天與單日查詢筆數不同（起訖應皆含）')
    else:
        report(f'{no}-4', 'SKIP', f'樣本 modified 格式不正確：{s.get("modified")!r}')


def check_ds_queries(cli, base, ds_recs, occ_recs, no):
    url = f'{base}/dataset'
    if not ds_recs:
        report(no, 'SKIP', 'Dataset API 沒有資料')
        return
    s = next((r for r in ds_recs if valid_datetime(r.get('modified'))), ds_recs[0])
    _, j = cli.get_json(with_params(url, datasetID=s['datasetID']))
    d = j.get('data') or []
    ok(f'{no}-1', len(d) == 1 and d[0].get('datasetID') == s['datasetID'], 'datasetID 查詢回 1 筆',
       f'datasetID 查詢回 {len(d)} 筆')
    _, j = cli.get_json(with_params(url, datasetName=s['datasetName']))
    d = j.get('data') or []
    ok(f'{no}-2', d and all(r.get('datasetName') == s['datasetName'] for r in d), 'datasetName 查詢皆符合',
       f'datasetName 查詢回 {len(d)} 筆，不完全符合')
    day = (s.get('modified') or '')[:8]
    if re.fullmatch(r'\d{8}', day):
        _, j = cli.get_json(with_params(url, modified=f'{day},{day}'))
        ok(f'{no}-3', any(r.get('datasetID') == s['datasetID'] for r in j.get('data') or []),
           f'modified 區間查詢含該資料集（{day}）', f'modified={day},{day} 查不到該資料集')
    else:
        report(f'{no}-3', 'SKIP', f'資料集 modified 為 {s.get("modified")!r}，無法測 modified 查詢')

    # 與 Occurrence 一致
    ds_ids = {r.get('datasetID') for r in ds_recs}
    occ_ds = Counter(r.get('datasetID') for r in occ_recs)
    miss = [f'{k}（樣本 {v:,} 筆）' for k, v in occ_ds.items() if k not in ds_ids]
    ok(f'{no}-4', not miss, 'Occurrence 樣本的 datasetID 皆在 Dataset API 中', 'Occurrence 的 datasetID 不在 Dataset API',
       miss)
    names = {r.get('datasetID'): r.get('datasetName') for r in ds_recs}
    diff = sorted({f'{r.get("datasetID")}: occ={r.get("datasetName")!r} / dataset={names.get(r.get("datasetID"))!r}'
                   for r in occ_recs if r.get('datasetID') in names and names[r.get('datasetID')] != r.get('datasetName')})
    ok(f'{no}-5', not diff, 'Occurrence 與 Dataset 的 datasetName 一致', 'datasetName 不一致', diff, level='WARN')
    # occurrenceCount vs Occurrence datasetID 查詢 total（最多比 5 個）
    cmp = []
    for r in ds_recs[:5]:
        if r.get('occurrenceCount') is None:
            continue
        _, j = cli.get_json(with_params(f'{base}/occurrence', datasetID=r['datasetID'], limit=1))
        t = j['meta'].get('total')
        if t != r['occurrenceCount']:
            cmp.append(f'{r["datasetID"]}: occurrenceCount={r["occurrenceCount"]:,}，occurrence total={t:,}')
    ok(f'{no}-6', not cmp, 'occurrenceCount 與 Occurrence datasetID 查詢筆數一致', 'occurrenceCount 與實際筆數不同',
       cmp, level='WARN')


def check_auth(cli, base, token, no):
    if not token:
        report(no, 'INFO', '未提供金鑰（單位說明無需認證）；正式介接前請單位確認是否改用 IP 白名單或金鑰')
        return
    r = cli.get(with_params(f'{base}/occurrence', limit=1), auth=False)
    ok(f'{no}-1', r.status_code == 401, '不帶金鑰回 401', f'不帶金鑰回 HTTP {r.status_code}')
    s = requests.Session()
    r = s.get(with_params(f'{base}/occurrence', limit=1), headers={'Authorization': 'Bearer wrong-token'}, timeout=60)
    ok(f'{no}-2', r.status_code == 401, '錯誤金鑰回 401', f'錯誤金鑰回 HTTP {r.status_code}')


# ---------------------------------------------------------------------------
# 報告
# ---------------------------------------------------------------------------
def write_report(a, cli, stats, extra):
    os.makedirs(a.out, exist_ok=True)
    stamp = dt.datetime.now().strftime('%Y%m%d_%H%M')
    md_path = os.path.join(a.out, f'{a.name}_{stamp}.md')
    js_path = os.path.join(a.out, f'{a.name}_{stamp}.json')
    cnt = Counter(s for _, s, _, _ in RESULTS)
    el = sorted(cli.elapsed)
    lines = [f'# {a.name} provider API 檢查結果（{dt.datetime.now():%Y-%m-%d %H:%M}）', '',
             f'- 端點：{a.base}/occurrence、{a.base}/dataset',
             f'- 結果：PASS {cnt["PASS"]}、FAIL {cnt["FAIL"]}、WARN {cnt["WARN"]}、SKIP {cnt["SKIP"]}、INFO {cnt["INFO"]}',
             f'- 請求 {cli.n_requests} 次、重試 {cli.n_retries} 次；回應時間中位數 {el[len(el) // 2]:.1f} 秒、'
             f'最長 {el[-1]:.1f} 秒' if el else '', '',
             '## 需要修正（FAIL）與建議（WARN）', '']
    for no, st, msg, ex in RESULTS:
        if st in ('FAIL', 'WARN'):
            lines.append(f'- **{st}** {no} {msg}')
            lines += [f'  - 例：`{e}`' for e in ex[:MAX_EXAMPLES]]
    lines += ['', '## 全部項目', '', '| 編號 | 結果 | 說明 |', '|---|---|---|']
    lines += [f'| {no} | {st} | {msg.replace("|", "／")} |' for no, st, msg, _ in RESULTS]
    for label, st in stats.items():
        if st and st.n:
            lines += ['', f'## {label} 欄位填寫率（抽樣 {st.n:,} 筆）', '', '| 欄位 | 必要性 | 有值筆數 | 比例 |',
                      '|---|---|---|---|']
            lines += [f'| {f} | {req} | {st.non_null[f]:,} | {st.non_null[f] / st.n:.1%} |' for f, _, req in st.spec]
    with open(md_path, 'w', encoding='utf-8') as fp:
        fp.write('\n'.join(lines) + '\n')
    with open(js_path, 'w', encoding='utf-8') as fp:
        json.dump({'results': [(no, st, msg, ex[:50]) for no, st, msg, ex in RESULTS], **extra}, fp,
                  ensure_ascii=False, indent=1)
    print(f'\n報告：{md_path}\n值分布：{js_path}')


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--name', required=True)
    ap.add_argument('--base', required=True, help='v2 根網址，不含 /occurrence')
    ap.add_argument('--token')
    ap.add_argument('--pages', type=int, default=5)
    ap.add_argument('--limit', type=int, default=1000)
    ap.add_argument('--full', action='store_true')
    ap.add_argument('--sleep', type=float, default=1.0)
    ap.add_argument('--out', default='provider_check_reports')
    a = ap.parse_args()
    a.base = a.base.rstrip('/')
    cli = Client(token=a.token, sleep=a.sleep)
    stats, extra = {}, {}
    occ, ds = [], []

    print(f'== {a.name}：{a.base}')
    print('\n-- P1 Occurrence HTTP／回傳結構')
    run('P1', check_contract, cli, a.base, 'occurrence', 'P1')
    print('\n-- P2 Occurrence 分頁')
    try:
        occ = check_pagination(cli, a.base, 'occurrence', 'P2', a.limit, a.pages, a.full)
    except Exception as e:
        report('P2', 'FAIL', f'例外：{type(e).__name__}: {e}')
        traceback.print_exc()
    if NAN_PAGES:
        report('P2-NaN', 'WARN', f'{len(NAN_PAGES)} 頁含 NaN / Infinity（不是標準 JSON，缺值請回 null）：'
                                 + '、'.join(f'{k} {v:,} 處' for k, v in NAN_FIELDS.most_common()), NAN_PAGES)
    print('\n-- P3 Occurrence 欄位（存在、型別、M、缺值）')
    stats['Occurrence'] = check_fields(occ, OCC_FIELDS, 'P3', 'Occurrence')
    print('\n-- P4 Occurrence 值（C、格式、控制詞彙、多值、坐標）')
    try:
        extra['occurrence_values'] = check_occ_values(occ, 'P4')
    except Exception as e:
        report('P4', 'FAIL', f'例外：{type(e).__name__}: {e}')
        traceback.print_exc()
    print('\n-- P5 Occurrence 查詢參數')
    run('P5', check_occ_queries, cli, a.base, occ, 'P5')

    print('\n-- P6 Dataset HTTP／回傳結構')
    run('P6', check_contract, cli, a.base, 'dataset', 'P6')
    print('\n-- P7 Dataset 分頁與欄位')
    try:
        ds = check_pagination(cli, a.base, 'dataset', 'P7', a.limit, 1000, True)
    except Exception as e:
        report('P7', 'FAIL', f'例外：{type(e).__name__}: {e}')
        traceback.print_exc()
    stats['Dataset'] = check_fields(ds, DS_FIELDS, 'P8', 'Dataset')
    check_ds_values(ds, 'P9')
    print('\n-- P10 Dataset 查詢參數、與 Occurrence 一致')
    run('P10', check_ds_queries, cli, a.base, ds, occ, 'P10')
    print('\n-- P11 認證')
    run('P11', check_auth, cli, a.base, a.token, 'P11')

    write_report(a, cli, stats, extra)
    cnt = Counter(s for _, s, _, _ in RESULTS)
    print(f'\n合計：PASS {cnt["PASS"]}、FAIL {cnt["FAIL"]}、WARN {cnt["WARN"]}、SKIP {cnt["SKIP"]}、INFO {cnt["INFO"]}')
    sys.exit(1 if cnt['FAIL'] else 0)


if __name__ == '__main__':
    main()