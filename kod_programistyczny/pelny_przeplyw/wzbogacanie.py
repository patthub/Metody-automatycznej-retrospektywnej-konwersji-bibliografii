"""Etap 3: wzbogacanie podmiotów i książek o dane BN (data.bn.org.pl) i Wikidaty.

Odpowiedzi trafiają do pamięci podręcznej, więc ponowne uruchomienie pyta tylko o nowe podmioty.
VIAF blokuje zapytania automatyczne – identyfikatory VIAF pochodzą z rekordów BN i Wikidaty.
python wzbogacanie.py [pelny] [osoby|ksiazki|miejsca|wikidata|zapis] (bez etapu: wszystko po kolei; „pelny”: cały zbiór, nie trzy roczniki)
"""
import json
import re
import sys
import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor

import requests
from rapidfuzz import fuzz
from rapidfuzz.distance import JaroWinkler

from dane_wejsciowe import PELNY, REPO, WSZYSTKIE, WYNIKI as TRZY
from graf import BASE, PREFIX, lit, node
from osoby import key

BN = 'https://data.bn.org.pl/api/institutions/'
WD = 'https://query.wikidata.org/sparql'
CALY = 'pelny' in sys.argv[1:]
WYNIKI = PELNY if CALY else TRZY
CACHE = WYNIKI / 'pamiec'
WATKI = 4
# nazwy, przy których „największa jednostka o tej nazwie” to stan albo kanton, oraz formy bez etykiety w Wikidacie
MIEJSCA_STALE = {'Nowy Jork': {'wd': 'Q60', 'lat': 40.7128, 'lon': -74.006, 'geonames': '5128581'}, 'Berno': {'wd': 'Q70', 'lat': 46.948, 'lon': 7.4474, 'geonames': '2661552'},
                 'Tel Awiw': {'wd': 'Q33935', 'lat': 32.08, 'lon': 34.78, 'geonames': '293397'}, 'Frankfurt a.M': {'wd': 'Q1794', 'lat': 50.1106, 'lon': 8.6822, 'geonames': '2925533'}}
ses = requests.Session()
ses.headers['User-Agent'] = 'retro-bibliography-enrichment/1.0'


class Cache:
    """Plik JSONL [klucz, wartość]; dopisywany na bieżąco, odporny na przerwanie."""

    def __init__(self, name):
        CACHE.mkdir(exist_ok=True)
        self.path, self.lock, self.d = CACHE / f'{name}.jsonl', threading.Lock(), {}
        if self.path.exists():
            for line in self.path.read_text(encoding='utf-8').splitlines():
                k, v = json.loads(line)
                self.d[k] = v

    def put(self, k, v):
        with self.lock:
            self.d[k] = v
            with open(self.path, 'a', encoding='utf-8') as f:
                f.write(json.dumps([k, v], ensure_ascii=False) + '\n')


def get(url, **params):
    for i in range(5):
        try:
            r = ses.get(url, params=params, timeout=40)
            if r.status_code == 200:
                return r.json()
            wait = int(r.headers.get('Retry-After', 0)) or 2 ** i
        except (requests.RequestException, ValueError):
            wait = 2 ** i
        time.sleep(min(wait, 60))
    return None  # nieudane zapytanie nie trafia do pamięci podręcznej


def run(name, jobs, fn):
    cache = Cache(name)
    todo = [j for j in dict.fromkeys(jobs) if j not in cache.d]
    fails = Counter()

    def one(j):
        v = fn(j)
        if v is None:
            fails['błąd'] += 1
        else:
            cache.put(j, v)
    t = time.time()
    with ThreadPoolExecutor(WATKI) as ex:
        list(ex.map(one, todo))
    print(f'{name}: nowych {len(todo)}, nieudanych {fails["błąd"]}, {time.time() - t:.0f} s', flush=True)
    return cache.d


def sub(field, code):
    return next((x[code] for x in field.get('subfields', []) if code in x), '')


def bn_person(name):
    """Kandydaci z kartoteki wzorcowej BN o zgodnym nazwisku i imieniu (nazwa przyjęta albo wariant)."""
    d = get(BN + 'authorities.json', limit=60, name=name)
    if d is None:
        return None
    out, dziela = [], Counter()
    for a in d['authorities']:
        f = {}
        for x in a['marc']['fields']:
            for k, v in x.items():
                f.setdefault(k, []).append(v)
        head = f.get('100', [None])[0]
        if not head:
            continue
        if sub(head, 't'):  # hasło „autor. tytuł” – znak, że to pisarz z dorobkiem
            dziela[sub(head, 'd').strip(' .')] += 1
            continue
        names = [sub(x, 'a') for x in [head] + f.get('400', []) if isinstance(x, dict)]
        score = max(fuzz.ratio(key(n), key(name)) for n in names)
        if score < 93:
            continue
        viaf = next((m[1] for x in f.get('024', []) for m in [re.search(r'viaf/(\d+)', sub(x, 'a'))] if m), None)
        out.append({'bn': f['001'][0], 'mms': f.get('009', [None])[0], 'nazwa': names[0].strip(' ,'), 'ur': a['dateOfBirth'][:4], 'zm': a['dateOfDeath'][:4],
                    'daty': sub(head, 'd'), 'viaf': viaf, 'zawod': a['occupation'][:120], 'zgodnosc': round(score), 'glowna': fuzz.ratio(key(names[0]), key(name)) >= 93, 'waga': len(names)})
    for c in out:
        c['waga'] += 3 * dziela[c['daty'].strip(' .')] if c['daty'] else 0
    return out


def choose(cands, first_year):
    """Jeden kandydat albo None. Odpada, kto w roku rejestracji miałby mniej niż 14 lat; niejednoznacznych nie zgadujemy."""
    def born(c):
        m = re.search(r'\d{4}', c['ur'] or c['daty'] or '')
        return int(m[0]) if m else None
    c = [x for x in cands if not (born(x) and born(x) > first_year - 14)]
    for f in (lambda x: x['glowna'], lambda x: x['zgodnosc'] == 100):
        if len(c) > 1 and any(map(f, c)):
            c = [x for x in c if f(x)]
    if len(c) > 1:  # wyraźna przewaga rekordu: znany pisarz wobec imienników
        c.sort(key=lambda x: -x.get('waga', 0))
        if c[0].get('waga', 0) >= 4 and c[0]['waga'] >= 3 * c[1].get('waga', 0):
            return c[0], 'przewaga rekordu'
    return (c[0], 'jednoznaczne') if len(c) == 1 else (None, 'niejednoznaczne' if c else 'brak')


def bn_book(j):
    title, author = j.split('\t')
    d = get(BN + 'bibs.json', limit=20, title=title, author=author)
    if d is None:
        return None
    return [{'id': b['id'], 'tytul': b['title'][:200], 'autor': b['author'][:120], 'rok': b['publicationYear'], 'gatunek': b['genre'][:100],
             'mms': next((x['009'] for x in b['marc']['fields'] if '009' in x), None)} for b in d['bibs']]


def book_match(title, author, year, cands):
    """Progi z rozprawy: tytuł Levenshtein > 0,86, autor Jaro-Winkler >= 0,86; rok tylko pomaga w wyborze."""
    best = None
    for c in cands:
        t = re.split(r'\s[/:=]\s?', c['tytul'])[0]
        s = max(fuzz.ratio(key(title), key(t)), fuzz.ratio(key(re.split(r'\.\s', title)[0]), key(t))) / 100
        a = max((JaroWinkler.similarity(key(author), key(x)) for x in re.split(r'\s\(.*?\)\.?\s?', c['autor']) if key(x)), default=0)
        if s > .86 and a >= .86:
            k = (any(y in c['rok'] for y in (str(year)[:4], str(year)[:2] + str(year)[-2:])), s, a)  # „1954-55”: oba lata
            if not best or k > best[0]:
                best = (k, c)
    return best and {**best[1], 'zgodny_rok': best[0][0]}


def sparql(q):
    for i in range(4):
        r = ses.post(WD, data={'query': q}, headers={'Accept': 'application/sparql-results+json'}, timeout=90)
        if r.status_code == 200:
            return [{k: v['value'] for k, v in b.items()} for b in r.json()['results']['bindings']]
        time.sleep(int(r.headers.get('Retry-After', 0)) or 5 * 2 ** i)
    raise RuntimeError(f'Wikidata: {r.status_code}')


def wd_batch(prop, values):
    v = ' '.join(f'"{x}"' for x in values)
    return sparql(f'''SELECT ?v ?i (SAMPLE(?vi) AS ?viaf) (SAMPLE(?b) AS ?ur) (SAMPLE(?d) AS ?zm) (SAMPLE(?bl) AS ?miejsce) (SAMPLE(?co) AS ?wsp) (SAMPLE(?o) AS ?opis) WHERE {{
      VALUES ?v {{ {v} }} ?i wdt:{prop} ?v .
      OPTIONAL {{ ?i wdt:P214 ?vi }} OPTIONAL {{ ?i wdt:P569 ?b }} OPTIONAL {{ ?i wdt:P570 ?d }}
      OPTIONAL {{ ?i wdt:P19 ?bp . ?bp wdt:P625 ?co . ?bp rdfs:label ?bl FILTER(lang(?bl) = "pl") }}
      OPTIONAL {{ ?i schema:description ?o FILTER(lang(?o) = "pl") }} }} GROUP BY ?v ?i''')


def wd_places(names):
    """Jedno zapytanie o wszystkie miejscowości; przy zbieżnych nazwach wygrywa największa."""
    rows = sparql(f'''SELECT ?n ?i ?c ?g ?p WHERE {{ VALUES ?n {{ {' '.join(lit(x, 'pl') for x in names)} }}
        ?i rdfs:label ?n ; wdt:P1082 ?p ; wdt:P625 ?c ; wdt:P1566 ?g . }}''')
    out = {}
    for x in sorted(rows, key=lambda x: float(x['p'])):
        lon, lat = re.findall(r'-?[\d.]+', x['c'])[:2]
        out[x['n']] = {'wd': x['i'].split('/')[-1], 'lat': float(lat), 'lon': float(lon), 'geonames': x['g']}
    return out


def load(name):
    return json.load(open(WYNIKI / f'{name}.json', encoding='utf-8'))


def opisy():
    """Opisy po kolei; cały zbiór tomami, bo naraz nie zmieściłby się w pamięci."""
    for name in [f'opisy_{y}' for y in WSZYSTKIE] if CALY else ['opisy']:
        yield from load(name)


def pierwszy_rok(p):
    return min((int(y[:4]) for y in p['lata']), default=1977)


def persons(P):
    return [p for p in P.values() if p['typ'] == 'osoba' and len(key(p['nazwa'].split(', ')[-1])) > 2 and '.' not in p['nazwa'].split(', ')[-1].split()[0]]


def matched(P):
    """{id osoby: rekord BN} po rozstrzygnięciu jednoznaczności."""
    d, out, how = Cache('bn_osoby').d, {}, Counter()
    hasla = {o.get('temat') for o in opisy()}
    for p in persons(P):
        c = d.get(p['nazwa'])
        if c is None:
            how['nieodpytane'] += 1
            continue
        hit, w = choose(c, pierwszy_rok(p))
        rok = pierwszy_rok(p)
        zm = re.findall(r'\d{4}', hit['daty'].split('-')[-1]) if hit and '-' in hit['daty'] else []
        # ponytail: próg „wagi” 10 dobrany na oko; klasycy mają dziesiątki haseł w kartotece, imiennicy sprzed wieków kilka
        if zm and int(zm[0]) < rok - 6 and p['id'] not in hasla and hit.get('waga', 0) < 10:
            hit, w = None, 'sprzeczne daty'
        how[w] += 1
        if hit:
            out[p['id']] = hit
    return out, how


def books(P, O):
    for o in O:
        if o['typ'] == 'Book' and o['tytul'] and o['autorzy']:
            t = re.split(r'\.\s', o['tytul'][0])[0].strip(' .„”"')
            if len(key(t)) > 3 and key(P[o['autorzy'][0]]['nazwa'].split(',')[0]):
                yield o, t, P[o['autorzy'][0]]['nazwa']


def zapis():
    P, O = load('podmioty'), opisy()
    hit, how = matched(P)
    wd = Cache('wikidata').d
    miejsca, ks = {**Cache('wd_miejsca').d, **MIEJSCA_STALE}, Cache('bn_ksiazki').d
    node.trojki = 0
    skos = {}
    for f in ('hasla_rzeczowe1', 'hasla_rzeczowe2'):
        for uri, lab in re.findall(r'<(https?:[^>]+)> a skos:Concept.*?skos:prefLabel "([^"]+)"', (REPO / 'dane/przetworzone_rekordy_wzorcowe' / f).read_text(encoding='utf-8'), re.S):
            skos.setdefault(key(lab), uri)
    W, n = {}, Counter()
    with open(WYNIKI / 'wzbogacenia.ttl', 'w', encoding='utf-8') as f:
        f.write(PREFIX + '@prefix geo: <http://www.w3.org/2003/01/geo/wgs84_pos#> .\n\n')
        for i, h in hit.items():
            w = wd.get('mms:' + (h['mms'] or '')) or wd.get('viaf:' + (h['viaf'] or '')) or {}
            viaf = h['viaf'] or w.get('viaf')
            ur, zm = h['ur'] or w.get('ur', '')[:4], h['zm'] or w.get('zm', '')[:4]
            m = re.findall(r'\d{4}', h['daty'])
            ur, zm = ur or (m[0] if m else ''), zm or (m[1] if len(m) > 1 else '')
            W[i] = {'bn': h['bn'], 'viaf': viaf, 'wd': w.get('i'), 'ur': ur, 'zm': zm, 'nazwa': h['nazwa'], 'opis': w.get('opis'), 'miejsce_ur': w.get('miejsce'), 'wsp': w.get('wsp')}
            same = [f"<https://dbn.bn.org.pl/descriptor-details/{h['bn']}>"] + ([f'<http://viaf.org/viaf/{viaf}>'] if viaf else []) + \
                   ([f"<http://www.wikidata.org/entity/{w['i']}>"] if w.get('i') else [])
            f.write(node(P[i]['uri'], 'schema:Person', [('schema:sameAs', same), ('schema:alternateName', [lit(h['nazwa'])]), ('schema:birthDate', [lit(ur)] if ur else []),
                                                       ('schema:deathDate', [lit(zm)] if zm else []), ('schema:description', [lit(w['opis'], 'pl')] if w.get('opis') else []),
                                                       ('skos:editorialNote', [lit('dopasowanie do BN niepewne: nazwa zgodna w przybliżeniu', 'pl')] if CALY and h['zgodnosc'] < 100 else [])]))
            n['osoby BN'] += 1
            n['osoby BN – nazwa przybliżona'] += h['zgodnosc'] < 100
            n['osoby VIAF'] += bool(viaf)
            n['osoby Wikidata'] += bool(w.get('i'))
        for i, p in P.items():
            if p['typ'] == 'miejsce' and miejsca.get(p['nazwa']):
                m = W[i] = miejsca[p['nazwa']]
                f.write(node(p['uri'], 'schema:Place', [('schema:sameAs', [f"<http://www.wikidata.org/entity/{m['wd']}>"] + ([f"<https://www.geonames.org/{m['geonames']}>"] if m['geonames'] else [])),
                                                       ('geo:lat', [str(m['lat'])]), ('geo:long', [str(m['lon'])])]))
                n['miejsca Wikidata'] += 1
            elif p['typ'] == 'czasopismo' and p.get('bn'):
                W[i] = {'bn': p['bn']}
                f.write(node(p['uri'], 'schema:Periodical', [('schema:sameAs', [f"<https://katalogi.bn.org.pl/permalink/48OMNIS_NLOP/2nrd9p/{p['bn']}>"])]))
                n['czasopisma BN'] += 1
            elif p['typ'] == 'temat' and key(p['nazwa']) in skos:
                W[i] = {'skos': skos[key(p['nazwa'])]}
                f.write(node(p['uri'], 'skos:Concept', [('skos:exactMatch', [f"<{skos[key(p['nazwa'])]}>"])]))
                n['tematy SKOS'] += 1
        for o, t, a in books(P, O):
            m = book_match(t, a, o['rok'], ks.get(f"{t}\t{a.split(',')[0]}") or [])
            n['książki z tytułem i autorem'] += 1
            if m:
                W[o['id']] = {'bn': m['id'], 'mms': m['mms'], 'gatunek': m['gatunek'], 'zgodny_rok': m['zgodny_rok']}
                f.write(node(f"{BASE}bibliographic/{o['id']}", 'schema:Book', [
                    ('schema:sameAs', [f"<https://data.bn.org.pl/api/institutions/bibs.json?id={m['id']}>"]), ('schema:genre', [lit(m['gatunek'], 'pl')] if m['gatunek'] else [])]))
                n['książki BN'] += 1
                n['książki BN – zgodny rok'] += m['zgodny_rok']
    (WYNIKI / 'wzbogacenia.liczba').write_text(str(node.trojki))
    json.dump({'podmioty': W, 'liczby': {**n, **{f'osoby: {k}': v for k, v in how.items()}}}, open(WYNIKI / 'wzbogacenia.json', 'w', encoding='utf-8'), ensure_ascii=False)
    print(dict(n), dict(how))


def main(what):
    P = load('podmioty')
    if what in ('osoby', ''):
        run('bn_osoby', [p['nazwa'] for p in persons(P)], bn_person)
    if what in ('ksiazki', ''):
        run('bn_ksiazki', [f"{t}\t{a.split(',')[0]}" for _, t, a in books(P, opisy())], bn_book)
    if what in ('miejsca', ''):
        cache = Cache('wd_miejsca')
        todo = [p['nazwa'] for p in P.values() if p['typ'] == 'miejsce' and p['nazwa'] not in cache.d]
        found = {}
        for i in range(0, len(todo), 300):
            found |= wd_places(todo[i:i + 300])
        for x in todo:
            cache.put(x, found.get(x, {}))
        print('miejsca bez dopasowania:', [x for x in todo if x not in found])
    if what in ('wikidata', ''):
        cache, (hit, _) = Cache('wikidata'), matched(P)
        for prop, tag, vals in (('P7293', 'mms', [h['mms'] for h in hit.values() if h['mms']]), ('P214', 'viaf', [h['viaf'] for h in hit.values() if h['viaf']])):
            todo = [v for v in dict.fromkeys(vals) if f'{tag}:{v}' not in cache.d]
            for i in range(0, len(todo), 200):
                part = todo[i:i + 200]
                rows = {}
                for x in wd_batch(prop, part):
                    rows.setdefault(x.pop('v'), {**x, 'i': x['i'].split('/')[-1]})
                for v in part:
                    cache.put(f'{tag}:{v}', rows.get(v, {}))
            print(f'wikidata {prop}: zapytano o {len(todo)}, trafień {sum(bool(cache.d.get(f"{tag}:{v}")) for v in set(vals))}', flush=True)
    if what in ('zapis', ''):
        zapis()


if __name__ == '__main__':
    assert choose([{'ur': '1894', 'daty': '', 'glowna': True, 'zgodnosc': 100}, {'ur': '1950', 'daty': '', 'glowna': True, 'zgodnosc': 100}], 1946)[1] == 'jednoznaczne'
    assert choose([{'ur': '', 'daty': '', 'glowna': True, 'zgodnosc': 100}] * 2, 1946)[1] == 'niejednoznaczne'
    assert book_match('Lalka', 'Prus, Bolesław', 1959, [{'tytul': 'Lalka / Bolesław Prus', 'autor': 'Prus, Bolesław (1847-1912)', 'rok': '1959'}])['zgodny_rok']
    main(next((a for a in sys.argv[1:] if a != 'pelny'), ''))
