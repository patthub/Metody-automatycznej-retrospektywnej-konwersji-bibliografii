"""Etap 4: dane dla biblioteki docs/biblioteka/ i trzech zbiorów w przeglądarce docs/index.html."""
import gzip
import json
import re
import shutil
from collections import Counter, defaultdict

from dane_wejsciowe import REPO, ROCZNIKI, WYNIKI

DOCS = REPO / 'docs/data'
STARE = {'1946': '1946', '1959': '1959', '1977': '1977-czII'}
FLAGI = {'Wiersz': 'wiersz', 'Proza': 'proza', 'Review': 'recenzja'}


def dump(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print(path.relative_to(REPO), f'{path.stat().st_size / 1e6:.1f} MB')


def main():
    load = lambda n: json.load(open(WYNIKI / f'{n}.json', encoding='utf-8'))
    O, C, P, W = load('opisy'), load('calostki'), load('podmioty'), load('wzbogacenia')
    E = W['podmioty']
    zrodla, pokrycie = {}, {}
    for y in ROCZNIKI:
        R = load(f'rekordy_{y}')
        labels = sorted({l for r in R for *_, l in r['encje']})
        rows = [[int(re.match(r'\d+', r['nr'])[0]), r['text'], [[a, b, labels.index(l)] for a, b, l in r['encje']],
                 [FLAGI[f] for f in r['flagi'] if f in FLAGI] + ([] if r['zrodlo'] == 'gramatyka' else [r['zrodlo']])] for r in R if r['zrodlo'] != 'pusty']
        dump(DOCS / f'{STARE[y]}-pelny-przeplyw.json', {'labels': labels, 'rows': rows})
        zrodla[y] = Counter(r['zrodlo'] for r in R if r['zrodlo'] != 'pusty')
        old = json.load(open(DOCS / f'{STARE[y]}.json', encoding='utf-8'))
        n_old = sum(bool(r[1].strip()) for r in old['rows'])
        co, cn = Counter(), Counter()
        for r in old['rows']:
            co.update({old['labels'][e[2]] for e in r[2]})
        for r in R:
            cn.update({l for *_, l in r['encje']})
        pokrycie[y] = {'n': [n_old, len(rows)], 'e': {l: [co[l], cn[l]] for l in set(co) | set(cn)}}
    index = json.load(open(DOCS / 'index.json', encoding='utf-8'))
    index += [n for y in ROCZNIKI if (n := f'{STARE[y]}-pelny-przeplyw') not in index]
    (DOCS / 'index.json').write_text(json.dumps(index, ensure_ascii=False), encoding='utf-8')

    # warianty OCR tej samej osoby („Sluwacki”) schodzą się na wspólnym rekordzie BN; nazwa z kartoteki
    po_bn = {}
    for p, e in E.items():
        if e.get('bn') and P.get(p, {}).get('typ') == 'osoba':
            po_bn.setdefault(e['bn'], []).append(p)
    kanon = {p: ps[0] for ps in po_bn.values() for p in ps}
    for ps in po_bn.values():
        x = P[ps[0]]
        x['warianty'] = list(dict.fromkeys([P[p]['nazwa'] for p in ps if P[p]['nazwa'] != E[ps[0]]['nazwa']] + [w for p in ps for w in P[p]['warianty']]))
        x['nazwa'] = E[ps[0]]['nazwa']
    k = lambda p: kanon.get(p, p)
    for o in O:
        o['autorzy'], o['wspol'] = list(dict.fromkeys(map(k, o['autorzy']))), list(dict.fromkeys(map(k, o['wspol'])))
        o['o_osobach'] = list(dict.fromkeys(map(k, o.get('o_osobach', []))))
        if o.get('temat'):
            o['temat'] = k(o['temat'])
    print('sklejone warianty osób:', sum(len(ps) - 1 for ps in po_bn.values()))

    # numeracja podmiotów dla zwartych danych: tylko użyte, od najczęstszych
    used = Counter()
    for o in O:
        used.update([*o['autorzy'], *o['wspol'], *o['o_osobach'], *filter(None, [o.get('temat'), o.get('czasopismo'), o.get('wydawca')]), *o.get('miejsca', [])])
    ids = {p: i for i, (p, _) in enumerate(used.most_common())}
    T = ['osoba', 'organizacja', 'miejsce', 'czasopismo', 'temat']
    ent = []
    for p in ids:
        x, e = P[p], E.get(p, {})
        krotki = f'{int(p[5:9])}-{int(p[9:])}'  # a0000 0001 00000503 -> 1-503, stały adres na stronie
        ent.append([x['nazwa'], T.index(x['typ']), x['warianty'][:8], e.get('bn') or '', e.get('viaf') or '', e.get('wd') or '', e.get('ur') or '', e.get('zm') or '', e.get('opis') or '', krotki, int(x.get('sposob') == 'nierozpoznane' or x.get('sposob') == 'tytuł z opisu' and used[p] < 3)])
    assert len({e[9] for e in ent}) == len(ent)
    flagi = {r['id']: r['flagi'] for y in ROCZNIKI for r in load(f'rekordy_{y}')}
    encje = {r['id']: r['encje'] for y in ROCZNIKI for r in load(f'rekordy_{y}')}
    nr_opisu = {o['id']: i for i, o in enumerate(O)}
    L = sorted({l for e in encje.values() for *_, l in e})
    Z = ['gramatyka', 'model (poprawione)', 'model (potwierdzone)', 'gramatyka (niepewne)']

    def rodzaj(o):
        f = flagi[o['rid']]
        if o['typ'] == 'Book':
            return 3
        if o.get('cytuje') or o.get('utwor') or 'Review' in f or re.match(r'\W*Rec', ''.join(o['relacja'])):
            return 4
        if 'Wiersz' in f or o.get('gatunek') == 'Wiersz' and o.get('z_hasla'):
            return 1
        if 'Proza' in f or o.get('gatunek') == 'Proza' and o.get('z_hasla'):
            return 2
        return 0 if o['typ'] == 'Article' else 5
    rows, teksty = [], []
    for o in O:
        w = E.get(o['id'], {})
        # kolejność kolumn: patrz K w docs/biblioteka/app.js
        rows.append([int(o['rok']), o['nr'], rodzaj(o), ' · '.join(o['tytul']), [ids[a] for a in o['autorzy']], [ids[a] for a in o['wspol']],
                     ids[o['temat']] if o.get('temat') else -1, ids[o['czasopismo']] if o.get('czasopismo') else -1, ids[o['wydawca']] if o.get('wydawca') else -1,
                     [ids[m] for m in o.get('miejsca', [])], ', '.join(o['numer']), nr_opisu[o['cytuje']] + 1 if o.get('cytuje') else 0,
                     ' '.join(o['uwagi']), ', '.join(o['wydanie'] + o['strony']), ', '.join(o['data']), ', '.join(o['podpis']), Z.index(o['zrodlo']), int(o['id'][-4:]),
                     o.get('emisja') or '', w.get('mms') or '', w.get('gatunek') or '', nr_opisu[o['druk']] + 1 if o.get('druk') else 0,
                     o.get('utwor') or '', [ids[a] for a in o['o_osobach']], o.get('rodzaj_relacji') or ''])
        teksty.append([o['tekst'], [[a, b, L.index(l)] for a, b, l in encje[o['rid']]]])
    assert len({(r[0], r[1], r[17]) for r in rows}) == len(rows)  # adres opisu: rok-całostka-kolejny
    bib = REPO / 'docs/biblioteka/dane'
    dump(bib / 'katalog.json', {'typy': T, 'podmioty': ent, 'opisy': rows})
    dump(bib / 'teksty.json', {'etykiety': L, 'teksty': teksty})
    for f in ('graf', 'wzbogacenia'):
        with open(WYNIKI / f'{f}.ttl', 'rb') as src, gzip.open(bib / f'{f}.ttl.gz', 'wb') as dst:
            shutil.copyfileobj(src, dst)
        print(f, f"{(bib / f'{f}.ttl.gz').stat().st_size / 1e6:.1f} MB")
    trojki = {}
    for f in ('graf', 'wzbogacenia'):
        s = (WYNIKI / f'{f}.liczba').read_text() if (WYNIKI / f'{f}.liczba').exists() else '0'
        trojki[f] = int(s)
    dump(bib / 'podsumowanie.json', {'zrodla': zrodla, 'pokrycie': pokrycie, 'wzbogacenia': W['liczby'], 'trojki': trojki, 'calostki': Counter(c['rok'] for c in C),
                                            'osoby': Counter(p['sposob'] for p in P.values() if p['typ'] == 'osoba')})


if __name__ == '__main__':
    main()
