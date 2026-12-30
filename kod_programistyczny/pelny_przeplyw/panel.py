"""Etap 4: dane dla biblioteki docs/biblioteka/ i trzech zbiorów w przeglądarce docs/index.html."""
import gzip
import json
import re
import shutil
from collections import Counter, defaultdict

from rapidfuzz import fuzz

from dane_wejsciowe import REPO, ROCZNIKI, WYNIKI

DOCS = REPO / 'docs/data'
STARE = {'1946': '1946', '1959': '1959', '1977': '1977-czII'}
FLAGI = {'Wiersz': 'wiersz', 'Proza': 'proza', 'Review': 'recenzja'}


def dump(path, obj):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(obj, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print(path.relative_to(REPO), f'{path.stat().st_size / 1e6:.1f} MB')


def polozenie(calosc, fragmenty):
    """Miejsce każdego fragmentu w tekście całostki [(od, do) | None]; porównuje same litery i cyfry, bo odstępy i kreski bywają wyrównane."""
    znaki = lambda t: [(c.lower(), i) for i, c in enumerate(t) if c.isalnum()]
    z = znaki(calosc)
    s, out, od = ''.join(c[0] for c, _ in z), [], 0
    for t in fragmenty:
        f = ''.join(c[0] for c, _ in znaki(t))
        i = s.find(f, od) if f else -1
        i = s.find(f) if f and i < 0 else i
        j = i + len(f)
        if i < 0 and len(f) > 7:  # w opisie poprawiono nawiasy zepsute przez OCR („fPow.J” to „[Pow.]”)
            m = fuzz.partial_ratio_alignment(f, s, score_cutoff=80) if len(f) <= len(s) else None
            i, j = (m.dest_start, m.dest_end) if m else (-1, -1)
            if m:  # dosuń brzegi do początku i końca fragmentu
                x, y = s.find(f[:6], max(0, i - 8), i + 14), s.find(f[-6:], max(i, j - 14), j + 14)
                i, j = x if x >= 0 else i, y + 6 if y >= 0 else j
        if i < 0:
            out.append(None)
            continue
        a, b = z[i][1], z[j - 1][1] + 1
        przed, po = re.match(r'\W*', t.strip())[0], re.search(r'\W*$', t.strip())[0]  # nawias i kropka z brzegów fragmentu
        out.append((a - len(przed) if przed and calosc[:a].endswith(przed) else a, b + len(po) if calosc.startswith(po, b) else b))
        od = j
    return out


def calostki(C, O, rekordy):
    """Dosłowny tekst całostek: {rok: {numer: [hasło, numer całostki z tym hasłem, tekst, {kolejny numer opisu: [od, do]}]}}"""
    wg, haslo, wynik, bez = defaultdict(list), {}, defaultdict(dict), 0
    for o in O:
        wg[o['cid']].append(o)
    for y, R in rekordy.items():
        for r in R:
            if r['hasla']:
                haslo[y, r['nr']] = ' / '.join(r['hasla'])
    ost = None
    for c in C:
        k = c['rok'], c['nr']
        if k in haslo:
            ost = c
        h = ost if ost and ost['rok'] == c['rok'] and (k in haslo or c['haslo'] and c['haslo'] == ost['haslo']) else None
        os = wg[c['id']]
        # fragmenty z osobną numeracją (9001…) leżą między pozostałymi, więc nie mogą przesuwać punktu, od którego szukamy
        p = [polozenie(c['tekst'], [o['tekst']])[0] if int(o['id'][-4:]) > 9000 else x for o, x in zip(os, polozenie(c['tekst'], [o['tekst'] if int(o['id'][-4:]) < 9000 else '' for o in os]))]
        bez += sum(x is None for x in p)
        wynik[c['rok']][c['nr']] = [haslo[h['rok'], h['nr']] if h else '', h['nr'] if h else '', c['tekst'], {int(o['id'][-4:]): x for o, x in zip(os, p) if x}]
    print('opisy bez miejsca w tekście całostki:', bez, 'z', len(O))
    return wynik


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
    Z = ['gramatyka', 'model (poprawione)', 'model (potwierdzone)', 'gramatyka (niepewne)', 'modele zgodne', 'modele niezgodne']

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
    for y, d in calostki(C, O, {y: load(f'rekordy_{y}') for y in ROCZNIKI}).items():
        dump(bib / f'calostki-{y}.json', d)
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
    assert polozenie('1. Kot. Wić 2:3. — Pies.', ['Kot. Wić 2:3', 'Pies.', 'Kot', 'Lis']) == [(3, 15), (19, 24), (3, 6), None]
    assert polozenie('9. [W:] Kot', ['[W:] Kot']) == [(3, 11)]
    assert polozenie('9. Śmiech Sary fLe rire de SaraJ. Pax. — Rec.: K.', ['Śmiech Sary [Le rire de Sara]. Pax'])[0][0] == 3
    main()
