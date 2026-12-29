"""Etap 1: rekordy tekstowe -> elementy opisu.

python konwersja.py            # gramatyka; rekordy niepewne trafiają do trudne/*.txt
python konwersja.py sprawdz ODCZYT.txt...   # kontrola poprawek modelu
python konwersja.py scal       # dołącza odczyty modelu z odczyty/*.txt i zapisuje rekordy_<rocznik>.json
"""
import json
import re
import sys
from collections import Counter

from graf import relacja
from poprawki import Poprawki
from dane_wejsciowe import ROCZNIKI, WYNIKI, abbreviations, load
from gramatyka import L, NUM, U, build_lexicon, parse, split_joined

def unclosed(t):
    return t.rfind('[') > max(t.rfind(c) for c in ']}') and len(t) - t.rfind('[') < 200


def records(year):
    """Rekordy po rozcięciu sklejonych opisów, z numerem całostki i kontekstem poprzednika."""
    prev, nr = '', None
    for r in load(year):
        parts = split_joined(r['text'])
        for k, (a, b) in enumerate(parts):
            raw = r['text'][a:b]
            t = raw.strip()
            m = re.match(rf'(\d{{1,5}}[a-z]?)\s?\.\s+(?=[{U}\[„])', t) if k else None
            own = None
            if m and r['nr'] <= int(re.match(r'\d+', m[1])[0]) <= r['nr'] + 60:
                own, t = m[1], t[m.end():]
            if k == 0:
                nr = str(r['nr'])
            nr = own or nr
            yield {'id': r['id'] + (f'-{k}' if k else ''), 'nr': nr, 'text': t, 'hasla': r['hasla'] if k == 0 else [],
                   'calostka': r['calostka'] if r['pierwszy'] and k == 0 else None, 'flagi': r['flagi'] if k == 0 else [],
                   'otwarta': t.startswith(';') and unclosed(prev)}
            prev = t


def convert(year):
    recs = list(records(year))
    lex = build_lexicon([r['text'] for r in recs], [a for a, _ in abbreviations(year)])
    verse, nr = False, None
    for r in recs:
        if r['nr'] != nr:
            verse, nr = False, r['nr']
        if re.match(r'[\[/£f({]{0,2}W\s?:', r['text']) or 'Wiersz' in r['flagi']:
            verse = True
        elif re.match(r'[\[/£f({]{0,2}Pr?\s?:', r['text']) or {'Review', 'Proza'} & set(r['flagi']):
            verse = False
        if not re.search(rf'[{U}{L}]{{2}}|\d', r['text']):
            r.update(encje=[], powody=[], zob=None, zrodlo='pusty')
            continue
        ents, why, see = parse(r['text'], lex, ROCZNIKI[year][2], year == '1977', verse, r['otwarta'])
        r.update(encje=[list(e) for e in ents], powody=sorted(set(why)), zob=see, zrodlo='gramatyka')
    return recs


def align(text, spans):
    """[(kod, fragment)] w kolejności -> encje znakowe; błąd, gdy fragmentu nie ma w tekście."""
    pos, out = 0, []
    for label, frag in spans:
        i = text.find(frag, pos)
        if i < 0:
            raise ValueError(f'brak fragmentu {frag!r}')
        out.append([i, i + len(frag), label])
        pos = i + len(frag)
    return out


KODY = dict(zip('AWRTCNEMPDFZQ', ['AUTOR', 'WSPOLAUTOR', 'OZNACZENIE_RODZAJU_WSPOLPRACY', 'TYTUL', 'CZASOPISMO', 'NUMER_CZASOPISMA', 'NUMER_WYDANIA',
                                  'MIEJSCE_WYDANIA', 'WYDAWNICTWO', 'DATA_WYDANIA', 'OPIS_FIZYCZNY', 'ADNOTACJA', 'RODZAJ_DZIELA_ZALEZNEGO']))
KOD = {v: k for k, v in KODY.items()}
NA_PLIK = 230


def flat(t):
    return re.sub(r'\s', ' ', t)  # długość bez zmian, więc indeksy zostają ważne


def split_numbers(text, ents):
    """„13:7, 26:6; 49:7” to trzy numery (tak dzieli gramatyka); „nr 1, 2, 5” i „189:1, 5” zostają całe."""
    out = []
    for a, b, l in ents:
        start = a
        for m in re.finditer(r'\s*[,;]\s*(?=\d+(?:[/—–-]\d+)?\s?:\s?\d)', text[a:b]) if l == 'NUMER_CZASOPISMA' else ():
            if ':' in text[start:a + m.start()]:
                out.append([start, a + m.start(), l])
                start = a + m.end()
        out.append([start, b, l])
    return out


def rozetnij_relacje(r):
    """„Szonert E. Kier. 28:11, [polem.:] Daniłowska J., 37:10” to dwa opisy połączone relacją (reguły podziału z rozdz. 3.3.1)."""
    out, tresc = [r], {'AUTOR', 'TYTUL', 'CZASOPISMO', 'NUMER_CZASOPISMA'}
    for a, b, l in list(r['encje']):
        t, od = out[-1], sum(len(x['text']) for x in out[:-1])
        a -= od
        if l != 'RODZAJ_DZIELA_ZALEZNEGO' or not relacja('', [r['text_caly' if 'text_caly' in r else 'text'][a + od:b]]):
            continue
        przed, po = [e for e in t['encje'] if e[1] <= a], [e for e in t['encje'] if e[0] >= a]
        if tresc & {e[2] for e in przed} and tresc & {e[2] for e in po}:
            r.setdefault('text_caly', r['text'])
            out.append({**r, 'id': f"{r['id']}r{len(out)}", 'text': t['text'][a:], 'encje': [[x - a, y - a, z] for x, y, z in po], 'hasla': [], 'calostka': None, 'flagi': [], 'zob': None})
            t['text'], t['encje'] = t['text'][:a], przed
    for x in out:
        x.pop('text_caly', None)
    return out


def draft(r):
    short = lambda f: f if len(f) <= 60 else f'{f[:25]}…{f[-20:]}'
    return ' ¦ '.join(f"{KOD[l]}={short(flat(r['text'][a:b]))}" for a, b, l in r['encje']) or '-'


def read_answers(path, recs):
    """Plik poprawek -> ({id: encje}, [błędy])."""
    good, bad = {}, []
    for line in path.read_text(encoding='utf-8').splitlines():
        if not line.strip() or line.startswith('#'):
            continue
        rid, sep, body = line.partition(' ~ ')
        rid = rid.strip()
        try:
            if not sep or rid not in recs:
                raise ValueError('nieznany identyfikator albo brak „ ~ ”')
            spans = []
            for part in ([] if body.strip() == '-' else body.split('¦')):
                code, eq, frag = part.strip().partition('=')
                if not eq or code not in KODY or not frag.strip():
                    raise ValueError(f'zły element {part!r}')
                if len(frag) > 40 and '…' in frag and frag.strip() not in flat(recs[rid]['text']):  # skrót „początek…koniec”
                    x, _, z = frag.strip().partition('…')
                    t = flat(recs[rid]['text'])
                    i = t.find(x)
                    j = t.find(z, i + len(x)) if i >= 0 else -1
                    frag = t[i:j + len(z)] if j >= 0 else frag
                spans.append((KODY[code], frag.strip()))
            good[rid] = align(flat(recs[rid]['text']), spans)
        except ValueError as e:
            bad.append(f'{rid}: {e}')
    return good, bad


def main(argv):
    if argv[:1] == ['sprawdz']:
        from pathlib import Path
        recs = {r['id']: r for y in ROCZNIKI for r in json.load(open(WYNIKI / f'gramatyka_{y}.json', encoding='utf-8'))}
        for p in map(Path, argv[1:]):
            good, bad = read_answers(p, recs)
            print(f'{p.name}: poprawnych {len(good)}, błędnych {len(bad)}', *bad, sep='\n  ')
        return
    if argv[:1] == ['scal']:
        for y in ROCZNIKI:
            recs = json.load(open(WYNIKI / f'gramatyka_{y}.json', encoding='utf-8'))
            by = {r['id']: r for r in recs}
            n, errs = Counter(), []
            for p in sorted((WYNIKI / 'trudne').glob(f'{y}_*.txt')):
                out = WYNIKI / 'odczyty' / p.name
                if not out.exists():
                    continue
                good, bad = read_answers(out, by)
                errs += bad
                for line in p.read_text(encoding='utf-8').splitlines():
                    if line.startswith(y):
                        by[line.split(' ~ ')[0]]['zrodlo'] = 'model (potwierdzone)'
                for b in bad:
                    if b.split(':')[0] in by:
                        by[b.split(':')[0]]['zrodlo'] = 'gramatyka'
                for rid, e in good.items():
                    by[rid].update(encje=split_numbers(by[rid]['text'], e), zrodlo='model (poprawione)')
            popraw = Poprawki(y, recs)
            for r in recs:
                if r['zrodlo'] == 'gramatyka':
                    r['encje'] = popraw(r['text'], r['encje'])
                r['encje'] = popraw.uklad(r['text'], r['encje'])
                if r['zrodlo'] == 'gramatyka' and r['powody']:
                    r['zrodlo'] = 'gramatyka (niepewne)'
                n[r['zrodlo']] += 1
            ile = len(recs)
            recs = [x for r in recs for x in rozetnij_relacje(r)]
            popraw.licznik['opisy wydzielone przy relacji'] = len(recs) - ile
            json.dump(recs, open(WYNIKI / f'rekordy_{y}.json', 'w', encoding='utf-8'), ensure_ascii=False)
            print(y, dict(n), 'odrzucone poprawki:', len(errs), dict(popraw.licznik))
        return
    for d in ('trudne', 'odczyty'):
        (WYNIKI / d).mkdir(parents=True, exist_ok=True)
    for y in ROCZNIKI:
        recs = convert(y)
        assert all(r['text'][a:b].strip() for r in recs for a, b, _ in r['encje'])
        hard = [r for r in recs if r['powody']]
        json.dump(recs, open(WYNIKI / f'gramatyka_{y}.json', 'w', encoding='utf-8'), ensure_ascii=False)
        for i in range(0, len(hard), NA_PLIK):
            with open(WYNIKI / 'trudne' / f'{y}_{i // NA_PLIK:02d}.txt', 'w', encoding='utf-8') as f:
                for r in hard[i:i + NA_PLIK]:
                    f.write(f"{r['id']} ~ {flat(r['text'])}\n   {draft(r)}\n")
        print(y, 'rekordów', len(recs), 'niepewnych', len(hard), f'{len(hard) / len(recs):.1%}', 'znaków', sum(len(r['text']) for r in hard))


if __name__ == '__main__':
    t = 'Od 13:7, 26:6; 49:7, 9'
    assert [t[a:b] for a, b, _ in split_numbers(t, [[3, len(t), 'NUMER_CZASOPISMA']])] == ['13:7', '26:6', '49:7, 9']
    t = 'Szonert E. Kier. 28:11, [polem.:] Daniłowska J., 37:10 [odp.:] Szonert E., 38:1'
    e = [[t.index(x, od), t.index(x, od) + len(x), l] for x, l, od in (('Szonert E.', 'AUTOR', 0), ('28:11', 'NUMER_CZASOPISMA', 0), ('[polem.:]', 'RODZAJ_DZIELA_ZALEZNEGO', 0), ('Daniłowska J.', 'AUTOR', 0),
                                                                    ('37:10', 'NUMER_CZASOPISMA', 0), ('[odp.:]', 'RODZAJ_DZIELA_ZALEZNEGO', 0), ('Szonert E.', 'AUTOR', 60), ('38:1', 'NUMER_CZASOPISMA', 0))]
    x = rozetnij_relacje({'id': 'q', 'text': t, 'encje': e, 'hasla': ['H'], 'calostka': t, 'flagi': [], 'zob': None})
    assert [[r['text'][a:b] for a, b, _ in r['encje']] for r in x] == [['Szonert E.', '28:11'], ['[polem.:]', 'Daniłowska J.', '37:10'], ['[odp.:]', 'Szonert E.', '38:1']] and ''.join(r['text'] for r in x) == t
    main(sys.argv[1:])
