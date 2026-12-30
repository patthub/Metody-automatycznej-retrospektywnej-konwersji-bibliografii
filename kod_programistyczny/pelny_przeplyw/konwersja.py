"""Etap 1: rekordy tekstowe -> elementy opisu.

python konwersja.py            # gramatyka; rekordy niepewne trafiają do trudne/*.txt
python konwersja.py sprawdz ODCZYT.txt...   # kontrola poprawek modelu
python konwersja.py reguly ROK...   # pozostałe roczniki samymi regułami -> dane/pelny_zbior/reguly/rekordy_<rocznik>.json
python konwersja.py modele          # zastępuje reguły odczytem wytrenowanych modeli -> dane/pelny_zbior/rekordy_<rocznik>.json
python konwersja.py scal       # trudne rekordy: odczyty/*.txt modelu językowego, łatwe: odczyty_modeli.json.gz -> rekordy_<rocznik>.json
"""
import gzip
import json
import re
import sys
from collections import Counter
from multiprocessing import get_context

from graf import GATUNEK, relacja
from poprawki import Poprawki
from dane_wejsciowe import PELNY, POZOSTALE, ROCZNIKI, WYNIKI, abbreviations, load
from gramatyka import L, NUM, U, build_lexicon, parse, split_joined

def unclosed(t):
    return t.rfind('[') > max(t.rfind(c) for c in ']}') and len(t) - t.rfind('[') < 200


def ciag_dalszy(recs, i, kody):
    """Ile następnych rekordów dokańcza nawias otwarty w rekordzie `i` („… [Pow” | „Fragm.:] Podniebny egzamin. Wici nr 51”)."""
    t = recs[i]['text']
    if not unclosed(t) or kody and re.search(r'[Jj]\W*$', t):  # w skrótowych rocznikach J na końcu to zwykle źle odczytany nawias
        return 0
    for k, r in enumerate(recs[i + 1:i + 5], 1):
        t, p = r['text'], r['text'].find(']')
        if r['nr'] != recs[i]['nr'] or r['hasla'] or r['calostka'] or r.get('zob'):
            return 0
        srodek = t[:p] if p >= 0 else t
        if len(srodek) > 200 or '[' in srodek or re.search(r'\d\s?:\s?\d|\bnr\s?\d|\s[—–]\s', srodek):  # w środku jest już osobny opis
            return 0
        if p >= 0:
            return k
    return 0


NUMER = re.compile(r'\d\s?:\s?\d|\b(?:nr|z\.|s\.)\s?\d')


def nowy_opis(a, b):
    """Miejsce w `b`, od którego za domkniętym nawiasem stoi już następny opis („; z fot.]. — Grabowski T.: …”); 0 = nie ma go."""
    t, p = b['text'], b['text'].find(']')
    if p < 0 or not NUMER.search(a['text'][:a['text'].rfind('[')]):  # opis bez numeru dopiero czeka na swoje źródło
        return 0
    m = p + 1 + len(re.match(r'[\s.,;—–~-]*', t[p + 1:])[0])
    if 'encje' in b:
        return m if {'AUTOR', 'TYTUL', 'CZASOPISMO'} & {l for x, _, l in b['encje'] if x >= m - 1} else 0
    return m if re.match(rf'[„\[(]?[{U}]', t[m:]) and NUMER.search(t[m:]) else 0


def z_numerem(r):
    """Czy graf nada temu kawałkowi własny numer opisu."""
    return bool(r['encje']) and {l for *_, l in r['encje']} != {'ADNOTACJA'}


def zlacz(a, b):
    """Dwa kawałki przecięte w nawiasie -> jeden rekord; treść nawiasu to jedna adnotacja, chyba że wymienia współpracowników."""
    spoiwo = '' if b['text'].lstrip()[:1] == ';' else '. — '
    n, od, p = len(a['text'] + spoiwo), a['text'].rfind('['), b['text'].find(']')
    r = {**a, 'text': a['text'] + spoiwo + b['text'], 'flagi': list(dict.fromkeys([*a['flagi'], *b['flagi']]))}
    if 'encje' not in a:
        return r
    ea, eb = a['encje'], [[x + n, y + n, l] for x, y, l in b['encje']]
    do = n + p + 1 if p >= 0 else len(r['text'])
    wsp = {'WSPOLAUTOR', 'OZNACZENIE_RODZAJU_WSPOLPRACY'}
    if any(l in wsp and x >= od for x, _, l in ea) or any(l in wsp and y <= do for _, y, l in eb):
        r['encje'] = ea + eb
    else:
        przed = [[x, len(r['text'][:min(y, od)].rstrip(' .')) if y > od else y, l] for x, y, l in ea if x < od]
        po = [[x if x >= do else do + len(r['text'][do:y]) - len(r['text'][do:y].lstrip(' .,')), y, l] for x, y, l in eb if y > do and (x >= do or l != 'ADNOTACJA')]
        r['encje'] = [e for e in przed + [[od, do, 'ADNOTACJA']] + po if r['text'][e[0]:e[1]].strip(' .,;')]
    r['powody'] = sorted({*a['powody'], *b['powody']})
    r['zrodlo'] = next((x['zrodlo'] for x in (a, b) if x['zrodlo'].startswith('model')), 'gramatyka')
    # dołączony kawałek miał własny numer opisu: zostaje luka, żeby adresy następnych się nie przesunęły
    r['luka'] = a.get('luka', 0) + z_numerem(a) + z_numerem(b) - z_numerem(r)
    return r


def sklej(recs, kody):
    recs, out, i = list(recs), [], 0
    while i < len(recs):
        r = recs[i]
        while k := ciag_dalszy([r, *recs[i + 1:i + 5]], 0, kody):
            for b in recs[i + 1:i + k]:
                r = zlacz(r, b)
            b = recs[i + k]
            m = nowy_opis(r, b)
            if m:
                koniec = b['text'].find(']') + 1
                reszta = {**b, 'text': b['text'][m:]}
                b = {**b, 'text': b['text'][:koniec], 'flagi': []}
                if 'encje' in b:
                    reszta['encje'] = [[max(x - m, 0), y - m, l] for x, y, l in b['encje'] if y > m and reszta['text'][max(x - m, 0):y - m].strip(' .,;')]
                    b['encje'] = [[x, min(y, koniec), l] for x, y, l in b['encje'] if x < koniec and l == 'ADNOTACJA']
                recs[i + k] = reszta
                r = zlacz(r, b)
                i += k - 1
                break
            r = zlacz(r, b)
            i += k
        out.append(r)
        i += 1
    return out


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
    if year in POZOSTALE:  # trzy roczniki skleja dopiero `scal`, bo odczyty modelu odnoszą się do starych kawałków
        recs = sklej(recs, bool(POZOSTALE[year][3]))
    lex = build_lexicon([r['text'] for r in recs], [a for a, _ in abbreviations(year)])
    pelne, kody = POZOSTALE[year][2:] if year in POZOSTALE else (ROCZNIKI[year][2], year == '1977')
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
        ents, why, see = parse(r['text'], lex, pelne, kody, verse, r['otwarta'])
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


# druga część po kropce to zwykle podtytuł, a nie drugi utwór: „Rudin. Powieść”, „Serca za drutem. Wspomnienia z Sachsenhausen”
PODTYTUL = re.compile(r'(?:Powie|Opowi|Baj[ek]|Baś|Wspomn|Fragm|Poemat|Humoresk|Szkic|Komedi|Nowel|Sztuk|Dramat|Satyr|Felieton|Reporta|Obraz|Legend|Akt|Cz|Rzecz|Wesoł|Mał[ay]\s|Zes?\s|Tom|Wybór|Studi|Wiersz|Pieśń|Piosenk|Śpiew|Apel|Dalszy|Dokończ)', re.I)
NIE_CZESC = re.compile(r'(?:[TI]?ł?[łl]um|J[łl]ui?[nm]|Oprac?|Przeł|Przekł|Rys|Ilustr|Muz|Dod|Tyg|Świat Dzieci|Według|Wydawn|Przedm|Wstęp)', re.I)


def rozdziel_wyliczenie(text, a, b, gatunek, dalej=False):
    """„Twarze: Nieobecna. Augustyna. Marta” -> cztery tytuły; [] gdy to jeden tytuł. Nawiasy i cudzysłowy są nietykalne.

    `dalej`: zaraz po tym tytule stoi następny, więc „Fraszki: Dowcip rówieśnik” zaczyna się nazwą cyklu."""
    s = text[a:b]
    if re.search(r'(?:^|\s)[IVX]+\.\s', s) or s.count('(') != s.count(')') or s.count('[') != s.count(']'):
        return []
    maska = re.sub(r'\([^()]*\)|\[[^\[\]]*\]|„[^„”]*”', lambda m: 'x' * len(m[0]), s)
    ciecia = [(m.start() if m[0][0] == '.' and m[0][:2] != '..' else m.end(1), m.end())
              for m in re.finditer(rf'((?<=[^\W\d_]{{3}})\.(?!\.)|\.\.\.|[?!…]+)\s+(?=[{U}„x\d])', maska)
              if not re.fullmatch(r'(?:\[[^\]:]*\]|\([^)]*\))[\s.]*', s[m.end():])]  # „[Fragm.]” i dedykacja należą do tytułu
    kropki = any(maska[x] == '.' and maska[x:x + 2] != '..' for x, _ in ciecia)
    cz = list(zip([0] + [y for _, y in ciecia], [x for x, _ in ciecia] + [len(s)]))
    naglowek = re.match(rf'[^:.]{{3,70}}:\s+(?=[{U}„x\d])', maska[:cz[0][1]])
    if naglowek and not re.search(r'[^\W\d_]{3}', s[:naglowek.end()].split('[')[0]):  # samo „[Z tego cyklu:]”
        naglowek = None
    if not ciecia and not (dalej and naglowek):
        return []
    teksty = [s[x:y] for x, y in cz]
    if any(len(t) > (140 if k == 0 and naglowek else 70) or NIE_CZESC.match(t) or not re.search(r'[^\W\d_]{2}', t) for k, t in enumerate(teksty)):
        return []
    if len(cz) == 2 and not naglowek and not re.match(r'\[Z tego cyklu', teksty[1]) and (
            gatunek != 'Wiersz' or not kropki or PODTYTUL.match(re.sub(r'^\[[^\]]*\]\s*', '', teksty[1])) or teksty[0][0] == '['):
        return []
    if naglowek:
        n = naglowek.end()
        cz[0:1] = [(0, len(s[:n].rstrip(' :'))), (n, cz[0][1])]
    out = []
    for x, y in cz:
        m = re.match(r'(?:\[[^\]]*:\]|\d{1,2}\.)\s*(?=\S)', s[x:y])  # „[Z tego cyklu:] Sen”, „2. Łuna nad miastem”
        out.append([a + x + (m.end() if m else 0), a + y, 'TYTUL'])
    return out


def spis_zawartosci(text):
    """„Wiersze wojenne: Pióro. Rozmowa. Żart. Świt” – rekord bez źródła, same tytuły utworów z tomu."""
    m = re.match(r'[\W_]*(?:\[?[^\W\d][^:\]\[]{0,14}:\]\s*|(?:Cz\.\s?)?(?:\d{1,2}|[IVX]{1,4})[.:]\s+)?', text)
    a, b = m.end(), len(text.rstrip(' .'))
    s = re.sub(r'\([^()]*\)|\[[^\[\]]*\]', '', text[a:b])
    if re.search(rf'(?<![\w])[{U}]\.\s?[{U}][{L}]{{2}}|\s—\s|\s{{2,}}[{U}]{{3}}|\b(?:nr|s|zob|Zob|ser|Seria)\b\.?\s?\d|\d{{4}}[^)]', s) or re.search(rf'[{U}]{{4,}}', s):
        return []
    e = rozdziel_wyliczenie(text, a, b, 'Proza')
    return e if len(e) >= 4 and sum(':' in text[x:y] for x, y, _ in e) < 2 and max(y - x for x, y, _ in e[1:]) < 60 else []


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


def dokoncz(y, recs, n, klej=True):
    """Poprawki wspólne dla wszystkich roczników: źródła, relacje, wyliczenia tytułów."""
    popraw = Poprawki(y, recs)
    for r in recs:
        if r['zrodlo'] == 'gramatyka':
            r['encje'] = popraw(r['text'], r['encje'])
        r['encje'] = popraw.uklad(r['text'], r['encje'])
        if r['zrodlo'] == 'gramatyka' and r['powody']:
            r['zrodlo'] = 'gramatyka (niepewne)'
        n[r['zrodlo']] += 1
    ile = len(recs)
    if y in ROCZNIKI and klej:
        recs = sklej(recs, y == '1977')
        popraw.licznik['kawałki przecięte w nawiasie, dołączone'] = ile - len(recs)
        ile = len(recs)
    recs = [x for r in recs for x in rozetnij_relacje(r)]
    popraw.licznik['opisy wydzielone przy relacji'] = len(recs) - ile
    nr = gatunek = None
    for r in recs:
        if r['nr'] != nr:
            nr, gatunek = r['nr'], None
        m = GATUNEK.match(r['text'])
        gatunek = 'Wiersz' if m and m[1] == 'W' or 'Wiersz' in r['flagi'] else 'Proza' if m or 'Proza' in r['flagi'] else gatunek
        typy = {l for *_, l in r['encje']}
        if typy & {'AUTOR', 'RODZAJ_DZIELA_ZALEZNEGO', 'WYDAWNICTWO', 'MIEJSCE_WYDANIA'} or 'Review' in r['flagi']:
            gatunek = None
        if not r['encje'] and not r['zob']:
            r['encje'] = spis_zawartosci(r['text'])
            if r['encje']:
                r['zawartosc'] = True
                popraw.licznik['spis zawartości tomu'] += 1
        elif gatunek:
            for e in [e for e in r['encje'] if e[2] == 'TYTUL']:
                i = r['encje'].index(e)
                nowe = rozdziel_wyliczenie(r['text'], *e[:2], gatunek, r['encje'][i + 1:i + 2] and r['encje'][i + 1][2] == 'TYTUL')
                if nowe:
                    r['encje'][i:i + 1] = nowe
                    popraw.licznik['wyliczenie rozdzielone na tytuły'] += 1
    return recs, popraw.licznik


def reguly(y):
    """Rocznik spoza trójki: same reguły; rekordy z niepustym `powody` czekają na drugiego czytelnika (GLiNER)."""
    n = Counter()
    recs, licznik = dokoncz(y, convert(y), n)
    assert all(r['text'][a:b].strip() for r in recs for a, b, _ in r['encje'])
    (PELNY / 'reguly').mkdir(parents=True, exist_ok=True)
    json.dump(recs, open(PELNY / 'reguly' / f'rekordy_{y}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    print(y, dict(n), dict(licznik))


ODCZYT = {}  # tekst -> (odczyt RoBERTy, odczyt GLiNER-a) jako surowy JSON, żeby zmieścić półtora miliona w pamięci


def tak_samo(t, a, b):
    k = lambda e: {(l, re.sub(r'[\W_]', '', t[x:y]).lower()) for x, y, l, *_ in e}
    return k(a) == k(b)


def podstaw(y, recs, odczyt, adresy=False):
    """Elementy z odczytu RoBERTy; gdy GLiNER czyta rekord inaczej, rekord jest niepewny. Reszta poprawek jak przy regułach.

    `adresy`: rekord, którego nowy odczyt przesunąłby numery opisów na stronie, zostaje przy regułach."""
    n = Counter()
    for r in recs:
        para = odczyt(r)
        if not para:
            continue
        a, b = ([e for e in x if re.search(r'\w', r['text'][e[0]:e[1]])] for x in para)
        if adresy and z_numerem(r) != z_numerem({'encje': [e[:3] for e in a or b]}):
            continue
        zgodne = tak_samo(r['text'], a, b)
        r.pop('zawartosc', None)
        r.update(encje=split_numbers(r['text'], [e[:3] for e in a or b]), zrodlo='modele zgodne' if zgodne else 'modele niezgodne',
                 powody=[] if zgodne else ['dwa modele czytają ten rekord inaczej'])
    recs, licznik = dokoncz(y, recs, n, klej=False)
    znane = set()
    for r in recs:  # rekord rozcięty już przez reguły mógł zostać rozcięty ponownie
        while r['id'] in znane:
            r['id'] += 'm'
        znane.add(r['id'])
    assert all(r['text'][a:b].strip() for r in recs for a, b, _ in r['encje'])
    return recs, n, licznik


def z_modeli(y):
    recs = json.load(open(PELNY / 'reguly' / f'rekordy_{y}.json', encoding='utf-8'))
    recs, n, licznik = podstaw(y, recs, lambda r: None if r['zob'] or not r['text'].strip() else [json.loads(x) for x in ODCZYT[r['text']]])
    json.dump(recs, open(PELNY / f'rekordy_{y}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    return y, dict(n), dict(licznik)


def wczytaj_modele():
    for p in sorted((PELNY / 'teksty').glob('*.json.gz')):
        czytaj = lambda q: json.load(gzip.open(q, 'rt', encoding='utf-8'))
        a, b = (czytaj(PELNY / f'odczyt_{m}' / p.name) for m in ('roberta', 'gliner'))
        for t, x, y in zip(czytaj(p), a, b, strict=True):
            ODCZYT[t] = json.dumps(x), json.dumps(y)
    with get_context('fork').Pool(4) as pula:  # ponytail: 4 procesy ze wspólnym słownikiem odczytów; więcej zje pamięć
        for w in pula.imap_unordered(z_modeli, list(POZOSTALE), chunksize=1):
            print(*w, flush=True)


def main(argv):
    if argv[:1] == ['reguly']:
        for y in argv[1:]:
            assert y in POZOSTALE, y
            reguly(y)
        return
    if argv[:1] == ['modele']:
        wczytaj_modele()
        return
    if argv[:1] == ['sprawdz']:
        from pathlib import Path
        recs = {r['id']: r for y in ROCZNIKI for r in json.load(open(WYNIKI / f'gramatyka_{y}.json', encoding='utf-8'))}
        for p in map(Path, argv[1:]):
            good, bad = read_answers(p, recs)
            print(f'{p.name}: poprawnych {len(good)}, błędnych {len(bad)}', *bad, sep='\n  ')
        return
    if argv[:1] == ['scal']:
        modele = json.load(gzip.open(WYNIKI / 'odczyty_modeli.json.gz', 'rt', encoding='utf-8'))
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
            recs, licznik = dokoncz(y, recs, n)
            recs, n, l2 = podstaw(y, recs, lambda r: modele.get(r['text']) if r['zrodlo'] == 'gramatyka' and not r['zob'] else None, adresy=True)
            licznik += l2
            json.dump(recs, open(WYNIKI / f'rekordy_{y}.json', 'w', encoding='utf-8'), ensure_ascii=False)
            print(y, dict(n), 'odrzucone poprawki:', len(errs), dict(licznik))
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
    R = [{'nr': '1', 'text': t, 'hasla': [], 'calostka': None, 'flagi': [], 'zrodlo': 'gramatyka', 'powody': [], 'encje': align(t, e)} for t, e in (
        ('Maryśka ze Śląska. [Pow', [('TYTUL', 'Maryśka ze Śląska'), ('ADNOTACJA', '[Pow')]), ('Fragm.:] Egzamin. Wici nr 51', [('TYTUL', 'Fragm.:] Egzamin'), ('CZASOPISMO', 'Wici'), ('NUMER_CZASOPISMA', 'nr 51')]),
        ('Kot. Odra 2:3 [not', [('TYTUL', 'Kot'), ('CZASOPISMO', 'Odra'), ('NUMER_CZASOPISMA', '2:3')]), ('; z fot.]', [('ADNOTACJA', 'z fot.]')]), ('A. Odra 1:2 [polem.: B', []), ('Orka 20:5]', []))]
    x = sklej(R, False)
    assert [[r['text'][a:b] for a, b, _ in r['encje']] for r in x[:2]] == [['Maryśka ze Śląska', '[Pow. — Fragm.:]', 'Egzamin', 'Wici', 'nr 51'], ['Kot', 'Odra', '2:3', '[not; z fot.]']]
    y = sklej([{**R[2], 'nr': '2'}, {'nr': '2', 'text': '; z fot.]. — Sum. Wić nr 4', 'hasla': [], 'calostka': None, 'flagi': [], 'zrodlo': 'gramatyka', 'powody': [], 'encje': [[2, 9, 'ADNOTACJA'], [13, 16, 'TYTUL'], [18, 21, 'CZASOPISMO'], [22, 26, 'NUMER_CZASOPISMA']]}], False)
    assert [[r['text'][a:b] for a, b, _ in r['encje']] for r in y] == [['Kot', 'Odra', '2:3', '[not; z fot.]'], ['Sum', 'Wić', 'nr 4']]
    assert len(x) == 4 and [r.get('luka') for r in x] == [1, 0, None, None]
    t = 'Od 13:7, 26:6; 49:7, 9'
    assert [t[a:b] for a, b, _ in split_numbers(t, [[3, len(t), 'NUMER_CZASOPISMA']])] == ['13:7', '26:6', '49:7, 9']
    t = 'Szonert E. Kier. 28:11, [polem.:] Daniłowska J., 37:10 [odp.:] Szonert E., 38:1'
    e = [[t.index(x, od), t.index(x, od) + len(x), l] for x, l, od in (('Szonert E.', 'AUTOR', 0), ('28:11', 'NUMER_CZASOPISMA', 0), ('[polem.:]', 'RODZAJ_DZIELA_ZALEZNEGO', 0), ('Daniłowska J.', 'AUTOR', 0),
                                                                    ('37:10', 'NUMER_CZASOPISMA', 0), ('[odp.:]', 'RODZAJ_DZIELA_ZALEZNEGO', 0), ('Szonert E.', 'AUTOR', 60), ('38:1', 'NUMER_CZASOPISMA', 0))]
    x = rozetnij_relacje({'id': 'q', 'text': t, 'encje': e, 'hasla': ['H'], 'calostka': t, 'flagi': [], 'zob': None})
    assert [[r['text'][a:b] for a, b, _ in r['encje']] for r in x] == [['Szonert E.', '28:11'], ['[polem.:]', 'Daniłowska J.', '37:10'], ['[odp.:]', 'Szonert E.', '38:1']] and ''.join(r['text'] for r in x) == t
    w = lambda t, g='Wiersz': [t[a:b] for a, b, _ in rozdziel_wyliczenie(t, 0, len(t), g)]
    assert w('Twarze: Nieobecna. Augustyna. Marta') == ['Twarze', 'Nieobecna', 'Augustyna', 'Marta']
    assert w('Nowe wiersze: Rozdroże. Wysokość świtu') == ['Nowe wiersze', 'Rozdroże', 'Wysokość świtu'] and w('Jan w Oleju. Powrót. Wolność', 'Proza') == ['Jan w Oleju', 'Powrót', 'Wolność']
    assert not w('Rudin. Powieść') and not w('Epigram (Anthol. Palat. I cap. V 16)') and not w('Europo! Europo!') and not w('Na morzu. Iłum. Edward Martuszewski') and not w('Sen. Jawa', 'Proza') and not w('Oleandry i krew. [Fragm.]')
    assert w('Drwiny. [Z tego cyklu:] Towar') == ['Drwiny', 'Towar'] and w('Powrót (Łódź): 1. Świt. 2. Rano nad miastem') == ['Powrót (Łódź)', 'Świt', 'Rano nad miastem']
    t = 'Cz. 4. Fraszki i bajdy: Odpowiedź Morawskiemu. Dola piosenki. Spust w hucie'
    assert [t[a:b] for a, b, _ in spis_zawartosci(t)] == ['Fraszki i bajdy', 'Odpowiedź Morawskiemu', 'Dola piosenki', 'Spust w hucie'] and not spis_zawartosci('Biblioteka dla Wszystkich. Seria 1, nr 4a, b.')
    main(sys.argv[1:])
