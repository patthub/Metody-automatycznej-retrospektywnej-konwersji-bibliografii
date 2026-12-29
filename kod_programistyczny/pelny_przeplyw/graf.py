"""Etap 2: rekordy -> graf RDF (Schema.org + SKOS) wg modelu z rozdz. 4.4 rozprawy.

Wynik: podmioty.json (osoby, czasopisma, miejsca, wydawcy, hasła), opisy.json (opisy z odwołaniami) i graf.ttl.
Różnice wobec wcześniejszego grafu: rok i numer całostki są w URI, więc roczniki się nie zlewają,
a autor, czasopismo i miejsce to węzły, nie napisy.
"""
import json
import re
from collections import Counter, defaultdict

from rapidfuzz import fuzz, process

from dane_wejsciowe import REPO, ROCZNIKI, WYNIKI, abbreviations
from gramatyka import EMISJA, L, NUM, U, norm
from osoby import Index, initials, key, split_name

BASE = 'https://retropbl.ibl.waw.pl/'
TYP = {'osoba': ('0001', 'persons', 'schema:Person'), 'organizacja': ('0002', 'organizations', 'schema:Organization'),
       'miejsce': ('0003', 'places', 'schema:Place'), 'czasopismo': ('0004', 'journals', 'schema:Periodical'),
       'temat': ('0005', 'subjects', 'skos:Concept')}
MIEJSCA = {'Warszawa': 'wwa warszawa warsz waw wwaw', 'Kraków': 'kr krak krakow', 'Poznań': 'pozn poznan', 'Wrocław': 'wr wrocl wroclaw', 'Łódź': 'lodz ldz',
           'Lublin': 'lublin lubl lub', 'Katowice': 'kat katowice', 'Gdańsk': 'gd gdansk', 'Toruń': 'tor torun', 'Bydgoszcz': 'bydg bydgoszcz',
           'Szczecin': 'szczec szczecin', 'Białystok': 'bialyst bialystok', 'Olsztyn': 'olszt olsztyn', 'Rzeszów': 'rzesz rzeszow', 'Londyn': 'londyn london',
           'Paryż': 'paryz paris', 'Praga': 'praha praga', 'Moskwa': 'moskva moskwa', 'Kijów': 'kiiv kijow', 'Wiedeń': 'wien wieden', 'Rzym': 'roma rzym',
           'Budapeszt': 'budapest budapeszt', 'Lipsk': 'leipzig lipsk', 'Nowy Jork': 'newyork nowyjork', 'Monachium': 'munchen', 'Mediolan': 'milano',
           'Belgrad': 'beograd', 'Zagrzeb': 'zagreb', 'Sofia': 'sofija sofia', 'Bukareszt': 'bucuresti', 'Bratysława': 'bratislava', 'Berno': 'bern',
           'Petersburg': 'leningrad leningrada', 'Tel Awiw': 'telaviv telawiw', 'Hanower': 'hannover hanover', 'Wilno': 'vilnius', 'Lwów': 'lviv lvov', 'Kolonia': 'koln',
           'Bazylea': 'basel', 'Kopenhaga': 'kobenhavn copenhague', 'Turyn': 'torino', 'Florencja': 'firenze', 'Bolonia': 'bologna', 'Tokio': 'tokyo', 'Seul': 'seoul',
           'Haga': 'sgravenhage gravenhage', 'Lublana': 'ljubljana', 'Bruksela': 'brussel bruxelles', 'Zurych': 'zurich', 'Pekin': 'peitsing peking', 'Zielona Góra': 'zielgora',
           'Budziszyn': 'budysin', 'Sztokholm': 'stockholm', 'Madryt': 'madrid', 'Edynburg': 'edinburgh', 'Lejda': 'leiden', 'Swierdłowsk': 'sverdlovsk', 'Tallinn': 'tallin',
           'Ratyzbona': 'regensburg', 'Lozanna': 'lausanne', 'Frankfurt a.M': 'frankfurtam frankfurtammain', 'Ostrawa': 'ostrava', 'Bielsko-Biała': 'bielbiala'}
MIEJSCA = {k: n for n, ks in MIEJSCA.items() for k in ks.split()} | {key(n): n for n in MIEJSCA} | {'kyiv': 'Kijów', 'kiev': 'Kijów'}
BEZ_MIEJSCA = re.compile(r'[\[(]?B\.?\s?m\.', re.I)  # „B. m. w.” – bez miejsca wydania
PRODUCENT = re.compile(r'\W*(?:PRF|TWF|WFD|SFR|Zespół|Zesp\.|Zespoły Film)')


def miejscowosc(x):
    """Nazwa ujednolicona; literówki OCR („Miinchen”) po podobieństwie do znanych form."""
    k = key(x)
    if k in MIEJSCA:
        return MIEJSCA[k]
    m = process.extractOne(k, [z for z in MIEJSCA if len(z) >= 5], scorer=fuzz.ratio, score_cutoff=80) if len(k) >= 5 else None
    return MIEJSCA[m[0]] if m else x.strip(' .[]()£')
WYDAWCY = {'Państwowy Instytut Wydawniczy': 'piw', 'Czytelnik': 'czyt czytelnik czylelnik', 'Wydawnictwo Literackie': 'wl wydliterackie wydawnliterackie',
           'Nasza Księgarnia': 'nk naszaksiegarnia', 'Iskry': 'iskry', 'Pax': 'pax', 'Ossolineum': 'ossol ossolineum', 'Książka i Wiedza': 'kiw',
           'Wydawnictwo Ministerstwa Obrony Narodowej': 'mon', 'Ludowa Spółdzielnia Wydawnicza': 'lsw', 'Państwowe Wydawnictwo Naukowe': 'pwn',
           'Polskie Wydawnictwo Muzyczne': 'pwm', 'Wydawnictwo Łódzkie': 'wydlodzkie', 'Wydawnictwo Poznańskie': 'wp wydpozn', 'Śląsk': 'sl slask',
           'Gebethner i Wolff': 'gebethneriwolff giw', 'Państwowe Zakłady Wydawnictw Szkolnych': 'pzws', 'Książka': 'ksiazka', 'Wiedza': 'wiedza',
           'Wiedza Powszechna': 'wiedzapowszechna wiedzapowsz', 'Znak': 'znak', 'Wydawnictwo Lubelskie': 'wydlub', 'Wydawnictwo Morskie': 'wm wydmorskie',
           'Krajowa Agencja Wydawnicza': 'kaw', 'Wydawnictwa Artystyczne i Filmowe': 'waif', 'Wydawnictwa Szkolne i Pedagogiczne': 'wsip'}
WYDAWCY = {k: n for n, ks in WYDAWCY.items() for k in ks.split()}
TEMATYCZNE = re.compile(r'(?:ZAGADNIENI|LITERATUR|HISTORI|TEATR|FILM|RADIO|TELEWIZ|CZASOPIŚM|CZASOPISM|ANTOLOG|BIBLIOG|TEORI|KRYTYK|POEZJ|PROZA|DRAMAT|WYDAWNICTW|'
                        r'ZBIOR|PRZEKŁAD|FOLKLOR|KULTUR|JĘZYK|SZKOŁ|NAUK|KONKURS|NAGROD|ZWIĄZEK|STOWARZ|TOWARZYST|INSTYTUT|BIBLIOTEK|MUZE|FESTIWAL|ZJAZD|PISARZ|'
                        r'TWÓRCZ|OGÓLN|RÓŻN|INNE|WSPÓŁCZ|SZCZEGÓŁ|SPRAW|KSIĄŻ|CZYTEL|RELIG|EPOK|WIEK|ROMANT|STAROPOL|OŚWIEC|POZYTYW|ŻYCIE|REPERTUAR|KABARET|ESTRAD|CYRK|OPER|REPUBLIK)')


ANTYCZNI = set('aristophanes aristoteles homerus homeros plato platon sophocles sofokles euripides aeschylus aischylos horatius vergilius ovidius aesopus plautus '
                'terentius seneca moliere stendhal voltaire sappho hesiodus lucianus iuvenalis catullus klabund multatuli gomulicki'.split())


class Rejestr:
    """Podmioty z trwałym identyfikatorem, wariantami nazwy i licznikiem wystąpień."""

    def __init__(self):
        self.items, self.n = {}, Counter()

    def get(self, typ, klucz, nazwa, wariant=None, rok=None, **extra):
        k = (typ, klucz)
        if k not in self.items:
            self.n[typ] += 1
            kod, katalog, _ = TYP[typ]
            pid = f'a0000{kod}{self.n[typ]:08d}'
            self.items[k] = {'id': pid, 'typ': typ, 'nazwa': nazwa, 'warianty': Counter(), 'lata': Counter(), 'uri': f'{BASE}authorities/{katalog}/{pid}', **extra}
        p = self.items[k]
        if wariant and wariant != p['nazwa']:
            p['warianty'][re.sub(r'\s+', ' ', wariant).strip()] += 1
        if rok:
            p['lata'][rok] += 1
        for a, b in extra.items():
            p.setdefault(a, b)
        return p['id']


def source_authority():
    """Kartoteka źródeł z repozytorium: skrót i tytuł -> (tytuł, adres w katalogu BN)."""
    text = (REPO / 'dane/przetworzone_rekordy_wzorcowe/zrodla_bibliograficzne_final.ttl').read_text(encoding='utf-8')
    by_abbr, by_name = defaultdict(set), {}
    for block in text.split('a schema:CreativeWork ;')[1:]:
        name = re.search(r'schema:Name "([^"]+)"', block)
        doc = re.search(r'docid=(alma\d+)', block)
        if not name:
            continue
        e = (name[1].strip(), doc[1] if doc else None)
        for a in re.findall(r'schema:alternateName "([^"]+)"', block):
            by_abbr[norm(a)].add(e)
        if e[1] or norm(e[0]) not in by_name:
            by_name[norm(e[0])] = e
    return by_abbr, by_name


class Czasopisma:
    def __init__(self, rej):
        self.rej, (self.abbr, self.name) = rej, source_authority()
        self.own, self.names = {}, [n for n in self.name if len(n) > 6]
        for y in ROCZNIKI:
            d = {}
            for a, full in abbreviations(y):
                if norm(a) and 2 < len(full) < 90:
                    d.setdefault(norm(a), full)
            self.own[y] = d
        self.cache = {}

    def get(self, raw, year):
        core = re.sub(r'\s?\((?:Dod|dod)[^)]*\)', '', raw).strip(' .,*')
        core = re.sub(r'^\d{1,3}\s(?=[A-ZŻŚŁ])', '', core)  # doklejony numer strony
        k = norm(core)
        if not k:
            return None
        if (year, k) not in self.cache:
            own, how = self.own[year], 'wykaz'
            full = own.get(k)
            if not full and len(k) >= 5:
                m = process.extractOne(k, [x for x in own if len(x) >= 4], scorer=fuzz.ratio, score_cutoff=86)
                full, how = (own[m[0]], 'wykaz (przybliżone)') if m else (None, how)
            doc = None
            if not full and len({n for n, _ in self.abbr.get(k, ())}) == 1:
                full, doc = next(iter(self.abbr[k]))
                how = 'kartoteka'
            if not full and k in self.name:
                (full, doc), how = self.name[k], 'kartoteka'
            if full and not doc:
                e = self.name.get(norm(full))
                doc = e[1] if e else None
            if not full:  # „Brzoza Jan. Tryb. Rob.” – do skrótu przykleił się poprzedni element
                for m in re.finditer(r'[.\s]\s*(?=\w)', core):
                    x = norm(core[m.end():])
                    if len(x) > 1 and x in own and core[m.end()].isupper():
                        full, how = own[x], 'wykaz (przybliżone)'
                        break
            if full:
                full = re.split(r'\s(?:Organ|Pismo|Tygodnik i|Miesięcznik)\s', full)[0].strip(' .,*•')
                full = re.sub(r'(?<=\w{4}) y$', 'y', full)  # „Dziennik Ludow y”
                m = None if doc else process.extractOne(norm(full), self.names, scorer=fuzz.ratio, score_cutoff=90)
                if m and self.name[m[0]][1]:
                    full, doc = self.name[m[0]]
            self.cache[year, k] = (full, doc, how if full else 'nierozpoznane')
        full, doc, how = self.cache[year, k]
        return self.rej.get('czasopismo', norm(full) if full else f'{year}:{k}', full or core, raw, year, bn=doc,
                            sposob=how if full or not re.search(r'[a-ząćęłńóśźż]{4}$', core) else 'tytuł z opisu')


class Osoby:
    def __init__(self, rej):
        self.rej, self.ix = rej, {y: Index(y) for y in ROCZNIKI}
        ile = Counter(key(f.split()[0]) for ix in self.ix.values() for ps in ix.by_name.values() for _, f in ps if f.split())
        self.imiona = {w for w, n in ile.items() if len(w) > 2 and n > 1}
        slowa = Counter(w for y in ROCZNIKI for r in json.load(open(WYNIKI / f'rekordy_{y}.json', encoding='utf-8')) for w in re.findall(r'[^\W\d_]{3,}', r['text']))
        self.pospolite = {w for w, n in slowa.items() if w.islower() and n >= 3 and n >= .2 * slowa[w.capitalize()]}

    def aktualne(self, pid, nazwa, year, nr, od):
        """Czy hasło osobowe nadal obowiązuje: indeks wymienia tę całostkę albo jest tuż za nagłówkiem."""
        n = int(re.match(r'\d+', nr)[0])
        k = key(nazwa)
        jest = any(fuzz.ratio(key(a + b), k) >= 90 for a, b in self.ix[year].by_name[key(nazwa.split(',')[0])])
        return n - od <= (2 if jest else 10) or any(fuzz.ratio(key(a + b), key(nazwa)) >= 90 for a, b in self.ix[year].by_nr[n])

    def get(self, raw, year, nr, natural=False):
        n = split_name(raw, natural)
        if not n:
            return None
        sur, first, _ = n
        hit = self.ix[year].resolve(sur, first, nr)
        if hit:
            s, f, how = hit
            return self.rej.get('osoba', key(s + f), f'{s}, {f}', raw, year, sposob=how)
        full = len(key(first)) > 3 and '.' not in first
        if full and key(first.split()[0]) not in self.imiona:
            return None  # „Oliwny Ogród: …” – tytuł, nie osoba
        k = key(sur + first) if full else f'{year}:{key(sur)}|{initials(first)}'
        return self.rej.get('osoba', k, f'{sur}, {first}', raw, year, sposob='z opisu')

    def heading(self, h, year, nr):
        """Hasło WIELKIMI LITERAMI -> osoba z indeksu, instytucja, temat."""
        base = re.split(r'\s?[\[(]|\s(?:krypt|pseud|pscud|właśc|zob)\b|\s[—–-]\s', h)[0].strip(' .,*')
        k = key(base)
        letters = [c for c in base if c.isalpha()]
        if len(k) < 4 or sum(c.isupper() for c in letters) < .8 * len(letters) or re.search(r'\d:\d|\d{3}', base):
            return None  # ogon opisu wzięty za hasło
        n = int(re.match(r'\d+', nr)[0])
        near = [p for d in (0, 1, 2, 3) for p in self.ix[year].by_nr[n + d] if key(p[0]) not in ('teatr', 'zespol', 'panstwowy')]
        best = max(((fuzz.ratio(key(p[0] + p[1]), k), p) for p in near), default=(0, None))
        words = base.split()
        if best[0] >= 84 and not re.match(r'(?:ŻYCIE|TEATR|HISTORIA|LITERATURA|CZASOPI|ZAGADNIENIA|POEZJA|DRAMAT|KRYTYKA|TEORIA|FILM|RADIO)', base):
            s, f = best[1]
            return self.rej.get('osoba', key(s + f), f'{s}, {f}', base, year, sposob='indeks')
        if k in ANTYCZNI:
            return self.rej.get('osoba', k, base.capitalize(), None, year, sposob='hasło')
        if k in MIEJSCA:
            return self.rej.get('miejsce', key(MIEJSCA[k]), MIEJSCA[k], base, year)
        if re.search(r'\.\s?(?:\w+\s)*TEATR|\.\s[A-ZŻŹĆŁÓŚ]{4,}', base) and 'TEATR' in base:
            return self.rej.get('organizacja', k, base, None, year, sposob='hasło')
        if TEMATYCZNE.search(base) or base.startswith(('LIT.', 'BIBLIA', 'TEATR ', 'ZESPOŁY', 'STANY ', 'PROGRAMY', 'INSCENIZACJA', 'UKŁAD ', 'ZWIĄZEK ')) or len(words) == 1 or len(words) > 4:
            return self.rej.get('temat', k, base[0] + base[1:].lower(), None, year, sposob='hasło')
        title = [w[:1] + w[1:].lower() for w in words]
        cand = {p for p in self.ix[year].by_name[key(title[0])] if fuzz.ratio(key(p[0] + p[1]), k) > 80}
        if not cand and any(w.lower().strip('.,') in self.pospolite for w in words[1:]):  # „DZIEJE GRZECHU”, „ZESPOŁY STUDENCKIE”
            return self.rej.get('temat', k, base[0] + base[1:].lower(), None, year, sposob='hasło')
        s, f = cand.pop() if len(cand) == 1 else (title[0], ' '.join(title[1:]))
        return self.rej.get('osoba', key(s + f), f'{s}, {f}', base, year, sposob='rocznik' if cand else 'hasło')


def utwory_wlasne(opisy, podmioty, stat):
    """Pod hasłem pisarza stoją najpierw jego utwory (bez podanego autora), potem teksty o nim.

    Dział z utworami poznajemy po sąsiednich pozycjach: znaczniki [W:]/[P:] i książki ma tam 50-90% z nich, w działach o osobach prawie żadna."""
    poz = {}
    for o in opisy:
        h = o['autorzy'][0] if o.get('z_hasla') else o.get('temat')
        if h and h.startswith('a00000001'):
            poz.setdefault((o['rok'], o['cid']), (h, []))[1].append(o)
    klucze = list(poz)
    znak = [any(o.get('z_hasla') for o in poz[k][1]) for k in klucze]
    for i, k in enumerate(klucze):
        okno = [znak[j] for j in range(max(0, i - 40), min(len(klucze), i + 41)) if klucze[j][0] == k[0]]
        h, os = poz[k]
        obcy = lambda o: bool(o['podpis']) or bool(o['autorzy']) and not o.get('z_hasla')
        nazw = key(podmioty[h]['nazwa'].split(',')[0])[:5]
        o_nim = lambda o: bool(o['relacja'] or o.get('cytuje')) or any(nazw in key(t) for t in o['tytul']) or re.search(r'\[(?:fot|portr|rys|karyk|not)\.[^\]]*\b[A-ZŁŚŻ]\.\s?[A-ZŁŚŻ]\.', o['tekst']) is not None
        if sum(okno) / len(okno) < .35 or not (os[0]['tytul'] or os[0].get('z_hasla')) or obcy(os[0]) or o_nim(os[0]):
            continue
        druk = None
        for o in os:
            if obcy(o) or o_nim(o):
                druk = None
                continue
            if not o.get('z_hasla'):
                o['autorzy'], o['z_hasla'] = [h], True
                o.pop('temat', None)
                stat['utwory przypisane autorowi hasła'] += 1
            if o['tytul']:
                druk = o['id']
            elif druk and o['tekst'].lstrip()[:1] == ';':
                o['druk'] = druk


def build():
    rej = Rejestr()
    assert (miejscowosc('Miinchen'), miejscowosc('W-wa'), miejscowosc('Weimar'), miejscowosc('Bari')) == ('Monachium', 'Warszawa', 'Weimar', 'Bari')
    osoby, czas = Osoby(rej), Czasopisma(rej)
    opisy, calostki, stat, nazwy = [], {}, Counter(), {}
    for year in ROCZNIKI:
        path = WYNIKI / f'rekordy_{year}.json'
        heading, od, nr, last, journal, order = None, 0, None, None, None, Counter()
        for r in json.load(open(path, encoding='utf-8')):
            if r['nr'] != nr:
                nr, last, journal = r['nr'], None, None
                d = re.match(r'(\d+)([a-z]?)', nr)
                cid = f'b{year}0000{int(d[1]):05d}{d[2]}0000'
                real = [h for h in r['hasla'] if not re.search(r'\bzob\.', h, re.I)]
                nowe = osoby.heading(real[-1], year, nr) if real else None
                if nowe:
                    heading, od = nowe, int(d[1])
                elif heading and heading.startswith('a00000001') and not osoby.aktualne(heading, nazwy[heading], year, nr, od):
                    heading = None
                if heading and heading not in nazwy:
                    nazwy[heading] = next(p['nazwa'] for p in reversed(rej.items.values()) if p['id'] == heading)
                calostki.setdefault((year, nr), {'id': cid, 'rok': year, 'nr': nr, 'tekst': r['calostka'] or r['text'], 'haslo': heading, 'zob': []})
            c = calostki[year, nr]
            t = r['text']
            by = defaultdict(list)
            for a, b, lab in r['encje']:
                by[lab].append(re.sub(r'\s+', ' ', t[a:b]).strip())
            if r['zob']:
                c['zob'].append(r['zob'])
                stat['odsyłacze'] += 1
                continue
            if not r['encje']:
                stat['bez elementów'] += 1
                continue
            if set(by) == {'ADNOTACJA'}:
                if last:
                    last['uwagi'] += by['ADNOTACJA']
                stat['ciąg dalszy uwagi'] += 1
                continue
            order[c['id']] += 1
            o = {'id': c['id'][:-4] + f"{order[c['id']]:04d}", 'cid': c['id'], 'rid': r['id'], 'rok': year, 'nr': nr, 'zrodlo': r['zrodlo'], 'tekst': t,
                 'tytul': by['TYTUL'], 'uwagi': by['ADNOTACJA'], 'numer': by['NUMER_CZASOPISMA'], 'wydanie': by['NUMER_WYDANIA'], 'data': by['DATA_WYDANIA'],
                 'strony': by['OPIS_FIZYCZNY'], 'relacja': by['RODZAJ_DZIELA_ZALEZNEGO']}
            if by['WYDAWNICTWO'] and not by['MIEJSCE_WYDANIA'] and PRODUCENT.match(by['WYDAWNICTWO'][0]):
                by['WYDAWNICTWO'], by['DATA_WYDANIA'] = [], []  # film: producent, nie wydawca książki
                stat['filmy z producentem'] += 1
            book = by['MIEJSCE_WYDANIA'] or by['WYDAWNICTWO'] or by['OPIS_FIZYCZNY'] or by['NUMER_WYDANIA']
            o['typ'] = 'Article' if by['CZASOPISMO'] or (by['NUMER_CZASOPISMA'] and not book) else 'Book' if book else 'CreativeWork'
            if o['typ'] == 'CreativeWork' and EMISJA.search(t):
                o['emisja'] = EMISJA.search(t).group().strip(' ,')
            if by['CZASOPISMO']:
                journal = czas.get(by['CZASOPISMO'][-1], year)
                o['czasopismo'] = journal
            elif o['typ'] == 'Article' and journal and t.lstrip().startswith(';'):
                o['czasopismo'], o['czasopismo_z_poprzedniego'] = journal, True
            o['autorzy'] = [p for p in (osoby.get(x, year, nr) for x in by['AUTOR']) if p]
            o['podpis'] = [x for x in by['AUTOR'] if not split_name(x)]
            o['wspol'] = [p for p in (osoby.get(x, year, nr, True) for x in by['WSPOLAUTOR']) if p]
            review = 'Review' in r['flagi'] or re.match(r'\W*Re[co]', ''.join(by['RODZAJ_DZIELA_ZALEZNEGO']))
            first = c.get('pierwszy')
            h = heading and next((x for x in (heading,) if x.startswith('a00000001')), None)
            own_work = re.match(r'[\[/£f({]{0,2}(?:W|P|Pr)\s?:', re.sub(r'^\d+[a-z]?\s?[.,-]\s*', '', t)) or {'Wiersz', 'Proza'} & set(r['flagi'])
            if h and not by['AUTOR'] and (own_work or (last and last.get('z_hasla') and t.lstrip()[:1] == ';' and not review) or (not last and o['typ'] == 'Book')):
                o['autorzy'], o['z_hasla'] = [h], True
            elif heading:
                o['temat'] = heading
            if first and (review or c.get('recenzje')) and o['typ'] == 'Article':
                o['cytuje'], c['recenzje'] = first, True
            if by['MIEJSCE_WYDANIA']:
                o['miejsca'] = []
                for x in by['MIEJSCE_WYDANIA']:
                    for y in re.split(r'\s?[—–,]\s?|(?<=[a-złńóż]{3})\s?-\s?(?=[A-ZŁ])', x):
                        k = key(y)
                        if len(k) > 1 and not BEZ_MIEJSCA.match(y.strip()):
                            name = miejscowosc(y)
                            o['miejsca'].append(rej.get('miejsce', key(name), name, y, year))
            m = by['WYDAWNICTWO'] and re.match(r'(.*?)\s?(?:19\d\d(?:/\d\d)?\s)?(nr\s?\d.*)', by['WYDAWNICTWO'][0])
            if m:  # „Łódź Teatr. 1946/47 nr 3” – czasopismo z miastem w tytule, nie wydawca
                o['typ'], o['numer'] = 'Article', [m[2]] + o['numer'] + o['strony']
                o['czasopismo'] = journal = czas.get(f"{' '.join(by['MIEJSCE_WYDANIA'])} {m[1]}", year)
                o['strony'], o['miejsca'] = [], []
            elif by['WYDAWNICTWO']:
                x = by['WYDAWNICTWO'][0]
                name = WYDAWCY.get(key(x), x.strip(' .,'))
                if key(name):
                    o['wydawca'] = rej.get('organizacja', key(name), name, x, year, sposob='wydawca')
            c.setdefault('pierwszy', o['id'])
            opisy.append(o)
            last = o
            stat[o['typ']] += 1
    # „Szydłowski R.” bez trafienia w indeksie: ta sama osoba, jeśli w całym zbiorze pasuje dokładnie jedna
    pelne = defaultdict(set)
    for (t, _), p in rej.items.items():
        if t == 'osoba' and p['sposob'] != 'z opisu' and ',' in p['nazwa']:
            a, b = p['nazwa'].split(', ', 1)
            pelne[key(a), initials(b)[:1]].add(p['id'])
    swap, by_id = {}, {p['id']: p for p in rej.items.values()}
    for (t, k), p in list(rej.items.items()):
        if t == 'osoba' and p['sposob'] == 'z opisu':
            a, b = p['nazwa'].split(', ', 1)
            c = pelne.get((key(a), initials(b)[:1]), ())
            if len(c) == 1 and len(key(b)) <= 3:
                q = by_id[next(iter(c))]
                if len(initials(b)) < 2 or initials(b)[1:2] == initials(q['nazwa'].split(', ')[1])[1:2]:
                    swap[p['id']] = q['id']
                    q['warianty'] += p['warianty']
                    q['lata'] += p['lata']
                    del rej.items[t, k]
    for o in opisy:
        o['autorzy'], o['wspol'] = [swap.get(x, x) for x in o['autorzy']], [swap.get(x, x) for x in o['wspol']]
    stat['osoby połączone między rocznikami'] = len(swap)
    utwory_wlasne(opisy, {p['id']: p for p in rej.items.values()}, stat)
    podmioty = {p['id']: {**p, 'warianty': [w for w, _ in p['warianty'].most_common(12)], 'lata': dict(p['lata'])} for p in rej.items.values()}
    return opisy, list(calostki.values()), podmioty, stat


def lit(s, lang=None):
    s = s.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n').replace('\r', '').replace('\t', ' ')
    return f'"{s}"' + (f'@{lang}' if lang else '')


def node(uri, cls, props):
    node.trojki = getattr(node, 'trojki', 0) + 1 + sum(len(set(v)) for _, v in props if v)
    lines = [f'<{uri}> a {cls}'] + [f'    {p} {", ".join(dict.fromkeys(v))}' for p, v in props if v]
    return ' ;\n'.join(lines) + ' .\n'


PREFIX = '@prefix schema: <http://schema.org/> .\n@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n\n'


def serialize(opisy, calostki, podmioty, path):
    bib = lambda i: f'<{BASE}bibliographic/{i}>'
    aut = lambda i: f"<{podmioty[i]['uri']}>"
    parts = defaultdict(list)
    for o in opisy:
        parts[o['cid']].append(bib(o['id']))
    known = {(c['rok'], c['nr']): c['id'] for c in calostki}
    with open(path, 'w', encoding='utf-8') as f:
        f.write(PREFIX)
        for y in ROCZNIKI:
            name = f'Polska Bibliografia Literacka za rok {y}' + (', część II' if y == '1977' else '')
            f.write(node(f'{BASE}bibliographic/b{y}000000000000000', 'schema:Periodical', [('schema:name', [lit(name, 'pl')]), ('schema:alternateName', [lit(f'PBL {y}')])]))
        for c in calostki:
            f.write(node(f"{BASE}bibliographic/{c['id']}", 'schema:Collection', [
                ('schema:isPartOf', [bib(f"b{c['rok']}000000000000000")]), ('schema:position', [lit(c['nr'])]), ('schema:text', [lit(c['tekst'], 'pl')]),
                ('schema:about', [aut(c['haslo'])] if c['haslo'] else []), ('schema:hasPart', parts[c['id']]),
                ('schema:citation', [bib(known[c['rok'], z]) for z in c['zob'] if (c['rok'], z) in known])]))
        for o in opisy:
            f.write(node(f"{BASE}bibliographic/{o['id']}", 'schema:' + o['typ'], [
                ('schema:name', [lit(x, 'pl') for x in o['tytul']]), ('schema:author', [aut(x) for x in o['autorzy']] + [lit(x) for x in o['podpis']]),
                ('schema:contributor', [aut(x) for x in o['wspol']]), ('schema:about', [aut(o['temat'])] if o.get('temat') else []),
                ('schema:isPartOf', [bib(o['cid'])] + ([aut(o['czasopismo'])] if o.get('czasopismo') else [])),
                ('schema:pagination', [lit(x) for x in o['numer']]), ('schema:bookEdition', [lit(x) for x in o['wydanie']]),
                ('schema:numberOfPages', [lit(x) for x in o['strony']]),
                ('schema:datePublished', [lit(x.strip(' []')) for x in o['data']] or ([lit(o['rok'])] if o['typ'] != 'CreativeWork' else [])),
                ('schema:locationCreated', [aut(x) for x in o.get('miejsca', [])]), ('schema:publisher', [aut(o['wydawca'])] if o.get('wydawca') else []),
                ('schema:citation', [bib(o['cytuje'])] if o.get('cytuje') else []), ('schema:abstract', [lit(x, 'pl') for x in o['uwagi']]),
                ('schema:text', [lit(o['tekst'], 'pl')])]))
        for p in podmioty.values():
            concept = p['typ'] == 'temat'
            f.write(node(p['uri'], TYP[p['typ']][2], [('skos:prefLabel' if concept else 'schema:name', [lit(p['nazwa'], 'pl')]),
                                                     ('skos:altLabel' if concept else 'schema:alternateName', [lit(x) for x in p['warianty']]),
                                                     ('schema:identifier', [lit(p['id'])])]))


if __name__ == '__main__':
    opisy, calostki, podmioty, stat = build()
    for name, obj in (('opisy', opisy), ('calostki', calostki), ('podmioty', podmioty)):
        json.dump(obj, open(WYNIKI / f'{name}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    serialize(opisy, calostki, podmioty, WYNIKI / 'graf.ttl')
    (WYNIKI / 'graf.liczba').write_text(str(node.trojki))
    ids = [o['id'] for o in opisy] + [c['id'] for c in calostki]
    assert len(ids) == len(set(ids)), 'powtórzone identyfikatory'
    print(dict(stat), 'całostek', len(calostki))
    print('podmioty', {t: (sum(p['typ'] == t for p in podmioty.values()), dict(Counter(p.get('sposob') for p in podmioty.values() if p['typ'] == t))) for t in TYP})
