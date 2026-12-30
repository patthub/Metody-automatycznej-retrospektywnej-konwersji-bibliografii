"""Etap 2: rekordy -> graf RDF (Schema.org + SKOS) wg modelu z rozdz. 4.4 rozprawy.

python graf.py          # trzy roczniki -> dane/trzy_roczniki
python graf.py pelny    # cały zbiór -> dane/pelny_zbior (plik na tom, liczone równolegle)

Wynik: podmioty.json (osoby, czasopisma, miejsca, wydawcy, hasła), opisy.json (opisy z odwołaniami) i graf.ttl.
Różnice wobec wcześniejszego grafu: rok i numer całostki są w URI, więc roczniki się nie zlewają,
a autor, czasopismo i miejsce to węzły, nie napisy.
"""
import gzip
import json
import re
import sys
from collections import Counter, defaultdict
from functools import lru_cache
from multiprocessing import Pool

from rapidfuzz import fuzz, process

from dane_wejsciowe import PELNY, REPO, ROCZNIKI, WSZYSTKIE, WYNIKI, kody, pelne_imiona, rekordy
from gramatyka import EMISJA, L, NUM, U, norm
from nazwy import DOPISANE, MIEJSCA_OCR, NIE_MIEJSCE, NIE_OSOBA, SAMODZIELNE, Skroty, czysta_nazwa, instytucja, temat, wydawca
from osoby import IDEM, Index, initials, key, split_name, SURNAME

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
# relacje zależności wg rozprawy (rozdz. 1.2 i 3.3.1): opis łączy się z tym, po którym stoi
RELACJE = {'polem': 'Polemika', 'odp': 'Odpowiedź', 'nawiąz': 'Nawiązanie', 'sprost': 'Sprostowanie', 'omów': 'Omówienie'}
RELACJA = re.compile(r'[\W_]*(?:[a-zJ£]{1,2}(?=[a-z]{4}))??(' + '|'.join(RELACJE) + r')', re.I)
ROK_W_SKROCIE = re.compile(r'[^\W\d]\s?\(?([4-7]\d)(?:/([4-7]\d))?\)?$')
GATUNEK = re.compile(r'[\W_f]{0,4}(?:\d+[a-z]?\s?[.,-]\s*)?[\[/£f({]{0,2}(W|P|Pr)\s?:')


def relacja(text, etykiety):
    """Rodzaj relacji z etykiety albo z małej litery na początku opisu („; sprost., 285:27”)."""
    for x in [*etykiety, re.sub(r'^[;\s]*', '', text)[:12] if re.match(r'[\W_]*(?:' + '|'.join(RELACJE) + r')\w{0,3}\s?[.:,]', text) else '']:
        m = RELACJA.match(x)
        if m:
            return RELACJE[m[1].lower()]


PRODUCENT = re.compile(r'\W*(?:PRF|TWF|WFD|SFR|Zespół|Zesp\.|Zespoły Film)')


@lru_cache(maxsize=None)
def miejscowosc(x):
    """Nazwa ujednolicona; literówki OCR („Miinchen”) po podobieństwie do znanych form."""
    x = re.sub(r'^[\W_]+|(?<=\w)\W*\d[\W\d]*$|[\W_]+$', '', x)  # „/Ostrołęka?”, „Kwa 50”
    k = key(x)
    if k[-1:] == 'j' and (k[:-1] in MIEJSCA or k[:-1] in MIEJSCA_OCR):  # „Kr.J”, „Wwąj”: nawias odczytany jako j
        k = k[:-1]
    if not k or k in NIE_MIEJSCE:
        return None
    if k in MIEJSCA_OCR:
        return MIEJSCA_OCR[k]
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


NUMERY = WYNIKI / 'identyfikatory.json'


class Rejestr:
    """Podmioty z trwałym identyfikatorem, wariantami nazwy i licznikiem wystąpień."""

    def __init__(self, sciezka=NUMERY):
        self.items, self.pewny = {}, True
        # numery nadane w poprzednich przebiegach; bez tego każda poprawka reguł przesuwałaby adresy podmiotów
        self.numery = json.load(open(sciezka, encoding='utf-8')) if sciezka and sciezka.exists() else {}
        self.n = {t: max(x.values()) for t, x in self.numery.items()}

    def get(self, typ, klucz, nazwa, wariant=None, rok=None, **extra):
        k = (typ, klucz)
        if k not in self.items:
            nr = self.numery.setdefault(typ, {}).get(klucz)
            if nr is None:
                nr = self.numery[typ][klucz] = self.n[typ] = self.n.get(typ, 0) + 1
            kod, katalog, _ = TYP[typ]
            pid = f'a0000{kod}{nr:08d}'
            self.items[k] = {'id': pid, 'typ': typ, 'nazwa': nazwa, 'warianty': Counter(), 'lata': Counter(), 'pewne': 0, 'uri': f'{BASE}authorities/{katalog}/{pid}', **extra}
        p = self.items[k]
        p['pewne'] += self.pewny
        if wariant and wariant != p['nazwa']:
            p['warianty'][re.sub(r'\s+', ' ', wariant).strip()] += 1
        if rok:
            p['lata'][rok] += 1
        for a, b in extra.items():
            p.setdefault(a, b)
        return p['id']


class RejestrTomu(Rejestr):
    """Rejestr jednego tomu liczonego osobno: zamiast numeru w identyfikatorze stoi klucz, numery nadaje dopiero scalenie."""

    def __init__(self):
        super().__init__(None)

    def get(self, typ, klucz, nazwa, *a, **k):
        super().get(typ, klucz, nazwa, *a, **k)
        self.items[typ, klucz]['id'] = i = f'a0000{TYP[typ][0]}|{klucz}'
        return i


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


def wspolne_kody(wykazy):
    """Kody, które w co najmniej trzech wykazach znaczą to samo („ŻL”, „TgKl”) – na wypadek, gdy skan wykazu danego tomu je zgubił."""
    ile, out = defaultdict(Counter), {}
    for w in wykazy:
        for k, t in w.items():
            ile[k][t] += 1
    for k, c in ile.items():
        t, n = c.most_common(1)[0]
        zgodne = sum(v for x, v in c.items() if fuzz.ratio(norm(x), norm(t)) >= 80 or norm(t) in norm(x))
        if n >= 2 and zgodne >= max(3, .9 * sum(c.values())):
            out[k] = t
    return out


class Czasopisma:
    def __init__(self, rej, lata=ROCZNIKI, wspolne=None):
        self.wspolne = wspolne or {}
        self.rej, (self.abbr, self.name) = rej, source_authority()
        self.own, self.names = {y: Skroty(y) for y in lata}, [n for n in self.name if len(n) > 6]
        self.cache = {}

    def get(self, raw, year):
        core = re.sub(r'\s?\((?:Dod|dod)[^)]*\)', '', raw).strip(' .,*')
        core = re.sub(r'^\d{1,3}\s(?=[A-ZŻŚŁ])', '', core)  # doklejony numer strony
        if kody(year) and year != '1977':  # „ŻW54”, „Jut70/71”: rok nie należy do kodu
            rok = kody(year) if isinstance(kody(year), str) else r'\(?[4-8]\d(?:/[4-8]\d)?\)?'
            core = re.sub(rf'(?<=\w)(?:{rok})$', '', core) or core
            if not isinstance(kody(year), str) and core not in self.own[year].scisle:  # „Pan (DzŁ)50”, „Pł54^55”, „Płcz52/ 53”
                core = re.sub(r'(?<=[^\W\d_][\w).])\s?[(/^ ]*[4-8]\d(?:[/^ ]+[4-8]\d)?\)?$', '', core) or core
            if year == '1950-51':  # „KCodzSl”, „EKrakSO”: 51 i 50 odczytane jako litery
                core = re.sub(r'(?<=\w)[S5][O0lI1]$', '', core)
        ogon = re.search(r'\.\s?(\w+)$', core)
        if kody(year) and ogon and ogon[1] in self.own[year].scisle:  # „Kucharski K. GR”: kodem jest tylko ostatni człon
            core = ogon[1]
        k = norm(core)
        if not re.search(r'[^\W\d_]', k):  # „/53”, „^5”: sam rok albo śmieć OCR
            return None
        m = re.match(r'Progr\.?\s?(?=T)|Pg(?=T)', core)
        if m:  # programy teatralne nie mają w wykazie osobnych skrótów
            return self.rej.get('czasopismo', f'{year}:{k}', 'Program teatru: ' + core[m.end():], raw, year, sposob='program teatru')
        scisle = self.own[year].scisle.get(core)
        ck = (year, core if scisle else k)
        if ck not in self.cache:
            own, how = self.own[year].znane, 'wykaz'
            full = scisle or self.own[year].tytul(core)
            if not full and not (k in self.name or k in self.abbr):
                full = self.own[year].blisko(core)
                how = 'wykaz (przybliżone)' if full else how
            if not full and len(k) >= 5 and not re.fullmatch(rf'[{U}][{L}]+', core):  # całe słowo („Gromada”) to raczej inny tytuł niż błąd OCR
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
            if not full and kody(year):
                full = next((self.wspolne[x] for x in (core, *(re.sub(r'(?<=\w)[1Il]', z, core) for z in 'lI'), core.replace('Ł', 'L')) if x in self.wspolne), None)
                how = 'wykaz innych roczników' if full else how
            if not full:  # „Brzoza Jan. Tryb. Rob.” – do skrótu przykleił się poprzedni element
                for m in list(re.finditer(r'[.\s]\s*(?=\w)', core))[::-1 if kody(year) else 1]:
                    x = norm(core[m.end():])
                    if len(x) > 1 and x in own and core[m.end()].isupper():
                        full, how = own[x], 'wykaz (przybliżone)'
                        break
            if full:
                full = full.strip(' .,*•')
                m = None if doc or full in DOPISANE.get(year, {}).values() else process.extractOne(norm(full), self.names, scorer=fuzz.ratio, score_cutoff=97 if 'niwersytet' in full else 90)
                if m and self.name[m[0]][1]:
                    full, doc = self.name[m[0]]
            self.cache[ck] = (full, doc, how if full else 'nierozpoznane')
        full, doc, how = self.cache[ck]
        return self.rej.get('czasopismo', norm(full) if full else k if len(k) > 5 else f'{year}:{k}', full or core, raw, year, bn=doc,
                            sposob=how if full or not re.search(r'[a-ząćęłńóśźż]{4}$', core) else 'tytuł z opisu')


class Osoby:
    def __init__(self, rej, lata=ROCZNIKI, slownik=None):
        self.rej, self.ix = rej, {y: Index(y) for y in lata}
        self.imiona, self.pospolite = slownik or self.slownik(map(self.liczniki, lata))

    @staticmethod
    def liczniki(year):
        return (Counter(key(f.split()[0]) for ps in Index(year).by_name.values() for _, f in ps if f.split()),
                Counter(w for r in rekordy(year) for w in re.findall(r'[^\W\d_]{3,}', r['text'])))

    @staticmethod
    def slownik(liczniki):
        ile, slowa = Counter(), Counter()
        for a, b in liczniki:
            ile.update(a)
            slowa.update(b)
        return {w for w, n in ile.items() if len(w) > 2 and n > 1}, {w for w, n in slowa.items() if w.islower() and n >= 3 and n >= .2 * slowa[w.capitalize()]}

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
        if full and key(first.split()[0]) not in self.imiona and (natural or len(first.split()) > 1 or len(sur) < 4 or key(sur) not in self.ix[year].by_name or key(sur) in self.imiona or {sur.lower(), first.lower()} & self.pospolite or sur.startswith('Nasz')):
            return None  # „Oliwny Ogród: …” – tytuł, nie osoba
        k = key(sur + first) if full else f'{year}:{key(sur)}|{initials(first)}'
        return self.rej.get('osoba', k, f'{sur}, {first}', raw, year, sposob='z opisu')

    def malzenstwo(self, raw, year, nr):
        """„K. i W. Chabasińscy” -> dwie osoby, jeśli indeks zna obie formy."""
        m = re.match(rf'([{U}])\. i ([{U}])\. ({SURNAME})$', raw.strip(' .,;:'))
        if not m:
            return []
        s = re.sub(r'(?<=[sc])cy$', 'ki', m[3])  # -scy, -ccy
        s = re.sub(r'(?<=dz)cy$', 'ki', re.sub(r'siowie$', 'ś', s) if s.endswith('siowie') else re.sub(r'owie$', '', s))
        out = []
        for i in m[1], m[2]:
            hit = [h for x in ([s, s[:-1] + 'a'] if s.endswith('ki') else [s, s + 'owa']) if (h := self.ix[year].resolve(x, i + '.', nr))]
            hit.sort(key=lambda h: h[2] != 'indeks')
            if hit:
                a, f, how = hit[0]
                out.append(self.rej.get('osoba', key(a + f), f'{a}, {f}', raw, year, sposob=how))
        return out

    def heading(self, h, year, nr):
        """Hasło WIELKIMI LITERAMI -> [osoba z indeksu | instytucja | temat], dwie osoby przy haśle wspólnym; None = to nie hasło."""
        h = re.sub(r'\)\s?(?=SEUD)', '[', re.sub(r'\s\.\s', ' ', h)).replace('TE ITR', 'TEATR')
        h = re.sub(r'Ł[ÓO]D[TŻŹZ]\s+TEATR', 'ŁÓDŹ. TEATR', h)
        h = re.sub(rf'^([{U}]+) - (?=[{U}]{{3}})', r'\1-', h)  # „ALUCHNA - EMELIANOW MARTA”
        base = re.split(r'\s?[\[(]|\s(?:krypt|p?seud|pscud|właśc|zob)\b|\s[—–-]\s', h)[0].strip(' .,*')
        k = key(base)
        letters = [c for c in base if c.isalpha()]
        if len(k) < 4 or sum(c.isupper() for c in letters) < .8 * len(letters) or re.search(r'\d:\d|\d{3}', base):
            return None  # ogon opisu wzięty za hasło
        if k in ('inni', 'ywww'):
            return []  # podział wewnątrz działu, bez własnego hasła
        if k in SAMODZIELNE:
            return [self.rej.get('osoba', key(SAMODZIELNE[k]), SAMODZIELNE[k], None, year, sposob='hasło')]
        para = [x.split() for x in base.split(',')]
        if len(para) > 1 and all(2 <= len(x) <= 4 and len(x[0]) > 2 and x[0][-1] != '.' for x in para) and any(key(x[1]) in self.imiona for x in para) and key(para[0][0]) not in MIEJSCA and not NIE_OSOBA.search(base.title()):
            return [p for x in para for p in self.heading(' '.join(x), year, nr) or []]
        n = int(re.match(r'\d+', nr)[0])
        near = [p for d in (0, 1, 2, 3) for p in self.ix[year].by_nr[n + d] if key(p[0]) not in ('teatr', 'zespol', 'panstwowy')]
        words = base.split()
        title = [w[:1] + w[1:].lower() for w in words]
        s, f = czysta_nazwa(title[0], ' '.join(title[1:])) if len(words) > 1 else (title[0], '')
        ks = key(s + f)
        haslo = lambda t: [self.rej.get('temat', key(t), t, None, year, sposob='hasło')]
        if key(words[0]) in MIEJSCA and words[0][-1] == ',':
            return haslo(instytucja(base))  # „GDAŃSK, GDYNIA, SOPOT”
        if NIE_OSOBA.search(' '.join(title)) or re.match(r'(?:ŻYCIE|TEATR|HISTORIA|LITERA|CZASOPI|ZAGADNIENIA|POEZJA|DRAMAT|KRYTYKA|TEORIA|FILM|RADIO|BIBLIA|UTERATURA)', base):
            if re.search(r'\w[.,-]+\s?(?:\S+\s)*[„]?(?:TEAT|KABARET|ZESPÓŁ|SCENA|STUDIO|CYRK|ESTRADA|INSTYTUT)', base) or re.match(r'(?:STUDIO|TEATR|INSTYTUT|KLUB) ', base) and k not in ('teatrpolskiegoradia', 'teatrtelewizji', 'teatrifilm') and len(words) < 9:
                t = instytucja(base)
                return [self.rej.get('organizacja', key(t), t, base, year, sposob='hasło')]
            return haslo(temat(base))
        best = max(((fuzz.ratio(key(p[0] + p[1]), ks), p) for p in near), default=(0, None))
        if best[0] >= 84:
            s, f = best[1]
            return [self.rej.get('osoba', key(s + f), f'{s}, {f}', base, year, sposob='indeks')]
        if k in ANTYCZNI:
            return [self.rej.get('osoba', k, base.capitalize(), None, year, sposob='hasło')]
        if k in MIEJSCA:
            return [self.rej.get('miejsce', key(MIEJSCA[k]), MIEJSCA[k], base, year)]
        if re.search(r'\.\s?(?:\w+\s)*TEATR|\.\s[A-ZŻŹĆŁÓŚ]{4,}', base) and 'TEATR' in base:
            t = instytucja(base)
            return [self.rej.get('organizacja', key(t), t, base, year, sposob='hasło')]
        if len(words) > 4 and any(key(w) in self.imiona for w in words[1:]) and not TEMATYCZNE.search(base) and not any(w.lower().strip('.,') in self.pospolite for w in words if len(w) > 3):
            return [self.rej.get('osoba', key(s + f), f'{s}, {f}', base, year, sposob='hasło')]
        if TEMATYCZNE.search(base) or base.startswith(('LIT.', 'ZESPOŁY', 'STANY ', 'PROGRAMY', 'INSCENIZACJA', 'UKŁAD ', 'ZWIĄZEK ')) or len(words) == 1 or len(words) > 4:
            return haslo(temat(base))
        cand = {p for p in self.ix[year].by_name[key(s)] if fuzz.ratio(key(p[0] + p[1]), ks) > 80}
        if not cand and any(w.lower().strip('.,') in self.pospolite for w in words[1:]):  # „DZIEJE GRZECHU”, „ZESPOŁY STUDENCKIE”
            return haslo(temat(base))
        s, f = cand.pop() if len(cand) == 1 else (s, f)
        return [self.rej.get('osoba', key(s + f), f'{s}, {f}', base, year, sposob='rocznik' if cand else 'hasło')]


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
        obcy = lambda o: bool(o['podpis'] or o.get('utwor')) or bool(o['autorzy']) and not o.get('z_hasla')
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
                o['autorzy'], o['z_hasla'] = [h, *o.pop('o_osobach', [])], True
                o.pop('temat', None)
                stat['utwory przypisane autorowi hasła'] += 1
            if o['tytul']:
                druk = o['id']
            elif druk and o['tekst'].lstrip()[:1] == ';':
                o['druk'] = druk


def omawiany_utwor(text, ents):
    """„Fredro Aleksander: Zemsta. Rec. t.: Brzoza Jan. Odra nr 3”: pozycja, od której zaczyna się opis recenzji (0 = brak)."""
    e = sorted(ents)
    for i, (a, b, l) in enumerate(e):
        if l in ('CZASOPISMO', 'NUMER_CZASOPISMA'):
            return 0
        dalej = [x[2] for x in e[i + 1:]]
        przed = [x[2] for x in e[:i]]
        if 'TYTUL' in przed and 'CZASOPISMO' in [l, *dalej]:
            if l == 'RODZAJ_DZIELA_ZALEZNEGO' and re.match(r'\W*(?:Re[ce]|Rcc)', text[a:b]) or re.search(r'\b(?:Re[ce]|Rc)c?\.\s?(?:[tf]\w*\.?)?\s?:?\s*$', text[e[i - 1][1]:a]):
                return a
            if l == 'AUTOR' and 'AUTOR' in przed and przed[-1] == 'TYTUL' and dalej[:1] == ['CZASOPISMO']:
                return a
    return 0


def scal_wydawcow(rej, blok=lambda n: ''):
    """Rzadkie zapisy wydawcy („E. Kuthan”, „E. Kuthana”) do najczęstszego podobnego; zwraca {stary id: nowy id}."""
    w = sorted((x for x in rej.items.items() if x[1].get('sposob') == 'wydawca'), key=lambda x: -sum(x[1]['lata'].values()))
    bloki, swap = defaultdict(dict), {}
    for k, p in w:
        n = key(p['nazwa'])
        duze = bloki[blok(n)]
        m = process.extractOne(n, list(duze), scorer=fuzz.ratio, score_cutoff=90) if len(n) >= 7 else None
        if m:
            q = duze[m[0]]
            swap[p['id']] = q['id']
            q['warianty'][p['nazwa']] += 1
            q['warianty'] += p['warianty']
            q['lata'] += p['lata']
            q['pewne'] += p['pewne']
            del rej.items[k]
        else:
            duze[n] = p
    return swap


def odczytaj(lata, rej, osoby, czas):
    """Rekordy podanych tomów -> (opisy, całostki, statystyka) z odwołaniami do rejestru."""
    assert (miejscowosc('Miinchen'), miejscowosc('W-wa'), miejscowosc('Weimar'), miejscowosc('Bari')) == ('Monachium', 'Warszawa', 'Weimar', 'Bari')
    assert (miejscowosc('Wwąj'), miejscowosc('/Ostrołęka?'), miejscowosc('Weimar 50'), miejscowosc('50')) == ('Warszawa', 'Ostrołęka', 'Weimar', None)
    opisy, calostki, stat, nazwy = [], {}, Counter(), {}
    for year in lata:
        rok = year if year in ROCZNIKI else re.sub(r'-[12]$', '', year)  # części jednego rocznika mają wspólną numerację
        heading, druga, od, nr, last, journal, order = None, [], 0, None, None, None, Counter()
        glowny = autor = gatunek = None  # w obrębie całostki: ostatni opis niezależny, ostatni podany autor, wiersz/proza
        for r in rekordy(year):
            rej.pewny = True
            if r['nr'] != nr:
                nr, last, journal, glowny, autor, gatunek = r['nr'], None, None, None, None, None
                d = re.match(r'(\d+)([a-z]?)', nr)
                cid = f'b{rok[:4]}0000{int(d[1]):05d}{d[2]}0000'
                real = [h for h in r['hasla'] if not re.search(r'\bzob\.', h, re.I)]
                if len(real) > 1 and 'TEATR' in real[-2] and ' ' not in real[-1].strip():  # „TEATR ATENEUM IM. S.” | „JARACZA”
                    real[-1] = f'{real[-2]} {real[-1]}'
                nowe = osoby.heading(real[-1], year, nr) if real else None
                if nowe is not None:
                    heading, druga, od = nowe[0] if nowe else None, nowe[1:], int(d[1])
                elif heading and heading.startswith('a00000001') and not osoby.aktualne(heading, nazwy[heading], year, nr, od):
                    heading, druga = None, []
                if heading and heading not in nazwy:
                    nazwy[heading] = next(p['nazwa'] for p in reversed(rej.items.values()) if p['id'] == heading)
                calostki.setdefault((year, nr), {'id': cid, 'rok': rok, 'nr': nr, 'tekst': r['calostka'] or r['text'], 'haslo': heading, 'zob': []})
            c = calostki[year, nr]
            t = r['text']
            rej.pewny = r['zrodlo'] not in ('gramatyka (niepewne)', 'modele niezgodne')
            od_rec = omawiany_utwor(t, r['encje'])
            by, dziela = defaultdict(list), [(a, b, lab) for a, b, lab in r['encje'] if a < od_rec and lab in ('AUTOR', 'TYTUL')]
            for a, b, lab in r['encje']:
                if a < od_rec:
                    continue
                x = re.sub(r'\s+', ' ', t[a:b]).strip()
                m = re.match(rf'\[({SURNAME} [^\],]+), ({SURNAME} [^\],]+)\](.*)$', x) if lab == 'AUTOR' else None
                by[lab] += [f'[{m[1]}]{m[3]}', f'[{m[2]}]{m[3]}'] if m else [x]  # „[Pragier A., Zahorska S.] Pandora”
            if r['zob']:
                c['zob'].append(r['zob'])
                stat['odsyłacze'] += 1
                continue
            if not r['encje'] and (rej.pewny or year in ROCZNIKI):
                stat['bez elementów'] += 1
                continue
            if set(by) == {'ADNOTACJA'}:
                if last:
                    last['uwagi'] += by['ADNOTACJA']
                stat['ciąg dalszy uwagi'] += 1
                continue
            wydzielony = 'r' in r['id'] or 'zawartosc' in r  # osobna numeracja, żeby adresy pozostałych opisów się nie zmieniły
            order[c['id'], wydzielony] += 1
            nr_opisu = order[c['id'], wydzielony]
            order[c['id'], wydzielony] += r.get('luka', 0)
            by['AUTOR'] = [x for x in by['AUTOR'] if '(' not in x or ')' in x or osoby.get(x, year, nr)]  # „Świat Dzieci (dod”
            if not by['TYTUL'] and pelne_imiona(year):  # „Nasze Warszawskie Zoo” wzięte za osobę
                by['TYTUL'] = [x for x in by['AUTOR'] if x[0].isalpha() and split_name(x) and '.' not in x and not osoby.get(x, year, nr)]
                by['AUTOR'] = [x for x in by['AUTOR'] if x not in by['TYTUL']]
            o = {'id': c['id'][:-4] + f"{nr_opisu + 9000 * wydzielony:04d}", 'cid': c['id'], 'rid': r['id'], 'rok': rok, 'nr': nr, 'zrodlo': r['zrodlo'], 'tekst': t,
                 'tytul': by['TYTUL'], 'uwagi': by['ADNOTACJA'], 'numer': by['NUMER_CZASOPISMA'], 'wydanie': by['NUMER_WYDANIA'], 'data': by['DATA_WYDANIA'],
                 'strony': by['OPIS_FIZYCZNY'], 'relacja': by['RODZAJ_DZIELA_ZALEZNEGO']}
            if not rej.pewny:
                o['niepewny'] = r['powody']
                stat['niepewne'] += 1
            elif r['zrodlo'].startswith('model ('):
                o['trudny'] = r['powody']
            if dziela:
                o['utwor'] = re.sub(r'\s+', ' ', t[min(a for a, _, _ in dziela):max(b for _, b, _ in dziela)]).strip(' .')
                o['o_osobach'] = [p for p in (osoby.get(t[a:b], year, nr) for a, b, lab in dziela if lab == 'AUTOR') if p]
                stat['recenzje z nazwanym utworem'] += 1
            rel = relacja(t, by['RODZAJ_DZIELA_ZALEZNEGO'])
            if by['CZASOPISMO'] and year == '1977' and not by['DATA_WYDANIA']:  # „RkL(74)”, „Sg76/77”: rocznik czasopisma
                m = ROK_W_SKROCIE.search(by['CZASOPISMO'][-1])
                o['data'] = [f'19{m[1]}' + (f'/{m[2]}' if m[2] else '')] if m else []
            elif by['CZASOPISMO'] and kody(year) and not by['DATA_WYDANIA']:
                x = by['CZASOPISMO'][-1]
                m = re.search(rf'(?:{kody(year)})$', x) if isinstance(kody(year), str) else re.search(r'[^\W\d]\s?\(?([4-8]\d)(?:/([4-8]\d))?\)?$', x)
                o['data'] = [] if not m else [year[:3] + m[0][-1]] if isinstance(kody(year), str) else [f'19{m[1]}' + (f'/{m[2]}' if m[2] else '')]
            if last and last['typ'] == 'Book' and t.lstrip()[:1] == ';' and not by['CZASOPISMO'] and not by['TYTUL'] and re.match('ss', ''.join(by['NUMER_CZASOPISMA'])):
                by['OPIS_FIZYCZNY'], by['NUMER_CZASOPISMA'] = by['NUMER_CZASOPISMA'] + by['OPIS_FIZYCZNY'], []  # „; ss. 500” – następny tom
                o['strony'], o['numer'] = by['OPIS_FIZYCZNY'], []
            if by['WYDAWNICTWO'] and not by['MIEJSCE_WYDANIA'] and PRODUCENT.match(by['WYDAWNICTWO'][0]):
                by['WYDAWNICTWO'], by['DATA_WYDANIA'] = [], []  # film: producent, nie wydawca książki
                stat['filmy z producentem'] += 1
            book = by['MIEJSCE_WYDANIA'] or by['WYDAWNICTWO'] or by['OPIS_FIZYCZNY'] or by['NUMER_WYDANIA']
            o['typ'] = 'Article' if by['CZASOPISMO'] or (by['NUMER_CZASOPISMA'] and not book) else 'Book' if book else 'CreativeWork'
            if o['typ'] == 'CreativeWork' and EMISJA.search(t):
                o['emisja'] = EMISJA.search(t).group().strip(' ,')
            if by['CZASOPISMO']:
                skrot = [(a, b) for a, b, lab in r['encje'] if lab == 'CZASOPISMO'][-1]
                m = re.search(r'(?:Cl\.|M[lł]\.|K\.)\s?$', t[:skrot[0]])  # „Cl. ¦ Demokr.”: pierwszy człon skrótu poza oznaczeniem
                pelny = m and norm(t[m.start():skrot[1]]) in czas.own[year].znane
                journal = czas.get(t[m.start():skrot[1]] if pelny else by['CZASOPISMO'][-1], year)
                o['czasopismo'] = journal
            elif o['typ'] == 'Article' and journal and (t.lstrip().startswith(';') or rel):
                o['czasopismo'], o['czasopismo_z_poprzedniego'] = journal, True
            o['autorzy'] = [p for p in (osoby.get(x, year, nr) for x in by['AUTOR']) if p]
            o['podpis'] = [x for x in by['AUTOR'] if not osoby.get(x, year, nr)]
            if IDEM.match(t) and not o['autorzy']:
                o['autorzy'], o['podpis'], by['AUTOR'] = [autor] if autor else [], [] if autor else ['[Id.]'], ['Id.']
                stat['[Id.] zastąpione autorem' if autor else '[Id.] bez autora'] += 1
            elif by['AUTOR']:
                autor = o['autorzy'][0] if len(o['autorzy']) == 1 and not o['podpis'] else None
            o['wspol'] = [p for x in by['WSPOLAUTOR'] for p in osoby.malzenstwo(x, year, nr) or [osoby.get(x, year, nr, True)] if p]
            review = 'Review' in r['flagi'] or bool(dziela) or re.match(r'\W*(?:Re[co]|Rcc)', ''.join(by['RODZAJ_DZIELA_ZALEZNEGO']))
            first = c.get('pierwszy')
            h = heading and next((x for x in (heading,) if x.startswith('a00000001')), None)
            own_work = re.match(r'[\[/£f({]{0,2}(?:W|P|Pr)\s?:', re.sub(r'^\d+[a-z]?\s?[.,-]\s*', '', t)) or {'Wiersz', 'Proza'} & set(r['flagi'])
            if h and not by['AUTOR'] and (own_work or (last and last.get('z_hasla') and t.lstrip()[:1] == ';' and not review) or (not last and o['typ'] == 'Book')):
                o['autorzy'], o['z_hasla'] = [h, *druga], True
            elif heading:
                o['temat'] = heading
                if druga:
                    o['o_osobach'] = [*o.get('o_osobach', []), *druga]
            if first and (review or c.get('recenzje')) and o['typ'] == 'Article':
                o['cytuje'], c['recenzje'] = first, True
            cel = last and (last['id'] if rel == 'Odpowiedź' else glowny)
            if rel and cel:
                o['cytuje'], o['rodzaj_relacji'] = cel, rel
                stat[f'relacja: {rel.lower()}'] += 1
            m = GATUNEK.match(t)
            gatunek = 'Wiersz' if m and m[1] == 'W' or 'Wiersz' in r['flagi'] else 'Proza' if m or 'Proza' in r['flagi'] else gatunek
            if by['AUTOR'] or review or rel or o['typ'] == 'Book':
                gatunek = None
            elif gatunek and o['tytul']:
                o['gatunek'] = gatunek  # znacznik obowiązuje do końca wyliczenia: „W: Kolęda. DzB 305:5. — Medium. DzB 132:5”
            if not rel:
                glowny = o['id']
            if by['MIEJSCE_WYDANIA']:
                o['miejsca'] = []
                for x in by['MIEJSCE_WYDANIA']:
                    for y in re.split(r'\s?[—–,]\s?|(?<=[a-złńóż]{3})\s?-\s?(?=[A-ZŁ])', x):
                        k = key(y)
                        if len(k) > 1 and not BEZ_MIEJSCA.match(y.strip()):
                            name = miejscowosc(y)
                            if name:
                                o['miejsca'].append(rej.get('miejsce', key(name), name, y, year))
            m = by['WYDAWNICTWO'] and re.match(r'(.*?)\s?(?:19\d\d(?:/\d\d)?\s)?(nr\s?\d.*)', by['WYDAWNICTWO'][0])
            if m:  # „Łódź Teatr. 1946/47 nr 3” – czasopismo z miastem w tytule, nie wydawca
                o['typ'], o['numer'] = 'Article', [m[2]] + o['numer'] + o['strony']
                o['czasopismo'] = journal = czas.get(f"{' '.join(by['MIEJSCE_WYDANIA'])} {m[1]}", year)
                o['strony'], o['miejsca'] = [], []
            elif by['WYDAWNICTWO']:
                x = by['WYDAWNICTWO'][0]
                name = WYDAWCY.get(key(x)) or WYDAWCY.get(key(wydawca(x)), wydawca(x))
                if key(name):
                    o['wydawca'] = rej.get('organizacja', key(name), name, x, year, sposob='wydawca')
            c.setdefault('pierwszy', o['id'])
            opisy.append(o)
            last = o
            stat[o['typ']] += 1
    return opisy, list(calostki.values()), stat


def polacz_osoby(rej):
    """„Szydłowski R.” bez trafienia w indeksie: ta sama osoba, jeśli w całym zbiorze pasuje dokładnie jedna; {stare id: nowe id}."""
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
                    q['pewne'] += p['pewne']
                    del rej.items[t, k]
    return swap


POLA = 'autorzy', 'wspol', 'o_osobach', 'miejsca'  # listy podmiotów w opisie


def podmien(opisy, f):
    for o in opisy:
        for x in POLA:
            if o.get(x):
                o[x] = [f(i) for i in o[x]]
        for x in 'wydawca', 'czasopismo', 'temat':
            if o.get(x):
                o[x] = f(o[x])


def zamknij(rej, sciezka):
    podmioty = {p['id']: {**p, 'warianty': [w for w, _ in p['warianty'].most_common(12)], 'lata': dict(p['lata'])} for p in rej.items.values()}
    assert all(len(x) == len(set(x.values())) for x in rej.numery.values()), 'powtórzone numery podmiotów'
    json.dump(rej.numery, open(sciezka, 'w', encoding='utf-8'), ensure_ascii=False, indent=0, sort_keys=True)
    return podmioty


def build():
    rej = Rejestr()
    opisy, calostki, stat = odczytaj(ROCZNIKI, rej, Osoby(rej), Czasopisma(rej))
    swap = polacz_osoby(rej)
    stat['osoby połączone między rocznikami'] = len(swap)
    swap |= scal_wydawcow(rej)
    podmien(opisy, lambda i: swap.get(i, i))
    utwory_wlasne(opisy, {p['id']: p for p in rej.items.values()}, stat)
    return opisy, calostki, zamknij(rej, NUMERY), stat


# --- cały zbiór: tomy równolegle, wspólny rejestr na końcu ---
def _tom(a):
    year, slownik, wspolne = a
    rej = RejestrTomu()
    opisy, calostki, stat = odczytaj([year], rej, Osoby(rej, [year], slownik), Czasopisma(rej, [year], wspolne))
    json.dump([opisy, calostki], open(PELNY / f'graf_{year}.tmp', 'w', encoding='utf-8'), ensure_ascii=False)
    return year, rej.items, stat


def _zapis_tomu(a):
    year, ids, podm = a
    tmp = PELNY / f'graf_{year}.tmp'
    opisy, calostki = json.load(open(tmp, encoding='utf-8'))
    stat = Counter()
    podmien(opisy, ids.__getitem__)
    for c in calostki:
        c['haslo'] = c['haslo'] and ids[c['haslo']]
    utwory_wlasne(opisy, podm, stat)
    json.dump(opisy, open(PELNY / f'opisy_{year}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    json.dump(calostki, open(PELNY / f'calostki_{year}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    node.trojki = 0
    serialize(opisy, calostki, podm, PELNY / f'graf_{year}.ttl.gz', [year], z_podmiotami=False)
    tmp.unlink()
    i = [o['id'] for o in opisy] + [c['id'] for c in calostki]
    return year, stat, node.trojki, i


def pelny():
    with Pool(6) as pool:
        slownik = Osoby.slownik(pool.imap_unordered(Osoby.liczniki, WSZYSTKIE))
        wspolne = wspolne_kody(Skroty(y).scisle for y in WSZYSTKIE)
        tomy = pool.map(_tom, [(y, slownik, wspolne) for y in WSZYSTKIE], chunksize=1)
        numery = PELNY / 'identyfikatory.json'
        rej, stat, ids, tytuly = Rejestr(numery if numery.exists() else NUMERY), Counter(), {}, defaultdict(Counter)  # zaczyna od numerów opublikowanej biblioteki
        for year, items, s in tomy:
            stat += s
            ids[year] = m = {}
            for (typ, klucz), p in items.items():
                m[p['id']] = rej.get(typ, klucz, p['nazwa'], **{k: v for k, v in p.items() if k not in ('id', 'typ', 'nazwa', 'warianty', 'lata', 'pewne', 'uri')})
                q = rej.items[typ, klucz]
                if typ in ('czasopismo', 'osoba'):
                    czysta = typ == 'czasopismo' or re.fullmatch(r"[^\W\d_][\w\s,.'’-]*[\w.]", p['nazwa'])
                    tytuly[typ, klucz][p['nazwa']] += (1 if typ == 'czasopismo' else sum(p['lata'].values())) if czysta else 0
                q['pewne'] += p['pewne'] - 1
                q['warianty'] += p['warianty']
                q['lata'] += p['lata']
                if q.get('sposob') == 'z opisu' != p.get('sposob'):
                    q['sposob'] = p['sposob']
        for k, c in tytuly.items():  # „Zycie Literackie”, „Sadkowski, Wacław’”: wygrywa zapis z największej liczby tomów, u osób – najczęstszy
            rej.items[k]['nazwa'] = c.most_common(1)[0][0]
        swap = polacz_osoby(rej)
        stat['osoby połączone między rocznikami'] = len(swap)
        swap |= scal_wydawcow(rej, lambda n: n[:1])  # ponytail: porównanie w obrębie pierwszej litery, inaczej czas rośnie z kwadratem
        podmioty = zamknij(rej, numery)
        zad = []
        for y in WSZYSTKIE:
            m = {a: swap.get(b, b) for a, b in ids[y].items()}
            zad.append((y, m, {i: {'nazwa': podmioty[i]['nazwa'], 'uri': podmioty[i]['uri']} for i in m.values()}))
        trojki, widziane = {}, set()
        for y, s, n, i in pool.imap(_zapis_tomu, zad):
            stat += s
            trojki[y] = n
            assert len(i) == len(set(i)) and not widziane & set(i), f'powtórzone identyfikatory: {y}'
            widziane |= set(i)
    json.dump(podmioty, open(PELNY / 'podmioty.json', 'w', encoding='utf-8'), ensure_ascii=False)
    node.trojki = 0
    serialize([], [], podmioty, PELNY / 'graf_podmioty.ttl.gz', [])
    trojki['podmioty'] = node.trojki
    json.dump({'trojki': trojki, 'razem': sum(trojki.values()), 'opisy': stat}, open(PELNY / 'graf.liczby.json', 'w', encoding='utf-8'), ensure_ascii=False, indent=1)
    print(dict(stat), 'trójek', sum(trojki.values()))
    print('podmioty', {t: (sum(p['typ'] == t for p in podmioty.values()), 'tylko niepewne', sum(p['typ'] == t and not p['pewne'] for p in podmioty.values())) for t in TYP})


def lit(s, lang=None):
    s = s.replace('\\', '\\\\').replace('"', '\\"').replace('\n', '\\n').replace('\r', '').replace('\t', ' ')
    return f'"{s}"' + (f'@{lang}' if lang else '')


def node(uri, cls, props):
    node.trojki = getattr(node, 'trojki', 0) + 1 + sum(len(set(v)) for _, v in props if v)
    lines = [f'<{uri}> a {cls}'] + [f'    {p} {", ".join(dict.fromkeys(v))}' for p, v in props if v]
    return ' ;\n'.join(lines) + ' .\n'


PREFIX = '@prefix schema: <http://schema.org/> .\n@prefix skos: <http://www.w3.org/2004/02/skos/core#> .\n\n'


def tytul_rocznika(year):
    czesc = ', część II' if year == '1977' or year.endswith('-2') else ', część I' if year.endswith('-1') else ''
    return re.sub(r'-[12]$', '', year), czesc


def serialize(opisy, calostki, podmioty, path, lata=ROCZNIKI, z_podmiotami=True):
    bib = lambda i: f'<{BASE}bibliographic/{i}>'
    aut = lambda i: f"<{podmioty[i]['uri']}>"
    parts = defaultdict(list)
    for o in opisy:
        parts[o['cid']].append(bib(o['id']))
    known = {(c['rok'], c['nr']): c['id'] for c in calostki}
    with (gzip.open(path, 'wt', encoding='utf-8', compresslevel=5) if path.suffix == '.gz' else open(path, 'w', encoding='utf-8')) as f:
        f.write(PREFIX)
        for y in lata:
            y, czesc = tytul_rocznika(y)
            f.write(node(f'{BASE}bibliographic/b{y[:4]}000000000000000', 'schema:Periodical', [('schema:name', [lit(f'Polska Bibliografia Literacka za rok {y}{czesc}', 'pl')]), ('schema:alternateName', [lit(f'PBL {y}')])]))
        for c in calostki:
            f.write(node(f"{BASE}bibliographic/{c['id']}", 'schema:Collection', [
                ('schema:isPartOf', [bib(f"b{c['rok'][:4]}000000000000000")]), ('schema:position', [lit(c['nr'])]), ('schema:text', [lit(c['tekst'], 'pl')]),
                ('schema:about', [aut(c['haslo'])] if c['haslo'] else []), ('schema:hasPart', parts[c['id']]),
                ('schema:citation', [bib(known[c['rok'], z]) for z in c['zob'] if (c['rok'], z) in known])]))
        for o in opisy:
            f.write(node(f"{BASE}bibliographic/{o['id']}", 'schema:' + o['typ'], [
                ('schema:name', [lit(x, 'pl') for x in o['tytul']]), ('schema:author', [aut(x) for x in o['autorzy']] + [lit(x) for x in o['podpis']]),
                ('schema:contributor', [aut(x) for x in o['wspol']]), ('schema:about', [aut(x) for x in filter(None, [o.get('temat'), *o.get('o_osobach', [])])] + ([lit(o['utwor'], 'pl')] if o.get('utwor') else [])),
                ('schema:isPartOf', [bib(o['cid'])] + ([aut(o['czasopismo'])] if o.get('czasopismo') else [])),
                ('schema:pagination', [lit(x) for x in o['numer']]), ('schema:bookEdition', [lit(x) for x in o['wydanie']]),
                ('schema:numberOfPages', [lit(x) for x in o['strony']]),
                ('schema:datePublished', [lit(x.strip(' []')) for x in o['data']] or ([lit(o['rok'])] if o['typ'] != 'CreativeWork' else [])),
                ('schema:locationCreated', [aut(x) for x in o.get('miejsca', [])]), ('schema:publisher', [aut(o['wydawca'])] if o.get('wydawca') else []),
                ('schema:citation', [bib(o['cytuje'])] if o.get('cytuje') else []), ('schema:abstract', [lit(x, 'pl') for x in o['uwagi']]),
                ('schema:creativeWorkStatus', [lit('odczyt niepewny', 'pl')] if 'niepewny' in o else [lit('trudny zapis, odczytany przez model językowy', 'pl')] if 'trudny' in o else []),
                ('skos:editorialNote', [lit(x, 'pl') for x in o.get('niepewny', o.get('trudny', []))]),
                ('schema:text', [lit(o['tekst'], 'pl')])]))
        for p in podmioty.values() if z_podmiotami else ():
            concept = p['typ'] == 'temat'
            f.write(node(p['uri'], TYP[p['typ']][2], [('skos:prefLabel' if concept else 'schema:name', [lit(p['nazwa'], 'pl')]),
                                                     ('skos:altLabel' if concept else 'schema:alternateName', [lit(x) for x in p['warianty']]),
                                                     ('schema:identifier', [lit(p['id'])]),
                                                     ('skos:editorialNote', [] if p['pewne'] else [lit('występuje tylko w niepewnych opisach', 'pl')])]))


if __name__ == '__main__':
    assert [relacja(*x) for x in (('', ['[polem.:]']), ('; sprost., 285:27', []), ('Odpowiedź. Kuźn. nr 24', []), ('', ['/nawiąz.:J']), ('', ['Rec.:']))] == ['Polemika', 'Sprostowanie', None, 'Nawiązanie', None]
    assert ROK_W_SKROCIE.search('RkL(74)')[1] == '74' and ROK_W_SKROCIE.search('Sg76/77').groups() == ('76', '77') and not ROK_W_SKROCIE.search('Od A do Z')
    assert wspolne_kody([{'ŻL': 'Życie Literackie', 'A': 'Alfa'}] * 3 + [{'A': 'Beta'}] * 3) == {'ŻL': 'Życie Literackie'}
    if sys.argv[1:] == ['pelny']:
        pelny()
        sys.exit()
    opisy, calostki, podmioty, stat = build()
    for name, obj in (('opisy', opisy), ('calostki', calostki), ('podmioty', podmioty)):
        json.dump(obj, open(WYNIKI / f'{name}.json', 'w', encoding='utf-8'), ensure_ascii=False)
    serialize(opisy, calostki, podmioty, WYNIKI / 'graf.ttl')
    (WYNIKI / 'graf.liczba').write_text(str(node.trojki))
    ids = [o['id'] for o in opisy] + [c['id'] for c in calostki]
    assert len(ids) == len(set(ids)), 'powtórzone identyfikatory'
    print(dict(stat), 'całostek', len(calostki))
    print('podmioty', {t: (sum(p['typ'] == t for p in podmioty.values()), dict(Counter(p.get('sposob') for p in podmioty.values() if p['typ'] == t))) for t in TYP})
