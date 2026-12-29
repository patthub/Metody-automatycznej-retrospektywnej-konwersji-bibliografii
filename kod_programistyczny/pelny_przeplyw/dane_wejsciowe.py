"""Wczytanie rekordów trzech roczników z CSV rozprawy oraz wykazów skrótów."""
import ast
import csv
import io
import json
import re
import zipfile
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
ZIP = REPO / 'dane/przetworzone_rekordy_bibliograficzne/podejscie_inteligentne_hybrydowe/przetworzone_rekordy.zip'
WYNIKI = REPO / 'dane/trzy_roczniki'
SKROTY = REPO / 'dane/korpusy/surowe_dane/czesc_wstepna'
# rocznik: (plik CSV, plik skrótów, pełne imiona autorów, tytuł)
ROCZNIKI = {
    '1946': ('1946.csv', 'WA248_79355_P-II-387_pbl-1946_o_skroty.txt', True),
    '1959': ('1959.csv', 'WA248_79366_P-II-387_pbl-1959_o_skroty.txt', False),
    '1977': ('19772.csv', 'WA248_79382_P-II-387_pbl-1977-czI_o_skroty.txt', False),
}
PELNY = REPO / 'dane/pelny_zbior'
GLOWNA = REPO / 'dane/korpusy/surowe_dane/czesc_glowna'
# reszta zbioru, cięta wprost z części głównej: (tekst, plik skrótów, pełne imiona autorów, czasopisma jako zwarte kody – „ŻL 5:4”);
# napis zamiast True to wzorzec roku doklejonego do kodu („ŻW54 111:4”). Brak w repozytorium: 1960-61 i część główna 1980 cz. II
POZOSTALE = {y: (f'WA248_{t}_cz_glowna.txt', f'WA248_{s or t}_skroty.txt', pelne, kody) for y, t, s, pelne, kody in (
    ('1944-45', '79354_P-II-387_pbl-1944-45_o', '', True, False),
    ('1947', '79356_P-II-387_pbl-1947_o', '', True, False),
    ('1948', '79357_P-II-387_pbl-1948_o', '', True, False),
    ('1949', '79359_P-II-387_pbl-1949-dodatek44-49_o', '', True, False),
    ('1950-51', '79360_P-II-387_pbl-1950-1951_o', '', False, '5[01]'),
    ('1952-53', '79361_P-II-387_pbl-1952-1953_o', '', False, '5[23]'),
    ('1954-55', '79362_P-II-387_pbl-1954-1955_o', '', False, '5[345]'),
    ('1956', '79363_P-II-387_pbl-1956_o', '', False, False),
    ('1957', '79364_P-II-387_pbl-1957_o', '', False, False),
    ('1958', '79365_P-II-387_pbl-1958_o', '', False, False),
    ('1962-63', '79368_P-II-387_pbl-1962-1963_o', '', False, '6[23]'),
    ('1964', '79369_P-II-387_pbl-1964_o', '', False, True),
    ('1965', '79370_P-II-387_pbl-1965_o', '', False, True),
    ('1966', '79371_P-II-387_pbl-1966_o', '', False, True),
    ('1968', '79373_P-II-387_pbl-1968_o', '', False, True),
    ('1969', '79374_P-II-387_pbl-1969_o', '', False, True),
    ('1970', '79375_P-II-387_pbl-1970_o', '', False, True),
    ('1971', '79376_P-II-387_pbl-1971_o', '', False, True),
    ('1972', '79377_P-II-387_pbl-1972_o', '', False, True),
    ('1973', '79378_P-II-387_pbl-1973_o', '', False, True),
    ('1974-75-1', '79379_P-II-387_pbl-1974-75-czI_o', '', False, '7?[345]'),
    ('1974-75-2', '79380_P-II-387_pbl-1974-75-czII_o', '79379_P-II-387_pbl-1974-75-czI_o', False, '7?[345]'),
    ('1976', '79381_P-II-387_pbl-1976_o', '', False, True),
    ('1977-1', '79382_P-II-387_pbl-1977-czI_o', '', False, True),
    ('1978-1', '79384_P-II-387_pbl-1978-czI_o', '', False, True),
    ('1978-2', '79385_P-II-387_pbl-1978-czII_o', '79384_P-II-387_pbl-1978-czI_o', False, True),
    ('1979-1', '79386_P-II-387_pbl-1979-czI_o', '', False, True),
    ('1979-2', '79387_P-II-387_pbl-1979-czII_o', '79386_P-II-387_pbl-1979-czI_o', False, True),
    ('1980-1', '79388_P-II-387_pbl-1980-czI_o', '', False, True),
    ('1981-1', '79389_P-II-387_pbl-1981-czI_o', '', False, True),
    ('1981-2', '79390_P-II-387_pbl-1981-czII_o', '79389_P-II-387_pbl-1981-czI_o', False, True),
    ('1983-1', '79391_P-II-387_pbl-1983-czI_o', '', False, True),
    ('1983-2', '79392_P-II-387_pbl-1983-czII_o', '79391_P-II-387_pbl-1983-czI_o', False, True),
    ('1984-1', '79393_P-II-387_pbl-1984-czI_o', '', False, True),
    ('1984-2', '79394_P-II-387_pbl-1984-czII', '79393_P-II-387_pbl-1984-czI_o', False, True),
    ('1985-1', '79395_P-II-387_pbl-1985-czI_o', '', False, True),
    ('1985-2', '79396_P-II-387_pbl-1985-czII_o', '79395_P-II-387_pbl-1985-czI_o', False, True),
    ('1986-1', '79397_P-II-387_pbl-1986-czI_o', '', False, True),
    ('1986-2', '79398_P-II-387_pbl-1986-czII_o', '79397_P-II-387_pbl-1986-czI_o', False, True),
    ('1987-1', '79399_P-II-387_pbl-1987-czI_o', '', False, True),
    ('1987-2', '79400_P-II-387_pbl-1987-czII_o', '79399_P-II-387_pbl-1987-czI_o', False, True),
    ('1988-1', '79403_P-II-387_pbl-1988-czI_o', '', False, True),
    ('1988-2', '79404_P-II-387_pbl-1988-czII_o', '79403_P-II-387_pbl-1988-czI_o', False, True))}
# bez części głównej w repozytorium: rekordy z podejścia regułowego; 1982 nie ma też wykazu skrótów, więc bierze sąsiedni
REGULOWE = REPO / 'dane/przetworzone_rekordy_bibliograficzne/podejscie_regulowe'
POZOSTALE |= {y: ((z, n), f'WA248_{s}_skroty.txt', False, True) for y, z, n, s in (
    ('1967', 'archive_13.zip', 'processed_1967.csv', '79372_P-II-387_pbl-1967_o'),
    ('1982-1', 'archive_29.zip', 'processed_1982_t1.csv', '79391_P-II-387_pbl-1983-czI_o'),
    ('1982-2', 'archive_30.zip', 'processed_1982_t2.csv', '79391_P-II-387_pbl-1983-czI_o'))}
csv.field_size_limit(10 ** 9)


def headings(raw):
    """Pole „Hasło” bywa napisem albo listą napisów; ostatnie hasło bez odsyłacza jest nagłówkiem całostki."""
    if not raw or raw == '[]':
        return []
    vals = ast.literal_eval(raw) if raw.startswith('[') and raw.rstrip().endswith("]") and raw[1:2] in '\'"' else [raw]
    return [re.sub(r'\s+', ' ', v).strip() for v in vals if v.strip()]


WSZYSTKIE = sorted([*ROCZNIKI, *POZOSTALE], key=lambda y: (y[:4], y == '1977', y))  # „1977” to część II


def pelne_imiona(year):
    return (ROCZNIKI | POZOSTALE)[year][2]


def kody(year):
    """Zwarte kody czasopism („ŻL 5:4”); napis = wzorzec roku doklejonego do kodu."""
    return year == '1977' or year in POZOSTALE and POZOSTALE[year][3]


def rekordy(year):
    return json.load(open((WYNIKI if year in ROCZNIKI else PELNY) / f'rekordy_{year}.json', encoding='utf-8'))


PODZIAL = re.compile(r'\.\s?[—-]|(?=;(?![^(]*\)))|(?=\[?/odp\.?\]?)|(?=\[?/polem\.?\]?)|(?=\[?nawiąz\.?\]?)|(?=Rec\.?:)|(?=rec[.:]?:)')


def potnij(year, linie, spoiwo=' ', numer_re=r'\d{1,5}', skok=100):
    """Część główna -> rekordy, tą samą metodą co przygotowanie_cz_glownej.py z rozprawy (bez pandas)."""
    grupy, ostatni = [], None  # [numer, [wiersze], [hasła]]
    numery = [int(m[0]) for w in linie if (m := re.match(numer_re, w))]
    potwierdzony = lambda x, k: sum(x < y <= x + 40 for y in numery[k + 1:k + 13]) >= 10
    k = -1
    for w in linie:
        m = re.match(numer_re, w)
        k += bool(m)
        # luka ponad 100 (zgubione strony) jest prawdziwa, gdy następne numery idą dalej od nowego miejsca
        if m and (ostatni is None and skok == 100 or 0 < int(m[0]) - (ostatni or 0) <= skok or int(m[0]) > (ostatni or 0) and potwierdzony(int(m[0]), k)):
            ostatni = int(m[0])
            grupy.append([ostatni, [w], []])
        elif grupy:
            lit = [c for c in w if c.isalpha()]
            if not m and lit and sum(c.isupper() for c in lit) / len(lit) > .5:
                grupy[-1][2].append(w)
            grupy[-1][1].append(w)
    out, hasla = [], []
    for nr, wiersze, nowe in grupy:
        tekst = spoiwo.join(wiersze)
        if len(set(nowe)) == 1:
            tekst = tekst.replace(nowe[0], '')
        numer = lambda t: t[len(f'{nr}.'):] if t.startswith(f'{nr}.') else t
        for k, t in enumerate(PODZIAL.split(tekst)):
            t = numer(re.sub(r'f([A-Z])|ffot|\s[f]\s|\n|\t', lambda m: 'fot' if m[0] == 'ffot' else m[1] or ' ', t))
            rec = re.search(r'\brec[.:]?:', t, re.I)
            t = numer(re.sub(r'\brec[.:]?:', '', t, flags=re.I).strip()).strip()
            if k and not t and spoiwo != ' ':
                continue  # puste kawałki powstają tylko ze sztucznego spoiwa
            flagi = ['Review'] * bool(rec) + ['Wiersz'] * t.startswith('W:') + ['Proza'] * t.startswith('P:')
            out.append({'id': f'{year}-{len(out):05d}', 'nr': nr, 'text': t[2:].strip() if t[:2] in ('W:', 'P:') else t, 'pierwszy': k == 0,
                        'hasla': [re.sub(r'\s+', ' ', h).strip() for h in hasla] if k == 0 else [], 'calostka': tekst.strip(), 'flagi': flagi})
        hasla = list(dict.fromkeys(nowe))
    return out


def load(year):
    if year in POZOSTALE:
        zrodlo = POZOSTALE[year][0]
        if isinstance(zrodlo, str):
            return potnij(year, (GLOWNA / zrodlo).read_text(encoding='utf-8').splitlines(keepends=True))
        with zipfile.ZipFile(REGULOWE / zrodlo[0]) as z, z.open(zrodlo[1]) as f:
            calosc = '\n'.join(re.sub(r'\s', ' ', r['original_rec']).strip() for r in csv.DictReader(io.TextIOWrapper(f, encoding='utf-8')))
            calosc = calosc.split('INDEKS OSOBOWY')[0] if calosc.find('INDEKS OSOBOWY') > len(calosc) / 2 else calosc
            # podwójna spacja to dawny koniec wiersza: tam zaczyna się hasło albo następna całostka
            return potnij(year, re.split(r'\n|\s{2,}(?=\d{1,5}[a-z]?\.\s|[A-ZĄĆĘŁŃÓŚŹŻ]{3})', calosc),
                          '. — ', r'\d{1,5}(?=[a-z]?\.\s+\S)', 20)  # rekordy zaczynają się też od lat i stron, stąd ostrzejszy wzorzec
    with zipfile.ZipFile(ZIP) as z, z.open(ROCZNIKI[year][0]) as f:
        rows = list(csv.DictReader(io.TextIOWrapper(f, encoding='utf-8')))
    out = []
    for i, r in enumerate(rows):
        t = r['Record']
        out.append({'id': f'{year}-{i:05d}', 'nr': int(r['Numer_całostki']), 'text': '' if t == 'nan' else t,
                    'pierwszy': r['Pierwszy'] == 'True', 'hasla': headings(r['Hasło']), 'calostka': r['Całostka'].strip(),
                    'flagi': [k for k in ('Review', 'Response', 'Polemic', 'Reference', 'Correction', 'Wiersz', 'Proza') if r[k] == 'True']})
    return out


def abbreviations(year):
    """[(skrót, pełny tytuł)] z wykazu czasopism; w jednym wierszu OCR bywa kilka pozycji."""
    out = []
    for line in (SKROTY / (ROCZNIKI | POZOSTALE)[year][1]).read_text(encoding='utf-8').splitlines():
        m = re.match(r'\s*(\S.{0,28}?)\s*(?:\s[—–-]{1,2}\s?|[—–]\s?|\t+)\s*[*»]?(\S.*)', line)
        if m:
            full = re.split(r'(?<=[a-ząćęłńóśźż])[.,]\s|\.\s*\[', m[2])[0].strip(' .,')
            out.append((m[1].strip(), full))
            if len(full) <= 24:
                out.append((full, full))
        else:  # „Morze. [Miesięcznik]…” – czasopismo bez skrótu
            first_sentence = re.split(r'[.,]\s', line.strip())[0].strip(' .,')
            if 3 <= len(first_sentence) <= 24 and first_sentence[0].isupper():
                out.append((first_sentence, first_sentence))
    return out
