"""Wczytanie rekordów trzech roczników z CSV rozprawy oraz wykazów skrótów."""
import ast
import csv
import io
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
csv.field_size_limit(10 ** 9)


def headings(raw):
    """Pole „Hasło” bywa napisem albo listą napisów; ostatnie hasło bez odsyłacza jest nagłówkiem całostki."""
    if not raw or raw == '[]':
        return []
    vals = ast.literal_eval(raw) if raw.startswith('[') and raw.rstrip().endswith("]") and raw[1:2] in '\'"' else [raw]
    return [re.sub(r'\s+', ' ', v).strip() for v in vals if v.strip()]


def load(year):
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
    for line in (SKROTY / ROCZNIKI[year][1]).read_text(encoding='utf-8').splitlines():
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
