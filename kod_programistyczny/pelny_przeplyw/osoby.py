"""Rozpoznawanie osób: forma z opisu + numer całostki -> pełne nazwisko z indeksu końcowego rocznika."""
import re
import unicodedata
from collections import defaultdict

from rapidfuzz import fuzz

from dane_wejsciowe import REPO
from gramatyka import L, U
from nazwy import NIE_OSOBA, czysta_nazwa

INDEKSY = {'1946': 'WA248_79355_P-II-387_pbl-1946_o_indeksy.txt', '1959': 'WA248_79366_P-II-387_pbl-1959_o_indeksy.txt',
           '1977': 'WA248_79383_P-II-387_pbl-1977-czII_o_indeksy.txt'}
SURNAME = rf'(?:(?:de|von|van|da|di|la|le|du|del)\s)?[{U}][{L}{U}’\']+(?:\s?-\s?[{U}][{L}]+)*'
# „[Id.]: Nahum” – ten sam autor co w poprzednim opisie; OCR oddaje nawias jako /, £, f, J
IDEM = re.compile(r'^[\s;*—–•-]*[\[/£f({^*J]{1,3}\s?[Il1|J][_.-]?d\s?[.,-]?_?\s?[\]J/7})](?:\s?\.)?|^[\s;*—–•-]*[Il1]d\s?\.\s?[\]J](?:\s?\.)?')


def key(s):
    s = s.lower().replace('ł', 'l')
    s = ''.join(c for c in unicodedata.normalize('NFKD', s) if not unicodedata.combining(c))
    return re.sub(r'[^a-z]', '', s)


def numbers(s):
    """„43-44, 385—7, 2470-1” -> {43, 44, 385, 386, 387, 2470, 2471}"""
    out = set()
    for a, b in re.findall(r'(\d{1,5})(?:\s?[-—–]\s?(\d{1,5}))?', s):
        out.add(int(a))
        if b:
            e = int(a[:len(a) - len(b)] + b) if len(b) < len(a) else int(b)
            if int(a) < e <= int(a) + 80:
                out |= set(range(int(a), e + 1))
    return out


def load_index(year):
    """[(nazwisko, imiona, {numery})]; wiersze bez nazwiska są ciągiem dalszym poprzedniej pozycji."""
    out = []
    path = REPO / 'dane/korpusy/surowe_dane/indeksy_koncowe' / INDEKSY[year]
    head = re.compile(rf'^({SURNAME})\s+([{U}][{L}]+(?:[\s-][{U}][{L}]*\.?){{0,3}}|(?:[{U}]\.\s?){{1,3}})(.*)$')
    # OCR skleja pozycje: „Tuwim Irena 3369-71, 5374 Tuwim Julian 68, 72” to dwa hasła
    text = re.sub(rf'(?<=\d)([.,;]?)[ \t]+(?={SURNAME}[ \t]+[{U}][{L}]+[^\n]*?\d)', r'\1\n', re.sub(rf'(?<=[{L}])1(?=[{L}])', 'i', path.read_text(encoding='utf-8')))
    for line in text.splitlines():
        line = line.strip()
        m = head.match(line)
        if m and not re.search(r'\bzob\b', line) and not NIE_OSOBA.search(f'{m[1]} {m[2]}'):
            out.append([*czysta_nazwa(m[1], m[2].strip()), numbers(re.sub(r'[\[(][^\])]*[\])]', '', m[3]))])
        elif out and re.match(r'^[\d\s,;.—-]+$', line):
            out[-1][2] |= numbers(line)
    return [tuple(x) for x in out if x[2]]


def split_name(raw, natural=False):
    """Forma z opisu -> (nazwisko, imię lub inicjały, kryptonim)."""
    s = re.sub(r'\s{2,}', '', raw.strip(' .,;:')) if re.search(rf'[{L}]\s{{2,}}[{L}]', raw) else re.sub(r'\s+', ' ', raw.strip(' ,;:'))
    s = re.sub(rf'([{L}])-\s?([{L}])', r'\1\2', s)  # przeniesienie wyrazu
    # prawdziwy nawias ma pierwszeństwo: w „[Koskowski J.] Jotka” J jest inicjałem, a dopiero w „[Preger J.J J.P.” – nawiasem
    m = re.match(r'^(?:\[|[/£^][\"“^\'’]?)\s?([^\]]+?\s[^\]]*?)\s?\](.*)$', s) or re.match(r'^(?:\[|[/£^][\"“^\'’]?)\s?(.+?\s\S.*?)\s?[J}/1lj7](?=\W|$)(.*)$', s)
    krypt = ''
    if m:
        s, krypt = m[1], m[2].strip(' ().')
    elif m := re.match(rf'^(?:[{U}][{L}]{{0,3}}\.\s?)+\[([^\]]+\s[^\]]+)\]$', s):  # „Wł. Dw. [Dworaczek Władysław]”
        s = m[1]
    else:
        s = re.sub(rf'(?<=[{L}]{{2}})\s\([^)]*\)?$', '', s)  # „Leszczyński Władysław (Żywiec, stacja kolejowa)”
    s = re.sub(r'\s0\s?\.?$', ' O.', s)
    if natural:
        m = re.match(rf'^((?:[{U}][{L}]?\s?\.\s?-?\s?)+|[{U}][{L}]+(?:\s[{U}][{L}]+)?)\s?({SURNAME})\.?$', s)
        return (*czysta_nazwa(m[2], m[1].strip()), krypt) if m else None
    m = re.match(rf'^({SURNAME})[\s.]\s?([{U}].*)$', re.sub(rf'(?<=[{L}])1(?=[{L}])', 'i', s))
    if not m or NIE_OSOBA.search(s) or len(m[1]) < 3 and s[len(m[1])] == '.':  # „Al. D.” to kryptonim
        return None
    return *czysta_nazwa(m[1], m[2].strip()), krypt


def initials(first):
    return ''.join(w[0] for w in re.findall(rf'[{U}][{L}]*', first))


class Index:
    def __init__(self, year):
        self.by_nr, self.by_name = defaultdict(list), defaultdict(set)
        for sur, first, nrs in load_index(year):
            p = (sur, first)
            for n in nrs:
                self.by_nr[n].append(p)
            self.by_name[key(sur)].add(p)

    def resolve(self, sur, first, nr):
        """Zwraca (nazwisko, imiona, sposób): „indeks” – pozycja wskazuje tę całostkę, „rocznik” – jedyny pasujący w roczniku."""
        k, ini, full = key(sur), initials(first), len(key(first)) > 3

        def fits(p):
            if not ini or initials(p[1])[:1] != ini[:1]:
                return False
            if full and len(key(p[1])) > 3 and fuzz.ratio(key(p[1])[:len(key(first))], key(first)) < 70:
                return False
            return len(ini) < 2 or len(initials(p[1])) < 2 or initials(p[1])[1] == ini[1]
        n = int(re.match(r'\d+', str(nr))[0])
        c = {p: fuzz.ratio(key(p[0]), k) for p in self.by_nr[n] if fits(p)}
        c = {p: v for p, v in c.items() if v >= (80 if len(k) > 5 else 88)}
        if c:
            best = max(c.values())
            top = [p for p in c if c[p] == best]
            if len({key(p[0] + p[1]) for p in top}) == 1:
                return *top[0], 'indeks'
        c = {p for p in self.by_name[k] if fits(p)}
        if len({key(p[1]) for p in c}) == 1:
            return *c.pop(), 'rocznik'
        return None


if __name__ == '__main__':
    assert numbers('43-44; 5093, 385—7, 2470-1') == {43, 44, 5093, 385, 386, 387, 2470, 2471}
    assert split_name('[Kajewski P .] P. K.')[0] == 'Kajewski'
    assert split_name('Goriaczko-Borkow  ska A.')[0] == 'Goriaczko-Borkowska'
    assert split_name('S. Klonowski', True)[:2] == ('Klonowski', 'S.')
    assert split_name('Kiślewski Jan Maria')[:2] == ('Kiślewski', 'Jan Maria')
    assert split_name('[Koskowski J.] Jotka.')[:2] == ('Koskowski', 'J.') and split_name('[Preger J.J J.P.')[:2] == ('Preger', 'J.') and split_name('[Drozdowski B.]Vrh.')[0] == 'Drozdowski' and split_name('[Kielak EJ (ek).')[:2] == ('Kielak', 'E')
    assert split_name('Wł. Dw. [Dworaczek Władysław]')[:2] == ('Dworaczek', 'Władysław')
    print('ok')
