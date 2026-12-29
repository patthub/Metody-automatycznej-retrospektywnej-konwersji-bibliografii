"""Reguły na powtarzalne błędy gramatyki, znalezione przy czytaniu losowej próbki 150 rekordów.

Stosowane w `konwersja.py scal` tylko do rekordów, których nie czytał model."""
import re
from collections import Counter

from osoby import L, SURNAME, U, Index, key

IMIE = rf'[{U}][{L}]{{2,}}(?:\s[{U}](?:[{L}]+|\.))?'


class Poprawki:
    def __init__(self, year, recs):
        ix = Index(year)
        self.osoby = {key(s + f) for ps in ix.by_name.values() for s, f in ps}
        self.nazwiska = set(ix.by_name)
        ile = Counter(key(f.split()[0]) for ps in ix.by_name.values() for _, f in ps if f.split())
        self.imiona = {w for w, n in ile.items() if len(w) > 2 and n > 2}
        slowa = Counter(w for r in recs for w in re.findall(r'[^\W\d_]{3,}', r['text']))
        self.pospolite = {w for w, n in slowa.items() if w.islower() and n >= 3 and n >= .2 * slowa[w.capitalize()]}
        self.licznik = Counter()

    def osoba(self, s):
        """„Melcer Wanda” – nazwisko z indeksu i znane imię albo dokładnie ta osoba w indeksie."""
        w = s.split()
        return len(w) in (2, 3) and w[1].lower() not in self.pospolite and (key(s) in self.osoby or key(w[0]) in self.nazwiska and key(w[1]) in self.imiona)

    def __call__(self, text, ents):
        out = sorted(list(e) for e in ents)

        def znak(nazwa):
            self.licznik[nazwa] += 1
        # „Łódź Teatr. R. 1946/47 nr 2 s. 27” oraz „Budapeszt. Gl. Wlkp. nr 40 s. 3” – to źródło, nie książka
        for i, (a, b, l) in enumerate(out):
            m = re.search(r'\s(?:R\.\s?[\d/]+\s)?nr\s?\d', text[a:b]) if l == 'WYDAWNICTWO' else None
            if m and i and out[i - 1][2] == 'MIEJSCE_WYDANIA':
                end = re.match(r'[^\[;*]*?\d(?:[\d\s,—–-]*\d)?', text[b:])
                koniec = b + end.end() if end and re.match(r'\s*s\.', text[b:]) else b
                num = [a + m.start() + 1, koniec, 'NUMER_CZASOPISMA']
                reszta = [e for e in out[i + 1:] if e[0] >= koniec]
                if '.' in text[out[i - 1][1]:a]:  # po miejscowości kropka: była tytułem notatki
                    out = out[:i - 1] + [[*out[i - 1][:2], 'TYTUL'], [a, a + m.start(), 'CZASOPISMO'], num] + reszta
                else:
                    out = out[:i - 1] + [[out[i - 1][0], a + m.start(), 'CZASOPISMO'], num] + reszta
                znak('czasopismo zamiast miejsca i wydawcy')
                break
        res = []
        for i, (a, b, l) in enumerate(out):
            if l == 'TYTUL' and a and text[a - 1] == 'J' and text[a].islower() and (a == 1 or not text[a - 2].isalpha()):  # „asna noc”
                a -= 1
                znak('ucięta pierwsza litera')
            s = text[a:b]
            if l == 'CZASOPISMO':  # „Melcer Wanda. Gl. L.”
                m = re.match(rf'({SURNAME}\s{IMIE})\.\s+(?=[{U}])', s)
                if m and self.osoba(m[1]):
                    res += [[a, a + m.end(1), 'AUTOR'], [a + m.end(), b, l]]
                    znak('autor wyjęty z czasopisma')
                    continue
            if l == 'TYTUL':
                if re.fullmatch(rf'[\[/]{SURNAME}\s[{U}][^\]J]*[\]J]\s?\S{{1,12}}(?:\s\S{{1,6}})?', s):  # „[Lukas Eugeniusz] E. L-s”
                    l = 'AUTOR'
                    znak('kryptonim z nazwiskiem jako autor')
                elif re.fullmatch(rf'({SURNAME})\s(?:[{U}]\.\s?){{1,2}}', s) and key(s.split()[0]) in self.nazwiska:
                    l = 'AUTOR'
                    znak('samo nazwisko z inicjałem')
                else:
                    m = re.match(rf'(.+?[.!?)])\s+(Rec\.(?:\s?t\.)?:?)\s*({SURNAME}\s(?:{IMIE}|(?:[{U}]\.\s?){{1,2}}))$', s, re.S)
                    if m:  # „Ciocia z Honfleur. Rec. t.: Leśnodorski Zygmunt”
                        res += [[a, a + len(m[1].rstrip('.')), 'TYTUL'], [a + m.start(2), a + m.end(2), 'RODZAJ_DZIELA_ZALEZNEGO'], [a + m.start(3), a + m.end(3), 'AUTOR']]
                        znak('recenzent wyjęty z tytułu')
                        continue
                    m = re.match(rf'({SURNAME}\s{IMIE}):\s+(?=\S)', s)
                    if m and not any(e[2] == 'AUTOR' for e in out) and self.osoba(m[1]):
                        res += [[a, a + m.end(1), 'AUTOR'], [a + m.end(), b, l]]
                        znak('autor wyjęty z tytułu')
                        continue
            if l == 'AUTOR' and re.fullmatch(rf'{SURNAME}\s[{U}][{L}]{{2,}}', s) and not any(e[2] == 'TYTUL' for e in out) \
                    and key(s.split()[1]) not in self.imiona and key(s) not in self.osoby and key(s.split()[0]) not in self.nazwiska:  # „Święto Żniwne”
                l = 'TYTUL'
                znak('tytuł wzięty za autora')
            res.append([a, b, l])
        assert all(x[1] <= y[0] for x, y in zip(res, res[1:])) and all(a < b for a, b, _ in res), (text, res)
        return res


if __name__ == '__main__':
    import json
    from dane_wejsciowe import WYNIKI
    R = json.load(open(WYNIKI / 'gramatyka_1946.json', encoding='utf-8'))
    p, by = Poprawki('1946', R), {r['id']: r for r in R}
    f = lambda i: [(l[:5], by[i]['text'][a:b]) for a, b, l in p(by[i]['text'], by[i]['encje'])]
    assert f('1946-29173')[0] == ('AUTOR', 'Melcer Wanda'), f('1946-29173')
    assert [x[0] for x in f('1946-17667')] == ['AUTOR', 'TYTUL', 'CZASO', 'NUMER', 'ADNOT'], f('1946-17667')
    assert f('1946-13332')[0][0] == 'TYTUL' and f('1946-20591')[0][0] == 'AUTOR'
    assert ('AUTOR', 'Leśnodorski Zygmunt') in f('1946-27482')
    print('ok')
