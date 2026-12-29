"""Reguły na powtarzalne błędy gramatyki, znalezione przy czytaniu losowej próbki 150 rekordów.

`__call__` stosuje się w `konwersja.py scal` do rekordów, których nie czytał model, `uklad` do wszystkich."""
import re
from collections import Counter

from gramatyka import norm
from nazwy import CZLONY, Skroty
from graf import source_authority
from osoby import IDEM, L, SURNAME, U, Index, key

IMIE = rf'[{U}][{L}]{{2,}}(?:\s[{U}](?:[{L}]+|\.))?'


KRYPTONIM = rf'(?:[\[/][^\[\]]{{4,45}}[\]J/](?:\s?(?:[{U}][{L}]?\.\s?){{1,3}}|\s?\([^)]{{1,14}}\)|\s?[{U}{L}.-]{{1,10}}(?=[:\s]))?|\([^)]{{1,12}}\)|(?:[{U}][{L}]?\.\s?){{1,3}})'
OSOBA = rf'{SURNAME}(?:-[{L}]{{3,}})?\s(?:{IMIE}(?:\s{SURNAME})?|[{U}][{L}]{{1,5}}\.(?:\s{SURNAME})?|(?:[{U}]\.\s?){{0,2}}[{U}]\.?)'
RECENZJA = re.compile(rf'(?:^|(?<=[.!?)\]”…])|(?<=\s))\s*(R[ec][ce]c?\.(?:\s?(?:t|f|i|l|1|ks|teatr|film)\b\.?)?[\s.]*[:;r]?)\s*')
ROLA = re.compile(rf'(Tł\.|Tłum\.|Reż\.|Przeł\.|Przekł\.|Oprac\.|Wyw[.,])\s?((?:[{U}][{L}]?\.\s?(?:k\s)?){{1,2}}{SURNAME}|{SURNAME}\s(?:[{U}]\.\s?)*[{U}]\.?)(?=[\s.:,^J]|$)')


# pierwszy człon skrótu czasopisma, także w odczytach OCR
GLOWA = re.compile(r'(?:Gł|Kal|Mł|Chł|Tyg|Now|Żołn|Dz|Przegl|Rocz|Pam|Biul|Tryb|Świetl|Kwart|Zesz|' + '|'.join(k for k, v in CZLONY.items() if v in ('Gł', 'Kal', 'Mł', 'Chł', 'Tyg', 'Now', 'Żołn')) + r')(?:\.\s?\w{2,6})?')
PODPIS = re.compile(rf"(\[{SURNAME}\s+{IMIE}\??\]:?\s?(?:\([^)]*\)|\[[^\]]*\]|[^\s:\[]{{1,8}}(?:\s[^\s:]{{1,6}}){{0,2}})?|({SURNAME})[’']?\s+([{U}][{L}]{{2,}})\.?(?:\s[{U}][{L}]*\.?|\s1\.)?[’'7]?(?:,?\s\([^)]*\))?)\s?:\s+(?=\S)")
NOTA = re.compile(r'(?<=[.)\]?!])\s+(Not|Spraw|Nekrolog|Wspomn\.\s?pośm|Wywiady|Wyw|Fel)$')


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
        self.skroty, self.kartoteka = Skroty(year), set().union(*source_authority())
        # ile razy nazwa stoi wprost przed numerem („Fraszki nr 3”), a ile po przecinku („; Fraszki, nr 3” – raczej tytuł)
        self.wprost, self.przecinek = Counter(), Counter()
        for r in recs:
            for a, b, l in r['encje']:
                if l == 'CZASOPISMO':
                    (self.przecinek if re.match(r'\s?[,:]', r['text'][b:]) else self.wprost)[norm(r['text'][a:b])] += 1

    def wykaz(self, s):
        k = norm(s)
        return bool(k) and (bool(self.skroty.tytul(s)) or len(k) > 2 and k in self.kartoteka)

    def znane(self, s):
        return self.wykaz(s) or bool(self.skroty.blisko(s))

    def rozbij_poczatek(self, text, a, b, po_autorze=False):
        """„Tł. B. Zwierzchowska”, „Drabarek S.”, „Przegląd prasy” sprzed skrótu czasopisma -> elementy."""
        s = text[a:b]
        m = ROLA.match(s)
        if m:
            reszta = text[a + m.end():b]
            ile = len(reszta) - len(reszta.lstrip(' .:,^J'))
            typ = 'AUTOR' if m[1][:3] == 'Wyw' else 'WSPOLAUTOR'
            out = [[a, a + m.end(1), 'RODZAJ_DZIELA_ZALEZNEGO' if m[1][:3] == 'Wyw' else 'OZNACZENIE_RODZAJU_WSPOLPRACY'], [a + m.start(2), a + len(s[:m.end(2)].rstrip()), typ]]
            return out + ([[a + m.end() + ile, b, 'TYTUL']] if len(reszta.strip(' .:,^J')) > 3 else [])
        w = s.split()
        if re.fullmatch(OSOBA, s.strip()) and (self.osoba(s) or key(w[0]) in self.nazwiska) or re.fullmatch(KRYPTONIM, s.strip()):
            return [[a, b, 'AUTOR']]
        if po_autorze and re.fullmatch(rf'\S{{1,3}}\s?{SURNAME}(?:\s[{U}])?', s):  # „Bury S. [Polanica S.]” – rozwinięcie podpisu
            return [[a, b, 'ADNOTACJA']]
        m = re.fullmatch(rf'[jJ£f\[/]?({SURNAME})\s?[{U}l1]\.?[Jj\]]\.?\s?\(?[\w.]{{1,6}}\)?', s)  # „[Grzelecki S.] stg” z nawiasami odczytanymi jako j, J
        if m:
            return [[a, b, 'AUTOR']]
        if re.fullmatch(rf'[{U}]\.\s?{SURNAME}', s):
            return [[a, b, 'WSPOLAUTOR']]
        return [[a, b, 'ADNOTACJA' if s[0].islower() and self.skroty.year == '1977' else 'TYTUL']]

    def zrodlo_zamiast_ksiazki(self, text, out):
        """„O buduj się Warszawo. Kai. Warsz. s. 118” – kalendarz, a nie książka wydana w Warszawie."""
        typy = {e[2] for e in out}
        if self.skroty.year != '1946' or 'CZASOPISMO' in typy or 'MIEJSCE_WYDANIA' not in typy:
            return out
        for m in re.finditer(r'[.,]?\s+((?:nr|s\.|z\.|R\.)\s?\d[\d/\s,—–:-]*(?:s\.\s?\d[\d\s,—–-]*)?)', text):
            if any(l == 'ADNOTACJA' and a < m.start() < b for a, b, l in out):
                continue
            w0 = max(0, m.start() - 55)
            for q in re.finditer(r'(?:^[;\s]*|[.!?)\]…”]\s+)(?=[^\W\d_])', text[w0:m.start()]):
                p = w0 + q.end()
                if m.start() - p > 5 and self.wykaz(text[p:m.start()]) and not (w0 and not q.start()):
                    k = m.start(1) + len(re.sub(r'\D+$', '', m[1]))
                    przed = [[a, b if b <= p and l != 'TYTUL' else a + len(text[a:min(b, p)].rstrip(' .')), l] for a, b, l in out if a < p]
                    self.licznik['czasopismo zamiast miejsca i wydawcy'] += 1
                    return [e for e in przed if e[1] > e[0]] + [[p, m.start(), 'CZASOPISMO'], [m.start(1), k, 'NUMER_CZASOPISMA']] + [e for e in out if e[0] >= k]
        return out

    def uklad(self, text, ents):
        """Granice tytuł/recenzent/czasopismo sprawdzone wykazem skrótów."""
        def znak(nazwa):
            self.licznik[nazwa] += 1
        out, i = self.zrodlo_zamiast_ksiazki(text, sorted(list(e) for e in ents)), 0
        m = IDEM.match(text)
        if m and out and out[0][0] < m.end():  # samo „[Id.]” zostaje bez etykiety, autora wstawia graf
            a, b, l = out.pop(0)
            a = m.end() + len(text[m.end():]) - len(text[m.end():].lstrip(' :.'))
            if b > a and text[a:b].strip(' .:'):
                dwukropek = re.match(r'\s?:', text[m.end():])
                k = re.search(r'\.\s+(?=[^\s.]+\s\d)', text[a:b]) if l == 'ADNOTACJA' and dwukropek else None
                b = a + k.start() if k else b
                out[:0] = [[a, a + len(text[a:b].rstrip(' .')) if dwukropek else b, 'TYTUL' if dwukropek else l]]
            znak('[Id.] oddzielone od reszty opisu')
        m = re.match(r"[\W_]*(?:J\s)?([^\W\d_][^:;,\[\]()]{0,24}?)\s?(?::|\.?\*\.)\s+(?=[^\W\d_a-z„])", text)
        if m and out and out[0][2] == 'TYTUL' and out[0][0] < m.end() < out[0][1] and not any(e[2] == 'CZASOPISMO' for e in out) and self.wykaz(m[1]):
            out[:1] = [[m.start(1), m.end(1), 'CZASOPISMO'], [m.end(), out[0][1], 'TYTUL']]  # „; Rob.: Huragan, nr 87; Urlop, nr 57”
            znak('czasopismo podane przed tytułem')
        while i < len(out):
            a, b, l = out[i]
            if l == 'CZASOPISMO':
                s = text[a:b]
                poprz = out[i - 1] if i else None
                for k in range(max(0, i - 3), i - 1):  # „BOGURODZICA ¦ Kai ¦ Naucz ¦ Pol. na Obczyźnie”
                    if self.skroty.year != '1977' and out[k][2] == 'TYTUL' and b - out[k][0] < 60 and self.wykaz(text[out[k][0]:b]):
                        a = out[k][0]
                        out[k:i + 1] = [[a, b, l]]
                        i, s, poprz = k, text[a:b], None
                        znak('początek skrótu przeniesiony z tytułu do czasopisma')
                        break
                if poprz and poprz[2] == 'TYTUL' and self.skroty.year != '1977' and not text[poprz[1]:a].strip(' .'):  # „Na Zmartwychwstanie (1907 rok). Kai ¦ Ludowca”
                    p0 = poprz[0]
                    for m in re.finditer(r'(?:^|(?<=[.!?”)\]»…])\s+)(?=[^\W_])', text[p0:poprz[1]]):
                        x = text[p0 + m.end():b]
                        if len(x) < 60 and (self.wykaz(x) or GLOWA.fullmatch(text[p0 + m.end():poprz[1]].strip(' .')) and not (self.wykaz(s) and re.search(r'\w\W+\w', s))):
                            out[i][0] = a = p0 + m.end()
                            poprz[1] = p0 + len(text[p0:a].rstrip(' .'))
                            if poprz[1] <= p0:
                                out.pop(i - 1)
                                i, poprz = i - 1, None
                            znak('początek skrótu przeniesiony z tytułu do czasopisma')
                            s = text[a:b]
                            break
                if poprz and poprz[2] == 'TYTUL' and not text[poprz[1]:a].strip(' .'):  # „Kościuszko. Tyg ¦ Poicsz.”
                    m = re.search(r'(?:^|(?<=[.!?”)\]»…])\s+)([^\W\d_][\w’]{0,11}\.?(?:\s?[^\W\d_][\w’]{0,6}\.)?)$', text[poprz[0]:poprz[1]])
                    if m and not (self.skroty.year == '1977' and self.wykaz(s)) and (self.wykaz(text[poprz[0] + m.start(1):b]) or not self.znane(s) and self.skroty.blisko(text[poprz[0] + m.start(1):b])):
                        out[i][0] = a = poprz[0] + m.start(1)
                        nowy = poprz[0] + len(text[poprz[0]:a].rstrip(' .'))
                        if nowy > poprz[0]:
                            poprz[1] = nowy
                        else:
                            out.pop(i - 1)
                            i -= 1
                        znak('początek skrótu przeniesiony z tytułu do czasopisma')
                        s = text[a:b]
                if not self.znane(s):
                    for m in list(re.finditer(r'(?<=[\w)\]”^][.!?J])\s*(?=[^\W\d_a-z])|(?<=[!?])\s+|\.{3}\s*', s))[::-1 if self.skroty.year == '1977' else 1]:  # „Przegląd prasy. Kuźn”
                        lewa, prawa = s[:m.start()].rstrip(' .') or s[:m.start()], s[m.end():]
                        if self.wykaz(prawa) and (len(norm(prawa)) > 1 or self.skroty.year == '1977') and (re.search(rf'[{L}]{{4}}', lewa) or ROLA.match(lewa)) and not self.znane(lewa):
                            nowe = self.rozbij_poczatek(text, a, a + len(lewa), bool(i) and out[i - 1][2] == 'AUTOR')
                            out[i:i + 1] = nowe + [[a + m.end(), b, l]]
                            i += len(nowe)
                            znak('tytuł lub autor wydzielony z czasopisma')
                            a, s = a + m.end(), prawa
                            break
                if not self.znane(s) and re.fullmatch(rf'{SURNAME}\s[{U}]\.?', s) and key(s.split()[0]) in self.nazwiska and not any(e[2] == 'AUTOR' for e in out):
                    out[i][2] = 'AUTOR'  # „Kłossowicz J. 51/52:10”
                    znak('autor wzięty za czasopismo')
                elif not self.znane(s) and text.lstrip()[:1] == ';' and i == 0 and (re.match(r'\s?,', text[b:]) or s.endswith('...')) and re.search(rf'[{L}]{{4}}', s) \
                        and self.wprost[norm(s)] < max(2, self.przecinek[norm(s)]):  # „; Wiosna, 20:2” – tytuł, czasopismo jak wyżej
                    out[i][2] = 'ADNOTACJA' if s.startswith(('sprost', 'z ')) else 'TYTUL'
                    znak('tytuł wzięty za czasopismo')
            i += 1
        if out and out[0][2] == 'TYTUL' and not any(e[2] == 'AUTOR' for e in out):  # „Jabłonowski Władysław': Książka nie na czasie”
            a, b, l = out[0]
            m = PODPIS.match(text[a:b])
            if m and (m[1][0] == '[' or key(m[3]) in self.imiona and key(m[2]) not in self.imiona and m[2].lower() not in self.pospolite):
                out[0:1] = [[a, a + m.end(1), 'AUTOR'], [a + m.end(), b, l]]
                znak('autor wyjęty z tytułu')
        if len(out) > 1 and out[0][2] == 'AUTOR' and re.match(r'\s?:\s*\[Inc', text[out[0][1]:]) and re.fullmatch(rf'[{U}][{L}]+(?:\s[{U}{L}]{{2,}})+', text[out[0][0]:out[0][1]]) and key(text[out[0][0]:out[0][1]].split()[0]) not in self.nazwiska:  # „Marsz Mokotowa: [Inc.] Nie grają nam surmy…”
            out[0][2] = 'TYTUL'
            znak('tytuł wzięty za autora')
        if self.skroty.year != '1946':
            for i in range(len(out) - 1, -1, -1):  # „Zgon (1976). Not. TgP 4:7”
                a, b, l = out[i]
                m = NOTA.search(text[a:b]) if l == 'TYTUL' else None
                if m:
                    out[i:i + 1] = [[a, a + len(text[a:a + m.start()].rstrip(' .')), l], [a + m.start(1), b, 'ADNOTACJA']]
                    znak('określenie notatki wydzielone z tytułu')
        # „Dożywocie. Rec. t.: Brzoza Jan: „Dożywocie” w Bytomiu”
        res = []
        for a, b, l in out:
            m = RECENZJA.search(text[a:b]) if l == 'TYTUL' else None
            if not m or b - a < 8 and m.end() < b - a or text[a] == '[' and text[b - 1] == ']':
                res.append([a, b, l])
                continue
            przed = text[a:a + m.start()].rstrip(' .')
            if przed.strip():
                res.append([a, a + len(przed), 'TYTUL'])
            res.append([a + m.start(1), a + m.end(1), 'RODZAJ_DZIELA_ZALEZNEGO'])
            znak('recenzja wydzielona z tytułu')
            r0 = a + m.end()
            if r0 >= b:
                continue
            k = re.match(rf'({OSOBA}|{KRYPTONIM}|\[{OSOBA}\]\s?[^:]{{1,12}}?|[^\W\d_][\w.-]{{1,11}}(?=:))\s*(?::\s*|\.?\s*$)', text[r0:b])
            if k:
                res.append([r0, r0 + k.end(1), 'AUTOR'])
                r0 += k.end()
            if text[r0:b].strip(' .:'):
                res.append([r0, b, 'TYTUL'])
        out, nowe = res, []
        for x, y in zip(out, out[1:]):
            s, t = text[x[0]:x[1]], text[y[0]:y[1]]
            m = re.search(r'(?<=[\s.])Tłum\.?$', s) if x[2] == 'TYTUL' and y[2] == 'AUTOR' and t[0] == '[' else None
            if m:  # „Praga. Tłum ¦ [Mieczysław Kofta] M. K.”
                nowe.append([x[0] + m.start(), x[1], 'OZNACZENIE_RODZAJU_WSPOLPRACY'])
                x[1], y[2] = x[0] + len(s[:m.start()].rstrip(' .')), 'WSPOLAUTOR'
                znak('tłumacz wydzielony z tytułu')
            elif x[2] == 'TYTUL' and re.fullmatch(r'(?:Tłum|Tł|Reż|Przeł)\.?', s) and y[2] in ('TYTUL', 'AUTOR'):  # „Tłum. ¦ E. Martuszewski”
                x[2], y[2] = 'OZNACZENIE_RODZAJU_WSPOLPRACY', 'WSPOLAUTOR'
                znak('tłumacz wydzielony z tytułu')
            elif x[2] == 'AUTOR' and re.match(r'Pamięci\s', s):
                x[2] = 'TYTUL'
                znak('tytuł wzięty za autora')
            m = re.match(rf'[{U}]\.\s?', t)
            if x[2] == 'AUTOR' and y[2] == 'CZASOPISMO' and re.fullmatch(rf'[{U}]\.', s) and m and not self.wykaz(t) and self.znane(t[m.end():]):  # „A. ¦ M. Ż.W-wy”
                x[1], y[0] = y[0] + len(m[0].rstrip()), y[0] + m.end()
                znak('inicjał przeniesiony z czasopisma do autora')
        res, out = [], sorted(out + nowe)
        for a, b, l in out:
            m = ROLA.match(text[a:b]) if l == 'TYTUL' else None
            if m and len(text[a:b]) - m.end() < 8 or m and text[a + m.end():a + m.end() + 1] in ('.', ':'):  # „Rondo. Tł. A. Czerny”
                res += self.rozbij_poczatek(text, a, b)
                znak('tłumacz wydzielony z tytułu')
            else:
                res.append([a, b, l])
        assert all(x[1] <= y[0] for x, y in zip(res, res[1:])) and all(text[a:b].strip() for a, b, _ in res), (text, res)
        return res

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
    g = lambda t, e: [(l[:5], t[a:b]) for a, b, l in p.uklad(t, [[t.index(x), t.index(x) + len(x), l] for x, l in e])]
    assert g('Kościuszko. Tyg. Powsz. nr 3 s. 1', [('Kościuszko. Tyg', 'TYTUL'), ('Powsz.', 'CZASOPISMO'), ('nr 3 s. 1', 'NUMER_CZASOPISMA')])[:2] == [('TYTUL', 'Kościuszko'), ('CZASO', 'Tyg. Powsz.')]
    assert g('Zemsta. Rec. t.: Brzoza Jan: O Zemście. Kuźn. nr 1', [('Zemsta. Rec. t.: Brzoza Jan: O Zemście', 'TYTUL'), ('Kuźn.', 'CZASOPISMO')]) == \
        [('TYTUL', 'Zemsta'), ('RODZA', 'Rec. t.:'), ('AUTOR', 'Brzoza Jan'), ('TYTUL', 'O Zemście'), ('CZASO', 'Kuźn.')]
    assert g('Przegląd prasy. Kuźn. nr 1', [('Przegląd prasy. Kuźn.', 'CZASOPISMO')]) == [('TYTUL', 'Przegląd prasy'), ('CZASO', 'Kuźn.')]
    assert g('; Koniec świata, nr 62 s. 5', [('Koniec świata', 'CZASOPISMO')]) == [('TYTUL', 'Koniec świata')]
    assert g('[W:] Na Zmartwychwstanie (1907 rok). Kai. Ludowca s. 153.', [('Na Zmartwychwstanie (1907 rok). Kai', 'TYTUL'), ('Ludowca', 'CZASOPISMO')]) == [('TYTUL', 'Na Zmartwychwstanie (1907 rok)'), ('CZASO', 'Kai. Ludowca')]
    assert g('O buduj się Warszawo. Kai. Warsz. s. 118', [('O buduj się Warszawo', 'TYTUL'), ('Kai', 'TYTUL'), ('Warsz.', 'MIEJSCE_WYDANIA'), ('s. 118', 'OPIS_FIZYCZNY')]) == [('TYTUL', 'O buduj się Warszawo'), ('CZASO', 'Kai. Warsz'), ('NUMER', 's. 118')]
    assert g('/Id.J: Nahum. Arg 26:15', [('/Id.J: Nahum', 'TYTUL'), ('Arg', 'CZASOPISMO')]) == [('TYTUL', 'Nahum'), ('CZASO', 'Arg')]
    assert not IDEM.match('Idzie wiosna') and not IDEM.match('[Idzikowski J.]') and IDEM.match('[Id.J. KP 207:4') and IDEM.match('£ld.J. ŻW')
    assert g('; Rob.: Huragan, nr 87 s. 4', [('Rob.: Huragan', 'TYTUL'), ('nr 87 s. 4', 'NUMER_CZASOPISMA')])[:2] == [('CZASO', 'Rob.'), ('TYTUL', 'Huragan')]
    assert g('Zet. Cl. Wlkp. nr 1', [('Zet', 'TYTUL'), ('Cl.', 'TYTUL'), ('Wlkp.', 'CZASOPISMO')]) == [('TYTUL', 'Zet'), ('CZASO', 'Cl. Wlkp.')]
    assert g("Jabłonowski Władysław': Książka. Kuźn.", [("Jabłonowski Władysław': Książka", 'TYTUL'), ('Kuźn.', 'CZASOPISMO')])[:2] == [('AUTOR', "Jabłonowski Władysław'"), ('TYTUL', 'Książka')]
    print('ok')
