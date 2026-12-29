"""Porządkowanie nazw: skróty czasopism, osoby, hasła i miejsca zniekształcone przez OCR.

Reguły i wykazy powstały z przeglądu indeksów biblioteki."""
import re
import unicodedata
from collections import defaultdict
from functools import lru_cache

from rapidfuzz import fuzz, process

from dane_wejsciowe import POZOSTALE, abbreviations
from gramatyka import norm

# --- czasopisma ---
# kody z 1977, których brak w wykazie skrótów albo są w nim zniekształcone („JjCP” = KP)
KODY_1977 = {'TgP': 'Tygodnik Powszechny', 'TgD': 'Tygodnik Demokratyczny', 'ŻW': 'Życie Warszawy', 'ZW': 'Życie Warszawy', 'ZSzt': 'Zielony Sztandar', 'L': 'Literatura', 'PR': 'The Polish Review', 'LitS': 'Literatura na Świecie', 'KP': 'Kurier Polski', 'JKP': 'Ilustrowany Kurier Polski', 'MczL': 'Miesięcznik Literacki', 'MęzL': 'Miesięcznik Literacki', 'AUWr': 'Acta Universitatis Wratislaviensis',
             'TgKJ': 'Tygodnik Kulturalny', 'TgKl': 'Tygodnik Kulturalny', 'Tgk': 'Tygodnik Kulturalny', 'KJ': 'Kultura', 'LjtŚ': 'Literatura na Świecie', 'UtŚ': 'Literatura na Świecie',
             'JJtŚ': 'Literatura na Świecie', 'IjtŚ': 'Literatura na Świecie', 'Ljtg': 'Literatura na Świecie', 'Li(Ś': 'Literatura na Świecie', 'ŁątŚ': 'Literatura na Świecie', 'Węz': 'Więź', 'WęZ': 'Więź',
             'RkL': 'Rocznik Literacki', 'JCino': 'Kino', 'Odg£': 'Odgłosy', 'Pp': 'Państwo i Prawo', 'InKl': 'Informacja Kulturalna', 'Kuj': 'Kulisy', 'SovKl': 'Sovetskaja Kultura',
             'QłSz': 'Głos Szczeciński', 'GIL': 'Głos Ludu', 'KjŻ': 'Kobieta i Życie'}


# zapisy ustalone z kontekstu przy przeglądzie indeksu czasopism
# pozycje sklejone przez OCR w jeden wiersz wykazu 1946 („… Kai. Ludowca — Kalendarz Ludowca Kai. Mój Dom — …”) albo bez myślnika
SKLEJONE_1946 = {'Spraw. Pozn. T. P. N': 'Sprawozdania Poznańskiego Towarzystwa Przyjaciół Nauk', 'Jedność L': 'Jedność Ludowa', 'Jedność Mazow': 'Jedność Mazowiecka', 'Jedność Nar': 'Jedność Narodowa', 'Jęz. Pol': 'Język Polski', 'Kal. Ewang': 'Kalendarz Ewangelicki', 'Kal. Gł. L': 'Kalendarz Głosu Ludu',
                 'Kal. Gościa Niedz': 'Kalendarz Gościa Niedzielnego', 'Kal. Górniczy': 'Kalendarz Górniczy', 'Kal. Inf. dla Rodziców i Opiekunów': 'Kalendarz Informator dla Rodziców i Opiekunów', 'Kal. Ludowca': 'Kalendarz Ludowca',
                 'Kal. Mój Dom': 'Kalendarz Mój Dom', 'Kal. Naucz. Pol. na Obczyźnie': 'Kalendarz Nauczyciela Polskiego na Obczyźnie', 'Kal. Samopomocy Chł': 'Kalendarz Samopomocy Chłopskiej', 'Kal. Słow': 'Kalendarz Słowiański', 'Kal. Warsz': 'Kalendarz Warszawski',
                 'Ilustr. Kal. Chł': 'Ilustrowany Kalendarz Chłopski', 'Kam': 'Kamena', 'Książka i Kult': 'Książka i Kultura', 'K. Codz': 'Kurier Codzienny', 'K. Pop': 'Kurier Popularny', 'K. Sport': 'Kurier Sportowy', 'K. Szczec': 'Kurier Szczeciński', 'K. Wlkp': 'Kurier Wielkopolski',
                 'Kuźn': 'Kuźnica', 'Kwart. Hist': 'Kwartalnik Historyczny', 'Latarnia Mor': 'Latarnia Morska', 'Łowiec Pol': 'Łowiec Polski', 'Mł. Rzeczposp': 'Młoda Rzeczpospolita', 'Mł. Pióra': 'Młode Pióra', 'Mł. Ż': 'Młode Życie', 'Mł. Opol': 'Młody Opolanin',
                 'Mł. Zaw': 'Młody Zawodowiec', 'Mł. Idą': 'Młodzi Idą', 'Mł. Morska': 'Młodzież Morska', 'Mł. Demokr': 'Młoda Demokracja', 'Moda i Ż. Prakt': 'Moda i Życie Praktyczne', 'Monitor Pol': 'Monitor Polski', 'Msza Św': 'Msza Święta', 'Praca Ośw': 'Praca Oświatowa',
                 'Akademik Wroc': 'Akademik Wrocławski', 'Biul. Wydz. Młodz. C. K. Żydów Pol': 'Biuletyn Wydziału Młodzieżowego Centralnego Komitetu Żydów Polskich', 'Chł. Droga': 'Chłopska Droga', 'Chł. Ż. Gospod': 'Chłopskie Życie Gospodarcze', 'Expr. Pozn': 'Express Poznański',
                 'Marynarz Pol': 'Marynarz Polski', 'N. i Czyn': 'Nauka i Czyn', 'Niedz': 'Niedziela', 'Nowa Szk': 'Nowa Szkoła', 'Nowe Ż': 'Nowe Życie', 'Ośw. Rolnicza': 'Oświata Rolnicza', 'Pol. Zbroj': 'Polska Zbrojna', 'Przegl. Księg': 'Przegląd Księgarski',
                 'Przegl. Socjalist': 'Przegląd Socjalistyczny', 'Przegl. Wlkp': 'Przegląd Wielkopolski', 'Przegl. Filozof': 'Przegląd Filozoficzny', 'Pam. Lit': 'Pamiętnik Literacki', 'Pam. Bibl. Kórn': 'Pamiętnik Biblioteki Kórnickiej', 'Now. Opol': 'Nowiny Opolskie',
                 'Gł. Nar': 'Głos Narodu', 'Gł. Wlkp': 'Głos Wielkopolski', 'Gł. Rob': 'Głos Robotniczy', 'Żołn. Pol': 'Żołnierz Polski'}
DOPISANE = {'1946': SKLEJONE_1946 | {'Dz. Urzęd. Min. Ośw': 'Dziennik Urzędowy Ministerstwa Oświaty', 'Gł. Pracy': 'Głos Pracy', 'Kron. Pozn': 'Kronika Miasta Poznania', 'Meander9': 'Meander', 'Mój Przyj': 'Mój Przyjaciel', 'Teatr': 'Teatr', 'Gromada': 'Gromada', 'Świat i Pol': 'Świat i Polska', 'Świat i Ż': 'Świat i Życie', 'K. P': 'Ilustrowany Kurier Polski', '7. K. P': 'Ilustrowany Kurier Polski', 'N. i Szt': 'Nauka i Sztuka', 'K. Kaliski': 'Kurier Kaliski', 'Kocytider': 'Kocynder', 'ylr/cona': 'Arkona', 'Che?z': 'Checz',
                     'Gł. Naucz': 'Głos Nauczycielski', 'Tyg. JEarsz': 'Tygodnik Warszawski', 'JFies': 'Wieś', 'Świat Mł': 'Świat Młodych', 'Cl. Demokr': 'Głos Demokratyczny', 'Nowe Wyzwól': 'Nowe Wyzwolenie', 'Świetl': 'Świetlica Krakowska',
                     'Ml. Spóldz': 'Młody Spółdzielca', 'Mł. Spółdz': 'Młody Spółdzielca'},
            '1959': {'Spraw. PAN (Kr': 'Sprawozdania z Posiedzeń Komisji. Polska Akademia Nauk. Oddział w Krakowie', 'Karuz': 'Karuzela', 'Now.Tyg': 'Nowiny Tygodnia', 'Rocz. PTN na Obcz': 'Rocznik Polskiego Towarzystwa Naukowego na Obczyźnie', 'Rocz. bibl': 'Roczniki Biblioteczne', 'Rocz. Bibl. PAN w Kr': 'Rocznik Biblioteki Polskiej Akademii Nauk w Krakowie',
                     'Ż.Częst': 'Życie Częstochowy', 'Ż.olszt': 'Życie Olsztyńskie', 'Ż.Partii': 'Życie Partii', 'G.kr': 'Gazeta Krakowska', 'Kont': 'Kontynenty', 'Merkur. poi': 'Merkuriusz Polski', 'Kron. Pozn': 'Kronika Miasta Poznania', 'Przyjaźń': 'Przyjaźń', 'Nowa Kult': 'Nowa Kultura', 'Wrocł. Tyg. Katol': 'Wrocławski Tygodnik Katolików', 'Dz.L': 'Dziennik Ludowy', 'Dz. I': 'Dziennik Ludowy', 'Zesz. n. Uniw. Wrocł': 'Zeszyty Naukowe Uniwersytetu Wrocławskiego', 'Lit. I': 'Literatura Ludowa', 'Tyczach': 'Tygodnik Zachodni', 'Kram z Ilustr': 'Kram z Ilustracjami', 'Iryb. lit': 'Trybuna Literacka', 'Z.liU': 'Życie Literackie', 'Iryb* L': 'Trybuna Ludu', 'Twdrcz': 'Twórczość',
                     '%iad': 'Wiadomości', 'Sł. L': 'Słowo Ludu', 'Sl.L': 'Słowo Ludu', 'Sł.L*': 'Słowo Ludu', 'H-wy': 'Życie Warszawy', 'IT-wy': 'Życie Warszawy', 'Nowa Kulu': 'Nowa Kultura', 'Z. i Mysi': 'Życie i Myśl', 'Ż. i myil': 'Życie i Myśl', 'Mieści': 'Wieści',
                     'LiUradz': 'Literatura Radziecka', 'Sobótka półr. 1': 'Śląski Kwartalnik Historyczny Sobótka', '5 Rzek': '5 Rzek', 'Rzek': '5 Rzek', 'Tryb.L': 'Trybuna Ludu', 'Ternps modemes': 'Les Temps Modernes'},
            '1977': KODY_1977 | {'BUNESCO': 'Biuletyn Polskiego Komitetu do Spraw UNESCO', 'UkrK': "Ukrains'kij Kalendar"}}


def bez_znakow(s):
    s = s.lower().replace('ł', 'l')
    return ''.join(c for c in unicodedata.normalize('NFKD', s) if not unicodedata.combining(c))


# człony skrótów w odczytach OCR: „Kai.” = Kal., „Cl.” = Gł., „Noiv.” = Now.
CZLONY = {w: k for k, ws in {'Gł': 'Cl Gt GL Gl Cł Ct GŁ Ci', 'Kal': 'Kai Kał KaL Kai', 'Mł': 'Ml ML MI MŁ', 'Chł': 'Chi Chl Clił Clil ChŁ ChL', 'Tyg': 'Tvg 7yg Tyjr Tijg Tgg', 'Now': 'Noiv Noio Noto Nom', 'Żołn': 'Zolu Zola Żoln Zoln Żołu', 'Pam': 'Pani',
                             'Pol': 'Poi PoL Poł', 'Powsz': 'Poiosz Poicsz Poivsz Powśz', 'Opol': 'Opól OpoL', 'Słow': 'Slow Sloiv', 'Społ': 'Spoi Spol', 'Ż': 'Z', 'Zbroj': 'Zbrój', 'Lit': 'lit', 'Warsz': 'ITarsz JEarsz Warśz', 'Kult': 'Kuli'}.items() for w in ws.split()}


def popraw_czlony(s):
    return re.sub(r'\w+', lambda m: CZLONY.get(m[0], m[0]), s)


def szkielet(s):
    """Kształt słowa po OCR: litery mylone przez skaner dostają wspólny znak („Ż.IF-wy” = „Ż. W-wy”)."""
    s = re.sub(r'[\s.,;:\'’"„”()\[\]_•*-]', '', bez_znakow(s))
    s = re.sub(r'[ij][tfp](?=[a-z/])|jf|ff|»', 'w', s)
    s = re.sub(r'ic(?=[aiosy])|ir(?=y)', 'w', s)
    return s.translate(str.maketrans({**dict.fromkeys('1!|/ijt7', 'l'), **dict.fromkeys('fuvy', 'w'), '0': 'o', 'q': 'o', '5': 's', '8': 's', '2': 'z', '9': 'g', '£': 'e'}))


def tytul_czasopisma(full):
    """Sam tytuł, bez opisu wydawniczego doklejonego w wykazie skrótów."""
    full = re.split(r'\s(?:Organ|Pismo|Tygodnik i|Miesięcznik)\s|\s?[-–]?\s(?:Warszawa|Poznań|Lublin)?\s?19\d\d|\.\s?(?:Towarzystwo|Polskie Tow|Tygodnik|Wydawnic|Prezyd)|\s(?:Opolskie|Polskie|Łódzkie|Kieleckie) Tow|\sTowarzystwo\s(?=Mi|Sp)|\swydawany\s', full)[0]
    return re.sub(r'\sWyd$', '', re.sub(r'(?<=\w{4}) y$', 'y', full)).strip(' .,*•"”„')


class Skroty:
    """Wykaz skrótów rocznika z wyszukiwaniem odpornym na OCR."""

    def __init__(self, year):
        self.kody = year == '1977' or year in POZOSTALE and bool(POZOSTALE[year][3])  # zwarte kody wrażliwe na wielkość liter: ŻW to nie Zw
        self.year, self.znane, self.scisle, cel = year, {}, {}, defaultdict(set)
        for a, full in abbreviations(year):
            if norm(a) and 2 < len(full) < 160 and not re.search(r'\[\.\.\.\]| — ', full):
                if full[0].islower() and not full.startswith(('świat', 'śpiew', 'świetl')) or len(full) < 5 and full != a.strip(' .') and '.' in full:
                    continue  # w tym samym wykazie są skróty pospolite („t. – tom”)
                t = tytul_czasopisma(full) or full
                t = t[0].upper() + t[1:]
                self.scisle.setdefault(a.strip(' .,*•"'), t)
                self.znane.setdefault(norm(a), t)
                if len(norm(a)) > 1:
                    cel[szkielet(a)].add(t)
        self.znane |= {norm(k): v for k, v in DOPISANE.get(year, {}).items()}
        if not self.kody:
            for a, t in [*((a, self.znane.get(norm(a))) for a, _ in abbreviations(year)), *DOPISANE.get(year, {}).items()]:
                if t and norm(popraw_czlony(a)):
                    self.znane.setdefault(norm(popraw_czlony(a)), t)
        self.scisle = self.scisle | DOPISANE.get(year, {}) if self.kody else {}  # kody z 1977 różnią się wielkością liter: ŻW to nie Zw
        for k, v in DOPISANE.get(year, {}).items():
            if len(norm(k)) > 3:
                cel[szkielet(k)] = {v}
        self.cel = {k: next(iter(v)) for k, v in cel.items() if len(v) == 1}

    def tytul(self, raw):
        return self.znane.get(norm(raw)) or (self.znane.get(norm(popraw_czlony(raw))) if not self.kody else None)

    @lru_cache(maxsize=None)
    def blisko(self, raw):
        """Tytuł, jeśli zniekształcony skrót pasuje kształtem do dokładnie jednej pozycji wykazu."""
        core = re.sub(r'\s?\([^)]*\)?$', '', raw).strip(' .,*')
        if re.match(r'Progr|PgT', core):
            return None
        if self.kody:
            core = re.sub(r'\(?7\d(?:/7\d)?\)?$', '', core)
            if norm(core) in self.znane:
                return self.znane[norm(core)]
            s = szkielet(core)
            return self.cel.get(s) if len(core) >= 4 else None
        s = szkielet(core)
        if len(s) < 4:
            return None
        r = process.extract(s, list(self.cel), scorer=fuzz.ratio, limit=6)
        if not r:
            return None
        t = self.cel[r[0][0]]
        inne = max((x[1] for x in r if self.cel[x[0]] != t), default=0)
        slowo = re.fullmatch(r'[A-ZĄĆĘŁŃÓŚŹŻ][a-ząćęłńóśźż]+(?:\s[A-Za-ząćęłńóśźżŚŻŁ]+)*', core)  # czyste słowa: raczej inny tytuł niż błąd OCR
        prog = 97 if slowo else 84
        return t if r[0][1] >= prog and r[0][1] - inne >= (8 if r[0][1] >= 97 else 12) else None

    def zna(self, raw):
        return bool(self.tytul(raw)) or bool(self.blisko(raw))


# --- osoby ---
NIE_OSOBA = re.compile(r'(?:^|\s|-)(?:Teatr\w*|Zesp[óo]ł\w*|Studio|Instytut\w*|Republika|Stany|Konkurs\w*|Festiwal\w*|Szkoła|Klub|Rada|Ludowa|Modlitwa|Hymn\w*|Pochwała|Projekt|Awans|Ostrzegam|Przebudowa|'
                       r'Stylistyka|Psałterz|Rozmyślanie|Żywoty?|Pieśń|Teksty?|Prezes|Jubileusz|Poezje|Polska|Polskie|Litera|Scena|Kabaret|Estrada|Cyrk|Uniwersytet\w*|Akademia|Biblioteka|Muzeum|Zjednoczone|Literackie|Erotyk|Podziemnej)(?:\s|$|[.,])')
CZASTKI = {'de', 'von', 'van', 'da', 'di', 'la', 'le', 'du', 'del', 'z', 'i', 'y', 'of', 'des', 'der', 'yon', 'zu'}
V_IMIE = re.compile(r'\bY(?=inci\b|ig[eé]e|il’|al[ćeé]ry|ilmor|ladi|as[iy]l|ikto|icto|incen|icen|lad|last|esel|alen|aler|ac?la[vyś]|ary|iken|irgin|ojt|issar|jać|eljk|uk\b|inogr|inokur|ozne|apcar|yso[ck]|oloś|oron|osko|olod|itt|ito\b|er[ao]\b|śnjak|olkov|orob|iś)')
SLOW_IMIE = re.compile(r'(?:ij|ej|sla[vy]|mir|ila|ilo|aja|Ivan|Iyan|Boris|Petr|Pet[ae]r|Aleksand\w+|Nikoł\w+|Nikol\w+|Michai\w+|Michaił|Fedor|Anton|Il’ja|Jakov|Andrej|Stepan|Vladim\w+|Vasil\w+|Viktor|Konstantin|Stefan|Georgi|Vesel\w+|Muchtar|Platon|Dmitr\w+|Lev|Ley|Ol’ga|Anna|Natal\w+|Mira|Skender|Helena|Rasuł|Payel|Pavel|Dobri|Emil|Payl\w+|Ivo|Iyo|Joyan|Jovan|Boško|Dušan|Duśan|Muharem|Radoyan|Isak|Ilija|Nikołaj|Joyana|Milan|Mirosl\w+|Elena|Irina|Tat’jana|Galina|Vera|Yera)\b')


NAZWISKA = {'Śukfcn': 'Śukśin', 'KaUev': 'Kataev', 'Svctlov': 'Svetlov'}


def czysta_nazwa(sur, first):
    """„Petroy1ć, Veljko” -> „Petrović, Veljko”: cyfry w nazwisku, V odczytane jako Y, wersaliki po łączniku, resztki nawiasów."""
    def slowo(w, imie):
        w = re.sub(r'(?<=[^\W\d_])[1!](?=[^\W\d_]|$)', 'i', w)
        w = re.sub(r'^1(?=[^\W\d_])', 'I', re.sub(r'(?<=[^\W\d_])0(?=[^\W\d_]|$)', 'o', w)).replace('0’', 'O’')
        w = re.sub(r'(?<=\w)£|£(?=\w)', 'e', w)
        w = re.sub(r'(?<=[a-ząćęłńóśźż’])[A-ZĆ]$', lambda m: m[0].lower(), w)  # „SolochoY”
        w = w if w.startswith(('Mac', 'Mc', 'Le', 'La', 'De', 'Di')) else re.sub(r'(?<=[a-z])S(?=[a-z])', 'ś', w)  # „HaSek”, „SuSins’kij”
        return NAZWISKA.get(w, re.sub(r'[*/^_”“"\[\]()|]', '', w))
    raw_first = first
    first = re.split(r'\s?[\])](?:\s|$)', first)[0]  # „J. Z.] JZS.”
    first = re.sub(r'(?<=\.)[J7/]\s.*$|(?<=\.)\s?[J7]\s?\(.*$', '', first)  # „Z.J (kos)”, „W.J Alfa.”
    sur, first = ' '.join(slowo(w, 0) for w in sur.split()), ' '.join(slowo(w, 1) for w in first.split()) or raw_first
    sur, first = V_IMIE.sub('V', sur), V_IMIE.sub('V', first)
    cyr = SLOW_IMIE.search(first)
    if cyr or re.search(r'[oe]yi[cć]$|[oe]ysk(?:ij|i|y)$|[^r]oya$', sur):
        sur = re.sub(r'(?<=[^aeiou][oe])y(?=$|a$|i[cć]$|s[kc]|-)', 'v', sur)
        sur = re.sub(r'yi(?=li$)', 'vi', sur)
    if cyr:
        for a, b in (('Iyan', 'Ivan'), ('Iyo', 'Ivo'), ('Eyg', 'Evg'), ('Ley', 'Lev'), ('Joyan', 'Jovan'), ('Payl', 'Pavl'), ('Payel', 'Pavel'), ('slay', 'slav'), ('Radoyan', 'Radovan'), ('Stoyan', 'Stojan')):
            first = re.sub(rf'\b{a}' if a[0].isupper() else a, b, first)
        sur = re.sub(r'^Ey(?=[gt])', 'Ev', sur)
        sur = re.sub(r'^Sy(?=et)', 'Sv', sur)
    wielka = lambda s: re.sub(r"(?:(?<=-)|(?<=^[ODL][’']))[a-ząćęłńóśźż](?=\w{2})", lambda m: m[0].upper(), s)
    sur = wielka(sur)
    first = ' '.join(w.lower() if i and w.lower() in CZASTKI and '.' not in w else wielka(w) for i, w in enumerate(first.split()))
    if first.split()[:1] and first.split()[0] in ('Z', 'De', 'Von', 'Van', 'Da', 'Y') and re.match(r'[^\W\d_]{3}', first.split()[1:2][0] if first.split()[1:] else ''):
        first = first[0].lower() + first[1:]
    return sur.strip(' .,'), first.strip(' ,„”"')


# --- hasła rzeczowe ---
SAMODZIELNE = {'wiech': 'Wiech', 'deotyma': 'Deotyma', 'sewer': 'Sewer', 'adalis': 'Adalis', 'lamar': 'Lamar', 'rodaroda': 'Roda-Roda', 'tulsidas': 'Tulsi-Das', 'babur': 'Babur',
               'charitonoyic': 'Charitonović', 'mamedyeli': 'Mamedveli', 'lautrfiamont': 'Lautréamont', 'mollere': 'Molière', 'hermogenes': 'Hermogenes', 'anacreon': 'Anacreon', 'cleanthes': 'Cleanthes',
               'herodotus': 'Herodotus', 'herodotos': 'Herodotus', 'pindarus': 'Pindarus', 'pindaros': 'Pindarus', 'plutarchus': 'Plutarchus', 'plotjtarchos': 'Plutarchus', 'theocritus': 'Theocritus',
               'theophrastus': 'Theophrastus', 'thucydides': 'Thucydides', 'alkaios': 'Alkaios', 'archilochus': 'Archilochus', 'archilochos': 'Archilochus', 'athenaeus': 'Athenaeus', 'bakchylides': 'Bakchylides',
               'epicurus': 'Epicurus', 'epktetus': 'Epictetus', 'plotinus': 'Plotinus', 'menander': 'Menander', 'menandros': 'Menander', 'archmedes': 'Archimedes', 'aristonos': 'Aristonoos', 'demosthenes': 'Demosthenes',
               'eurypides': 'Eurypides', 'hesiodos': 'Hesiodos', 'origenes': 'Origenes', 'socrates': 'Socrates', 'xenophon': 'Xenophon', 'plethon': 'Plethon', 'hatifl': 'Hatifi', 'hatifi': 'Hatifi', 'cayanna': 'Cavanna',
               'rufinus': 'Rufinus', 'tiruvalluvar': 'Tiruvalluvar', 'ashokamitran': 'Ashokamitran', 'thanhle': 'Thanh-Le', 'laosze': 'Lao-Sze', 'cysy': 'Cy-Sy', 'nechtsobek': 'Necht-Sobek', 'wergil': 'Vergilius',
               'kossualeksandravicius': 'Kossu-Aleksandravičius', 'gomulicki': 'Gomulicki'}
_PRZYM = ('albańska amerykańska angielska arabska australijska azerbajdżańska bułgarska chińska czeska duńska fińska francuska grecka gruzińska hebrajska hinduska hiszpańska holenderska indyjska jakucka japońska '
          'jugosłowiańska kałmucka litewska ludowa łotewska malajska maryjska murzyńska niemiecka norweska perska peruwiańska polska rosyjska rumuńska serbska staropolska szwedzka turecka ukraińska węgierska włoska '
          'współczesna wojenna powojenna regionalna chłopska').split()
KANON = ['Literatura', 'Literatura dla dzieci i młodzieży', 'Literatura łacińska starożytna', 'Literatura łacińska średniowieczna', 'Literatura grecka nowożytna', 'Literatura bizantyńska', 'Poezja', 'Życie literackie',
         'Kontakty literatury i kultury polskiej z zagranicą', 'Biblia. Testamentum Novum', 'Biblia. Testamentum Vetus', 'Teatr Polskiego Radia', 'Radiowy teatr dla dzieci i młodzieży', 'Stylistyka i wersyfikacja', 'ZSRR', 'UNESCO',
         'Stany Zjednoczone Ameryki', 'Republika Federalna Niemiec', 'Niemiecka Republika Demokratyczna', 'Związek Socjalistycznych Republik Radzieckich', 'Teatr Telewizji', 'Teatr i film', 'Krytyka telewizyjna',
         'Teatr Polskiego Radia. Premiera miesiąca', 'Hero i Leander', 'Hymny homeryckie', 'Pieśń o Rolandzie', 'Psałterz floriański', 'Rozmyślanie przemyskie', 'Żywot Łazika z Tormesu', 'Życie nauki',
         'Biblia Królowej Zofii', 'Kwiatki świętego Franciszka', 'Niedziela pewnego małżeństwa w mieście przemysłowym średniej wielkości'] + [f'Literatura {p}' for p in _PRZYM]
_k = lambda s: re.sub(r'[^a-z]', '', bez_znakow(s))
KANON = {_k(x): x for x in KANON} | {'literatu': 'Literatura', 'litera': 'Literatura', 'literatur': 'Literatura', 'literatury': 'Literatura', 'telewizyjna': 'Krytyka telewizyjna', 'achinska': 'Literatura chińska',
                                    'hebrajska': 'Literatura hebrajska', 'norweska': 'Literatura norweska', 'literaturacz': 'Literatura czeska', 'ludowaliteratura': 'Literatura ludowa', 'literaturaeratuhinduska': 'Literatura hinduska', 'teatrupolskiegoradia': 'Teatr Polskiego Radia'}


def temat(base):
    """Hasło rzeczowe w formie kanonicznej albo zwykłym zapisem zdaniowym."""
    b = re.sub(r'^LIT\.\s?', 'LITERATURA ', base.replace('UTERATURA', 'LITERATURA')).strip(" .'•-*")
    k = _k(b)
    if k in KANON:
        return KANON[k]
    m = process.extractOne(k, list(KANON), scorer=fuzz.ratio, score_cutoff=88) if len(k) > 8 else None
    if m:
        return KANON[m[0]]
    b = b[:1] + b[1:].lower()
    return b if ' ' in b else re.sub(r'(?<=[-—])\w', lambda x: x[0].upper(), b)  # „Gdańsk-Gdynia”


def instytucja(base):
    """„POZNAŃ. TEATR LALKI I AKTORA” -> „Poznań. Teatr Lalki i Aktora”."""
    b = re.sub(r'TEATB', 'TEATR', re.sub(r'\.{2,}', '.', base))
    b = re.sub(r'^([A-ZĄĆĘŁŃÓŚŹŻ]+)[-,]\s(?=TEATR)', r'\1. ', b).replace('ŁÓDT TEATR', 'ŁÓDŹ. TEATR')
    b = b.replace(' 1M.', ' IM.')
    male = {'I', 'W', 'Z', 'NA', 'PRZY', 'POD', 'DLA', 'IM', 'O', 'ZA', 'DO', 'NR'}
    f = lambda m: m[0].lower() if m[0] in male and (b[m.end():m.end() + 1] != '.' or m[0] == 'IM') else m[0] if m[0] in ('TUR', 'OMTUR', 'ZASP', 'RTPD', 'ZZK') else m[0][:1] + m[0][1:].lower()
    return re.sub(r'[^\W\d_]+', f, b).strip(' .')


# --- miejsca ---
MIEJSCA_OCR = {'wvva': 'Warszawa', 'wwaf': 'Warszawa', 'wwax': 'Warszawa', 'hwa': 'Warszawa', 'rwa': 'Warszawa', 'ljwa': 'Warszawa', 'lwa': 'Warszawa', 'wrwa': 'Warszawa', 'varsava': 'Warszawa', 'varsovic': 'Warszawa', 'varsovie': 'Warszawa',
               'lodzl': 'Łódź', 'lodzj': 'Łódź', 'fozn': 'Poznań', 'kbln': 'Kolonia', 'biga': 'Ryga', 'riga': 'Ryga', 'lubi': 'Lublin', 'ki': 'Kraków', 'kau': 'Katowice', 'kal': 'Kalisz', 'kosz': 'Koszalin', 'ziel': 'Zielona Góra',
               'biel': 'Bielsko-Biała', 'biala': 'Bielsko-Biała', 'gora': 'Zielona Góra', 'giniind': 'Schwäbisch Gmünd', 'schwabischgmund': 'Schwäbisch Gmünd', 'schwabischgmiind': 'Schwäbisch Gmünd', 'aaran': 'Aarau', 'sf': 'Haga',
               'ofo': 'Ufa', 'napoik': 'Nalczyk', 'bemoszwajc': 'Berno', 'nicei': 'Nicea', 'nicc': 'Nicea', 'romae': 'Rzym', 'vienna': 'Wiedeń', 'munich': 'Monachium', 'athena': 'Ateny', 'tirane': 'Tirana', 'cesten': 'Czeski Cieszyn',
               'ziirich': 'Zurych', 'kolo': 'Koło', 'cestesin': 'Czeski Cieszyn', 'upsala': 'Uppsala', 'neuchatcl': 'Neuchâtel', 'neuchalel': 'Neuchâtel', 'cclle': 'Celle', 'letchwortb': 'Letchworth', 'letchworthherts': 'Letchworth', 'newtownmontgomeryshire': 'Newtown',
               'newtonmontgomeryshire': 'Newtown', 'halternwestfalia': 'Haltern', 'iikutsk': 'Irkuck', 'izevsk': 'Iżewsk', 'famham': 'Farnham', 'taipeitaiwan': 'Tajpej', 'hallesalle': 'Halle', 'kujbysev': 'Kujbyszew',
               'taskent': 'Taszkent', 'erevan': 'Erywań', 'rostovnd': 'Rostów nad Donem', 'karachi': 'Karaczi', 'chicagoessen': 'Chicago', 'belastok': 'Białystok', 'schoneberg': 'Schöneberg', 'tubingen': 'Tybinga',
               'miilheim': 'Mülheim', 'osnabruck': 'Osnabrück', 'lorchwiirtt': 'Lorch', 'lorchwurtt': 'Lorch', 'badharzburg': 'Bad Harzburg', 'beoppad': 'Belgrad', 'knechtsteden': 'Knechtsteden', 'jonkoping': 'Jönköping', 'lisboa': 'Lizbona', 'oxford': 'Oksford'}
NIE_MIEJSCE = set('herts surrey conn michigan italy germany westgermany westfalia bawaria szkocja wielkabrytania niemcy niemcyzachodnie baden'.split())


# --- wydawcy ---
def wydawca(x):
    x = re.sub(r'\s+', ' ', x).strip(' .,[]„”"')
    x = re.sub(r'(?<=[a-ząćęłńóśźż])-\s?(?=[a-ząćęłńóśźż])', '', x)
    x = re.sub(r'\s(?:19\d\d.*|T\. ?\d+|o)$', '', x)
    x = re.sub(r'^(?:(?:Nakł(?:adem)?|Nakl|Sgł|Wydawn|Wyd|Księg|Druk)\.?\s)+(?=[A-ZŁŚŻ„])', '', x).strip(' .,„”"')
    if re.match(r'(?:Czy[tuLlc]|Czytelnik)', x) and len(x) < 13:
        return 'Czytelnik'
    if re.match(r'[0O]ssol', x):
        return 'Ossolineum'
    if re.search(r'Wychod[źżz]', x) and 'Przymus' in x:
        return 'Polski Związek Wychodźstwa Przymusowego w Hanowerze'
    if x.startswith('Lamus'):
        return 'Lamus'
    if re.match(r'Gebeth', x):
        return 'Gebethner i Wolff'
    return x


if __name__ == '__main__':
    s = Skroty('1959')
    assert s.blisko('Ż.IF-wy') == 'Życie Warszawy' and s.blisko('St. powsz') == 'Słowo Powszechne' and s.blisko('Wspótcz') == 'Współczesność'
    assert Skroty('1946').blisko('Tyg. Poicsz') == 'Tygodnik Powszechny' and not Skroty('1946').blisko('Sitwa') and not Skroty('1946').blisko('Piast')
    assert czysta_nazwa('Petroy1ć', 'Veljko') == ('Petrović', 'Veljko') and czysta_nazwa('Yinogradoy', 'Anatolij') == ('Vinogradov', 'Anatolij')
    assert czysta_nazwa('Bailey', 'Charles') == ('Bailey', 'Charles') and czysta_nazwa('Dołęga-mostowicz', 'Tadeusz')[0] == 'Dołęga-Mostowicz'
    assert czysta_nazwa('Słojewski', 'J. Z.] JZS.') == ('Słojewski', 'J. Z.') and czysta_nazwa('Yeats', 'William') == ('Yeats', 'William')
    assert temat('LITERA TURA DUŃSKA') == 'Literatura duńska' and instytucja('POZNAŃ. TEATR LALKI I AKTORA') == 'Poznań. Teatr Lalki i Aktora'
    assert wydawca('Nakł. Księg. S. Kamiński') == 'S. Kamiński' and wydawca('CzyL') == 'Czytelnik'
    assert czysta_nazwa('Gor’kij', 'Maksim')[0] == 'Gor’kij' and czysta_nazwa('Kubikowski', 'Z .')[1][0] == 'Z' and czysta_nazwa('Jantek', 'Z Bugaja')[1] == 'z Bugaja'
    assert Skroty('1977').scisle['ŻW'] == 'Życie Warszawy' and Skroty('1977').scisle['Zw'] == 'Zwrot' and 'tom' not in Skroty('1977').znane.values()
    print('ok')
