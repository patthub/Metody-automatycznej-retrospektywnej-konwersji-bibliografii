"""Ścisła gramatyka rekordu PBL: tekst -> encje + informacja, czy opis został rozpoznany w całości.

Rekord jest „pewny” tylko wtedy, gdy poza interpunkcją nie został żaden nierozpoznany fragment
i czasopismo jest w słowniku skrótów rocznika. Pozostałe trafiają do odczytu przez model językowy.
Etykiety i granice wg dane/adnotacje/WYTYCZNE.md.
"""
import re
from collections import Counter

from rapidfuzz import fuzz, process

U = 'A-ZĄĆĘŁŃÓŚŻŹÀ-ÖØ-ÞČĎĚŇŘŠŤŮŽĹĽŔĂŐŰĐĞİ'
L = 'a-ząćęłńóśżźß-öø-ÿčďěňřšťůžĺľŕăőűđğı'
SUR = rf"(?:(?:de|von|van|da|di|la|le|d'|Mc|Mac|O')\s?)?[{U}][{L}’']+(?:\s?[-—]{{1,2}}\s?[{U}]?[{L}’']+|\s{{2,}}[{L}]+)*"
INI = rf'(?:[{U}][{L}]?|0)\s?\.(?:\s?-?\s?(?:[{U}]|Ch|Sz|Cz|Th|Ph)\s?\.){{0,2}}'
FIRST = rf'[{U}][{L}]{{2,}}(?:\s[{U}][{L}]{{2,}}|\s?[{U}]\.)?'
PSEUD = rf'\s?\(?(?:[{U}{L}]{{1,12}}\.?\s?){{1,3}}\)?\.?'

# Numeracja: „nr 5/6 s. 7—8”, „12:3—4”, „t. 12 s. 180-2”, „R. 25: 1946/47 nr 6 s. 86”, „nr z XII s. 3”, „z 14 VIII:5”
P = r'\d+[a-z]?(?:\s?[-—–/]{1,2}\s?[\dlI]+[a-z]?)*'
PG = rf'{P}(?:\s?,\s?{P}(?![\d/—–-]*\s?:))*'
ROM = r'[IVX]+(?:\s?[/—-]\s?[IVX]+)*'
NR = rf'(?:{P}|z\s(?:\d+(?:\s?/\s?\d+)?\s)?{ROM}|z\.\s?\d+)'
NUM = re.compile(rf"""(?:(?<![\w.])|(?<=[a-ząćęłńóśźż.])(?=\d+(?:/\d+)?:))(?:
    (?:R\.\s?\d+\s?:?\s?)?(?:(?:za\s)?(?:19)\d\d(?:/(?:19)?\d\d)?\s?:?,?\s?)?(?:[Tt]\.\s?\d+\s?(?:\(\d+\))?\s?:?,?\s?)?(?:(?:z|zesz)\.\s?{P}\s?)?
      (?:nr\s?{NR}\s?(?:\(\d+(?:/\d+)?\)\s?)?,?\s?)?s{{1,2}}\s?\.\s?{PG}
  | (?:R\.\s?\d+\s?:?\s?)?(?:(?:19)\d\d(?:/(?:19)?\d\d)?\s?:?\s?)?(?:[Tt]\.\s?\d+\s?)?nr\s?{NR}(?:\s?:\s?{PG})?
  | (?:R\.\s?\d+\s?|[Tt]\.\s?\d+\s?)?\d+(?:\s?/\s?\d+)?\s?(?:\(\s?\d+(?:/\d+)?\s?\))?\s?:\s?{PG}
  | (?:\d+\s)?z\s\d+(?:/\d+)?\s{ROM}\s?(?::\s?{PG}|s\.\s?{PG})
)(?![\w:])""", re.X)

CITY = (r"(?:W\s?[-~—.]\s?w\s?a|Wwa|Warszawa|Warsz\.|Kraków|Krak\.|Kr\.|Poznań|Pozn\.|Wrocław|Wrocł\.|Wr\.|Łódź|Lublin|Lubl\.|Lub\.|Katowice|Kat\.|Gdańsk|Gd\.|"
        r"Gdynia|Toruń|Tor\.|Bydgoszcz|Bydg\.|Szczecin|Szczec\.|Opole|Białystok|Białyst\.|Olsztyn|Olszt\.|Rzeszów|Rzesz\.|Kielce|Częstochowa|Zakopane|Sopot|"
        r"Londyn|London|Paryż|Paris|Praha|Praga|Moskva|Moskwa|Leningrad|Kiiv|Kijów|Berlin|Wien|Wiedeń|Roma|Rzym|Milano|Budapest|Budapeszt|Bern|Bucureşti|"
        r"Bratislava|Sofija|Sofia|Beograd|Zagreb|München|Stuttgart|Leipzig|Lipsk|Frankfurt a\.\s?M\.|New York|Nowy Jork|Chicago|Jerozolima|Tel-Aviv|Hamburg|Zielona Góra|Radom|Płock|Cieszyn|Tarnów|Sandomierz|Wilno|Lwów|"
        # „Frankfurt am Main: Suhrkamp, 307 s.” – przy tym zapisie miejscem jest każda nazwa przed dwukropkiem
        rf"[{U}][{L}]+(?:\s(?:am|[{U}][{L}]+)){{0,2}}(?=\]?:\s[^:;]{{2,70}},\s\[?\d{{1,4}}\]?\s?s(?:\.|$)))")
PLACE = re.compile(rf'(?<![\w-]){CITY}(?:\s?[-—,]\s?{CITY})*(?=[\s,.:]|$)')
YEAR = r'\[?1[89]\d\d(?:\s?[/—-]\s?(?:19)?\d\d)?\]?'
PHYS = r'ss?\s?[.•*]\s?(?:[\dXVIL]+)(?:\s?,\s?(?:\d+\s?)?(?:nlb|tabl|il|ilustr|portr|bibliogr|errata|mapa|mapy|map|nuty|faks|rys|fot|err|k|s|tab|indeks|wykr|rycin|ryc|\d+)\b\.?(?:\s?\d+)?(?:\s(?:nlb|portr|il|tabl)\b\.?)?|\s?\+\s?\d+)*'
# od 1980: „Wwa: MON, 302 s., 12 nlb., tabl., il.”
PHYS = rf'(?:{PHYS}|(?:\d{{1,4}}|\[\d{{1,4}}\])\s?s(?:\.|$)(?:\s?,\s?(?:\d+\s?)?(?:nlb|tabl|il|portr|bibliogr|err|mapa|mapy|map|nuty|faks|rys|fot|tab|indeks|wykr|k|s)\b\.?(?:\s(?:nlb|portr|il|tabl)\b\.?)?)*)'
EDITION = r'[Ww]yd\s?\.\s?(?:[\dlI]+|nowe)(?:\s(?:popr|rozszerzone|rozsz|zmien|uzup|przejrz|krajowe|nowe|i|\[krajowe\])\.?)*'
BOOK = re.compile(rf'(?P<ed0>{EDITION})?[\s.,]*(?P<place>{PLACE.pattern})\s?[,:]?\s?(?P<year0>{YEAR})?[\s,.]*(?P<pub>(?!ss?\s?\.|[Ww]yd\s?\.\s?\d)[{U}„"][^,;:\[\]]{{0,58}}?)?\s?,?\s?(?P<ed>{EDITION})?[\s,]*(?P<year>{YEAR})?[\s,.]*(?P<phys>{PHYS})?(?=[\s.,;\[]|$)')

# wariant z obowiązkowym opisem fizycznym: „Warszawa J. Mortkowicz, ss. 132, 2 nlb.”
BOOK_PHYS = re.compile(BOOK.pattern.replace(',;:\\[\\]]{0,58}?', ';:\\[\\]]{0,75}?').replace(f'(?P<phys>{PHYS})?', f'(?P<phys>{PHYS})'))
assert BOOK_PHYS.pattern != BOOK.pattern

ROLE = r'(?:(?:[Zz]\s(?:ang|ros|niem|franc|fr|czes|węg|hiszp|wł)\.\s?)?[Tt]łum|Tł|Sc|Wyk|Realiz|Dialogi|Teksty?|Kier|Przyg|Prow|Aut|Spolszcz|Przygot|Libretto|Układ|Przeł|Przekł|Oprac|Opr|Red|Rys|Il|Ilustr|Wstęp|Wybór|Wybrał[a]?|Przedm|Posł|Reż|Scenogr|Muz|Adapt|Fot|Zebrał[a]?|Kom red|Słowo wst|Okł|Insc|Dekor|Chor)(?:\s?\.)?(?:,?\s(?:i|oraz)?\s?(?:oprac|wstęp|wybór|koment|przedm|posł|tł|il|rys|red|reż|scenogr|graf|przypisy|noty?|przekł|muz|insc|adapt|wst)\.?)*\s?:?|(?:[Pp]od [Rr]ed)\s?\.'
NAT = rf'(?:{INI}\s?){SUR}|[{U}][{L}]{{2,}}\s{SUR}'
CONTR = re.compile(rf'(?<![\w])(?P<role>{ROLE})\s?(?P<names>(?:{NAT})(?:\s?(?:,|i|oraz)\s(?:{NAT}))*)(?=[\s.,;:)\]]|$)')
NOTE = re.compile(r"[\[{][^\[\]{}]{2,}[\]}]\.?|\[[^\[\]{}]{2,}$|(?:/['’\"“”\"]|/\s?~|£|\sf(?=(?:z|not|spraw|wspomn|rec|o|art|rozm|dot|fragm|m\.)\b))[^\[\]{}£]{2,}?(?:J|7|/|\]|\}|j)\.?$")
MARK = re.compile(r"^(?:\d{1,5}[a-z]?\s?[.,-]\s+(?=\S)|[A-ZĄĆĘŁŃÓŚŻŹ-]{3,}(?:\s[A-ZĄĆĘŁŃÓŚŻŹ-]{2,}){1,2}\.\s+(?=\S)|[-\[]?Fragm\.?\s?:?\s?\][.:]?|[\[/£f'’\"({]{0,3}(?:W|P|Pr|Dr)\s?:\s?[\])}J7]{0,2}|\[?(?:Wiersze?|Proza|Prz?edr|W ks\. zb)\s?\.?:\]?|Repertuar\.)\s*")
DERIV = re.compile(r"^[;\s]*(?P<d>[\[/£f({]{0,2}'?(?:polem|odp|nawiąz|sprost|replika|Rec|Reo|Omów|Omówienie|Sprawozdania|Wypowiedź|Wypow|Rec\. t|Wywiad|Ankieta)\s?\.?\s?:\s?(?:[\])}]|[J7](?![\w.])){0,2}|(?:Wywiad|Wyw)(?=\.))[.\s]*")
NOTEWORD = r'z\s|not|spraw|wspomn|rec|o\s|art|rozm|dot|fragm|m\.\s?in|nt|wypow|wyst|przedr|fot|omów|pt\.|w\s|także|tł|il|cykl|felieton|inf|rys|krót'
SEE = re.compile(rf'^[;\s]*(?:(?:Nagr|Rec|Rec\.\s?t|Omów|Sprost|Polem)\s?\.?\s?)?[Zz]ob\.(?:\stakże)?\s(?:nr\s)?(?P<nr>\d+[a-z]?)(?:\s?[IVX]+)?(?:\s?,\s?(?:\d+[a-z]?\s?[IVX]*|[IVX]+))*')
AUTH_INI = rf'{SUR}\s{INI}'
AUTH_BR = rf'(?:\[|[/£^]["“^\'’]?)\s?{SUR}\s?(?:{INI}|{FIRST}|[{U}])\s?[\]J}}/1lj7]{PSEUD}'


def norm(s):
    """Klucz porównywania skrótów: bez interpunkcji, spacji i typowych pomyłek OCR."""
    s = s.lower().translate(str.maketrans('ąćęłńóśżź1!|', 'acelnoszzlll'))
    return re.sub(r'[\W_]', '', s)


# emisja radiowa/telewizyjna: „III, 20 XI, 52 min”
EMISJA = re.compile(r'(?:[IVl1]{1,3}|[A-Z]\w{0,6})?\s?,?\s?\d{1,2}(?:\s?[-—,i]\s?\d{1,2})*\s[IVX]+(?:\s\d{4})?\s?,\s?\d+\s?min\.?')
SENT = re.compile(r'(?:^|(?<=[.!?…”")\]:;,])\s*|(?<=\.\.\.)\s*)(?=\S)')


def build_lexicon(texts, abbreviations=(), minimum=3):
    """Skróty czasopism: z wykazu we wstępie rocznika oraz te, które same poprzedzają numerację."""
    c, tails = Counter(), Counter()
    for t in texts:
        m = NUM.search(t)
        if m:
            head = re.sub(r'^[;*•♦\s]+', '', t[:m.start()]).strip(' ,')
            head = re.sub(rf'^(?:{AUTH_BR}|{AUTH_INI}(?:\s?,\s?{AUTH_INI})*)\s*:?\s*', '', head)
            if 0 < len(head) <= 24 and ':' not in head and '[' not in head:
                c[norm(head)] += 1
            last = re.split(r'[.!?…”)\]]\s+(?=[^\W\d_a-zł])', t[:m.start()].rstrip(' ,'))[-1]
            if len(last) <= 28 and not re.search(r'[:,\[;]', last) and ',' not in t[m.start() - 2:m.start()]:
                tails[norm(last)] += 1
    lex = {k for k, n in c.items() if n >= minimum and k}
    lex |= {k for k, n in tails.items() if n >= 5 and len(k) > 2}
    lex |= {norm(a) for a in abbreviations if 1 <= len(norm(a)) <= 24}
    lex.discard('')
    return lex


def find_journal(before, lex, compact=False):
    """Skrót czasopisma bezpośrednio przed numeracją. Zwraca (start, end) albo None.

    Najpierw najdłuższy przyrostek obecny w słowniku, potem dopasowanie przybliżone całego
    ostatniego zdania (błędy OCR), na końcu – w rocznikach ze skrótami jednowyrazowymi – sama budowa."""
    end = len(before.rstrip(' ,'))
    dod = re.search(r'\s?\((?:Dod|dod)[^)]*\)$', before[:end])
    core = before[:dod.start()] if dod else before[:end]
    sent = {m.end() for m in SENT.finditer(core)}
    sent = {s for s in sent if s < len(core) and core[s].isalnum()} | ({0} if core[:1].isalnum() else set())
    for s in sorted(sent):
        if len(core) - s <= 34 and norm(core[s:]) in lex and not re.match(rf'{AUTH_INI}\s', core[s:]):
            return s, end
    for s in sorted(sent):
        k = norm(core[s:])
        if re.match(rf'{AUTH_INI}|[{U}][{L}]{{4,}}\.\s[{U}]', core[s:]):
            continue
        if 5 <= len(k) <= 24 and process.extractOne(k, lex_keys(lex), scorer=fuzz.ratio, score_cutoff=84):
            return s, end
    if isinstance(compact, str):  # „ŻW54 111:4”, „GłP5 242:3”: kod czasopisma zakończony rokiem, często zniekształcony przez OCR
        m = re.search(rf'(?:^|(?<=[\s.;!?”\]]))(?=\S*[^\W\d]|[£^§$&])[^\s.:,;\[\]]{{1,12}}(?:{compact})$', core)
        if m:
            return m.start(), end
    if compact and sent:
        s = max(sent)
        if s > 0 and re.fullmatch(rf'[{U}£][\w£-]{{0,11}}\*?', core[s:]) and core[:s].rstrip()[-1:] in '.!?…”")]':
            return s, end
    return None


_keys = {}


def lex_keys(lex):
    return _keys.setdefault(id(lex), [k for k in lex if len(k) >= 5])


def split_joined(text):
    """Rozcina sklejone opisy („…27:2. — Kałużyński Z. Polit. 32:7”). Zwraca [(start, end)]."""
    cuts = [0]
    for m in re.finditer(rf'\s{{2,}}(?=\d{{1,5}}[a-z]?\.\s+[{U}\[„])|(?<=[\d\])}}J.,*•«»;:])\s*[,.*•«:;]*\s*[—–]\s*(?=[{U}\[„"])', text):
        left = text[cuts[-1]:m.start()].rstrip(' .,*•«»:;')
        n = None
        for n in NUM.finditer(left):
            pass
        if (n and (n.end() >= len(left) - 3 or left[-1] in ']}J)')) or text[m.end():m.end() + 4] == 'Zob.' or re.match(r'\d', text[m.end():]):
            if re.search(rf'\[[^\]]*$', left) and left[-1:] not in ']}J)' and not (n and n.end() >= len(left) - 3):
                continue
            cuts.append(m.end())
    for m in list(NUM.finditer(text))[:-1]:
        k = re.match(rf'(?:\s?[\[/£f][^\[\]]{{2,120}}[\]J}}])?\s*[.*]\s+(?=[{U}\[„])', text[m.end():])
        if k and m.end() + k.end() not in cuts and NUM.search(text[m.end() + k.end():]):
            cuts.append(m.end() + k.end())
    cuts.sort()
    return [(a, b) for a, b in zip(cuts, cuts[1:] + [len(text)])]


def parse_author(seg, full_names):
    """Autor na końcu lub początku odcinka. Zwraca listę (start, end) i pozostały odcinek (start, end)."""
    one = rf'(?:{AUTH_BR}|{AUTH_INI}' + (rf'|{SUR}\s{FIRST})' if full_names else ')')
    many = rf'{one}(?:\s?(?:,|;|i)\s{one})*'
    lead, base = [], 0
    m = re.match(rf'({many})\s?:\s?', seg)
    if m:
        lead, base = [x.span() for x in re.finditer(one, m.group(1))], m.end()
    m = None if lead else re.match(rf'(\(?(?:{INI}|[{L}]{{1,5}}\.?|[{U}]{{2,4}})\)?(?:\s?\({{0,1}}[{U}{L}.]{{1,6}}\))?)\s?:\s?(?=\S)', seg)
    if m:
        return [m.span(1)], (m.end(), len(seg))
    if re.fullmatch(rf'(?:Ks\.\s?)?{INI}\s*', seg):
        return [(0, len(seg.rstrip()))], (len(seg), len(seg))
    strict = rf'(?:{AUTH_BR}|{AUTH_INI})(?:\s?,\s(?:{AUTH_BR}|{AUTH_INI}))*'
    m = re.search(rf'(?:^|(?<=[.!?”")\]]\s)|(?<=[.!?”")\]]))({strict})\s*$', seg)
    if m:
        a = m.start(1)
        if a >= base:
            return lead + [(a + x.start(), a + x.end()) for x in re.finditer(rf'{AUTH_BR}|{AUTH_INI}', m.group(1))], (base, a)
    if lead:
        return lead, (base, len(seg))
    if full_names:
        m = re.fullmatch(rf'({SUR}\s{FIRST})\.\s*', seg)
        if m:
            return [m.span(1)], (len(seg), len(seg))
    return [], (0, len(seg))


def parse(text, lex, full_names=False, compact=False, verse=False, open_note=False):
    """Zwraca (encje [(start, end, etykieta)], powody niepewności [str], numer odsyłacza lub None)."""
    ents, why = [], []
    text = re.sub(r'(nr\s[\dIVX/]+\s)[8abkrS](?=\s?\.\s?[\d\[])', r'\1s', text)  # „nr 10 8. 1” = „nr 10 s. 1”; długość bez zmian

    def add(a, b, label):
        while a < b and text[a] in ' ,;:•♦*—–-':
            a += 1
        while b > a and text[b - 1] in (' ,;•♦—–' if label in ('CZASOPISMO', 'RODZAJ_DZIELA_ZALEZNEGO') else ' ,;:•♦*—–') and not (label == 'RODZAJ_DZIELA_ZALEZNEGO' and text[b - 1] == ':'):
            b -= 1
        if b > a:
            ents.append((a, b, label))

    if (open_note or re.match(rf'\s*;\s*[{L}]', text)) and not NUM.search(text) and re.search(r'\w', text):
        a = re.match(r'[;\s]*', text).end()
        add(a, len(text), 'ADNOTACJA')
        if len(text) > 250:
            why.append('długa uwaga')
        return ents, why, None
    see = SEE.match(text)
    if see:
        seg = text[see.end():]
        off = see.end() + len(seg) - len(seg.lstrip(' .'))
        seg = text[off:]
        if not re.search(r'\w', seg):
            return [], [], see['nr']
        au, (a, b) = parse_author(seg, full_names)
        for s, e in au:
            add(off + s, off + e, 'AUTOR')
        title(text, off + a, off + b, add, why, False)
        if re.search(r'\bZob\.', seg):
            why.append('kilka odsyłaczy')
        return ents, why, see['nr']

    pos, end = 0, len(text)
    m = re.match(r'[;*•♦,.\s—–-]+', text)
    if m:
        pos = m.end()
    m = DERIV.match(text[pos:])
    if m:
        add(pos + m.start('d'), pos + m.end('d'), 'RODZAJ_DZIELA_ZALEZNEGO')
        pos += m.end()
    for _ in range(2):  # „8833. W: …”
        m = MARK.match(text[pos:])
        if m:
            pos += m.end()
    m = DERIV.match(text[pos:])
    if m and not ents:
        add(pos + m.start('d'), pos + m.end('d'), 'RODZAJ_DZIELA_ZALEZNEGO')
        pos += m.end()
    m = re.match(rf'[^:\[\]]{{3,80}}[.!?]\s+(?={AUTH_INI}(?:\s?,\s{AUTH_INI})*\s?:\s)', text[pos:])
    if m and not NUM.search(m.group()) and not CONTR.search(m.group()) and not PLACE.search(m.group()):
        pos += m.end()  # podhasło działu przed właściwym opisem
    # nagłówek następnej całostki doklejony po podwójnej spacji
    m = re.search(rf'(?<=[\d\].}}J7/])\s{{2,}}(?P<h>[{U}„"].{{2,160}})$', text[pos:])
    if m and NUM.search(text[pos:pos + m.start()]) and not NUM.search(m['h']):
        end = pos + m.start()
    m = re.search(rf'(?<=\d)[.\s]\s?(?P<h>[{U}„"][^\d\[\]:;]{{2,60}})$', text[pos:end])
    if m and any(x.end() >= m.start() - 1 for x in NUM.finditer(text[pos:end])) and not re.search(AUTH_INI, m['h']):
        end = pos + m.start()  # nazwa działu czasopisma po numeracji
    # adnotacja: od nawiasu (także zniekształconego przez OCR) po numeracji do końca opisu
    n0 = None
    for n0 in NUM.finditer(text[pos:end]):
        rest = text[pos + n0.end():end]
        m = re.match(rf"\s?[.,*•]?\s*(?=[\[{{£(]|/[\s\"'’“”~]*[\w„]|[fJj](?:{NOTEWORD})|[\"“'’~^]+\s?(?:{NOTEWORD}))", rest)
        if m and re.search(r'\w{2}', rest):
            a, b = pos + n0.end() + m.end(), end
            if NUM.search(text[a:b]) and re.search(r'[\]}]\W+.*\d', text[a:b]):
                break
            while text[b - 1] in ' .' and re.search(r'[\]}J7/]\s*\.?\s*$', text[a:b]):
                b -= 1
            add(a, b, 'ADNOTACJA')
            end = a
            break
    else:
        m = re.search(r'(?<=[.\s])\[[^\[\]]{2,}\]?\.?\s*$', text[pos:end])
        if m and m.start() > 0:
            b = end
            while text[b - 1] in ' .' and re.search(r'\]\s*\.?\s*$', text[:b]):
                b -= 1
            add(pos + m.start(), b, 'ADNOTACJA')
            end = pos + m.start()

    em = EMISJA.search(text, pos, end)
    if em:
        end = em.start()
        if re.search(r'\w{2}', text[em.end():]) and not any(l == 'ADNOTACJA' for *_, l in ents):
            add(em.end(), len(text), 'ADNOTACJA')
    body = text[pos:end]
    nums = list(NUM.finditer(body))
    book = BOOK_PHYS.search(body) or next((m for m in BOOK.finditer(body) if m['year0'] or m['year'] or m['phys'] or m['ed']), None)
    if not re.search(r'\w', body):
        if not ents:
            why.append('pusty')
        return ents, why, None

    if book and not (nums and find_journal(body[:nums[-1].start()], lex, compact) and nums[-1].start() > book.end()):
        for g, lab in (('ed0', 'NUMER_WYDANIA'), ('place', 'MIEJSCE_WYDANIA'), ('year0', 'DATA_WYDANIA'), ('pub', 'WYDAWNICTWO'),
                       ('ed', 'NUMER_WYDANIA'), ('year', 'DATA_WYDANIA'), ('phys', 'OPIS_FIZYCZNY')):
            if book[g]:
                b = book.end(g)
                b += body[b:b + 1] == '.' and lab in ('NUMER_WYDANIA', 'WYDAWNICTWO') and body[b + 1:b + 2] in (',', ' ', '')
                add(pos + book.start(g), pos + b, lab)
        rest = body[book.end():]
        if re.search(r'\w', rest) and (NUM.search(rest) or not book['phys'] or re.search(rf'{AUTH_INI}|{CONTR.pattern}'.replace('(?P<role>', '(?:').replace('(?P<names>', '(?:'), rest)):
            why.append('tekst po opisie książki')  # sama seria lub zawartość tomu: bez etykiety
        head_end = book.start()
        if book['pub'] and len(book['pub'].split()) > 5:
            why.append('długie wydawnictwo')
    elif nums:
        n = nums[-1]
        if re.search(r'\w', body[n.end():]):
            why.append('tekst po numeracji')
        k = len(nums) - 1  # „10:6, 11:7” – numeracje tego samego czasopisma
        while k and not re.search(r'\w', body[nums[k - 1].end():nums[k].start()]):
            k -= 1
        if k:
            why.append('kilka numeracji')
        for x in nums[k:]:
            add(pos + x.start(), pos + x.end(), 'NUMER_CZASOPISMA')
        n = nums[k]
        head = body[:n.start()]
        j = find_journal(head, lex, compact)
        if not j:  # samo „Autor SKRÓT 5:4” albo „; SKRÓT 5:4” – o czasopiśmie decyduje budowa rekordu
            m = re.match(rf'(?:(?:{AUTH_BR}|{AUTH_INI})(?:\s?,\s(?:{AUTH_BR}|{AUTH_INI}))*\s*)?', head)
            x = head[m.end():].rstrip()
            if (m.end() or text.lstrip().startswith(';')) and 1 <= len(x) <= 22 and not re.search(r'[,:;!?\[\]„”]$|[:\[\]„”!?]', x) and len(x.split()) <= 3 and not re.match(rf'[{U}][{L}]{{2,3}}\.\s[{U}][{L}]{{3,}}\s|[{U}][{L}]{{3,}}\.\s[{U}]', x) and re.match(rf'[{U}£]', x) and not re.search(rf'{AUTH_INI}', x):
                j = (m.end(), m.end() + len(x))
        if j:
            add(pos + j[0], pos + j[1], 'CZASOPISMO')
            head_end = j[0]
        else:
            # „; Tytuł, 18:4” – ciąg dalszy tego samego czasopisma, bez skrótu
            if text.lstrip().startswith(';') and re.search(r',\s*$', head):
                head_end = len(head)
            else:
                head_end = len(head)
                if re.search(r'\w', head):
                    why.append('nieznane czasopismo')
    elif em:
        head_end = len(body)
    else:
        why.append('brak numeracji i adresu')
        head_end = len(body)

    if head_end > 0 and re.search(r'\w', body[:head_end]):
        seg = body[:head_end].rstrip(' ,')  # „; Kott J., 41:13” – autor w tym samym czasopiśmie
        au, (a, b) = parse_author(seg, full_names)
        for s, e in au:
            add(pos + s, pos + e, 'AUTOR')
        title(text, pos + a, pos + b, add, why, verse and not au)
        if 'brak numeracji i adresu' in why and any(l == 'WSPOLAUTOR' for *_, l in ents) and (au or text.lstrip().startswith(';')):
            why.remove('brak numeracji i adresu')  # przedstawienie, słuchowisko: opis bez numeracji
    ents.sort()
    for x, y in zip(ents, ents[1:]):
        if x[1] > y[0]:
            why.append('nakładanie')
    return ents, why, None


def title(text, a, b, add, why, verse):
    """Tytuł wraz z wyodrębnionymi współpracownikami („Tł. J. Kowalski”)."""
    seg = text[a:b]
    m = re.search(rf'(?<=[.\s\]]){EDITION}\.?(?=\s|$)', seg)
    if m:  # „Wyd. 2. Ilustr. X. W-wa…”
        add(a + m.start(), a + m.end(), 'NUMER_WYDANIA')
        tail = seg[m.end():]
        title(text, a, a + m.start(), add, why, verse)
        if re.search(r'\w', tail):
            title(text, a + m.end(), b, add, why, False)
        return
    m = re.fullmatch(rf'\s*({NAT}(?:\s?(?:,|i)\s(?:{NAT}))*)[.\s]*', seg)
    if m and re.match(INI, m[1]):  # „; A. Janowska.” – sami współpracownicy
        for x in re.finditer(NAT, seg):
            add(a + x.start(), a + x.end(), 'WSPOLAUTOR')
        return
    first = None
    covered = 0
    for m in CONTR.finditer(seg):
        if first is None:
            first = m.start()
        elif re.search(r'\w', seg[covered:m.start()]):
            why.append('tekst między współpracownikami')
        add(a + m.start('role'), a + m.end('role'), 'OZNACZENIE_RODZAJU_WSPOLPRACY')
        for x in re.finditer(NAT, m['names']):
            add(a + m.start('names') + x.start(), a + m.start('names') + x.end(), 'WSPOLAUTOR')
        covered = m.end()
    if first is not None and re.search(r'\w', seg[covered:]):
        why.append('tekst po współpracownikach')
    t = seg[:first] if first is not None else seg
    for m in NOTE.finditer(t):  # adnotacja w środku opisu
        if m.group().startswith('[') and m.end() >= len(t.rstrip(' .')):
            add(a + m.start(), a + m.start() + len(m.group().rstrip('.')), 'ADNOTACJA')
            t = t[:m.start()]
            break
    if not re.search(r'\w', t):
        return
    if verse and not re.search(r'[\[\](){}]', t):  # „W:” – wykaz osobnych utworów
        parts = [m for m in re.finditer(r'\S.*?(?:(?<=[^\W\d_]{3})\.(?=\s|$)|\.\.\.|[?!](?=\s|$)|$)', t) if re.search(r'\w', m.group())]
        if len(parts) > 1 and all(len(m.group()) < 90 and re.match(rf'[{U}\d„"(]', m.group()) for m in parts):
            for m in parts:
                e = m.end() - (m.group().endswith('.') and not m.group().endswith('..'))
                add(a + m.start(), a + e, 'TYTUL')
            return
    s = t.rstrip()
    if s.endswith('.') and not re.search(rf'\.\s?\.$|{INI}$', s):
        s = s[:-1]
    add(a, a + len(s), 'TYTUL')
    w = s.strip(' .,;:')
    if len(w) < 3 or not re.match(rf'[{U}\d„"“«(\[.…*,‚\'’]', w):
        why.append('tytuł urwany')
    if re.match(rf'\W*[{U}][\w-]+(?:\s[\w-]{{1,4}}\.?){{1,3}}\s?\.?:', w) or re.fullmatch(rf'{SUR}\s[{U}]\.?', w) or re.search(r'\b[IVl]{2}\.?:|^\W*\[?[^\]]*\]\s?\(', w):
        why.append('możliwy autor w tytule')
    if len(re.findall(r'[^.]\.\s+[' + U + ']', w)) > 2 or len(w) > 170:
        why.append('złożony tytuł')
    q = re.sub(r'\[[^\[\]]*\]|\([^()]*\)', '', w)
    if re.search(r'[\[\]{}£|<>~^=]|\s[fJ7](?:\s|$)|/["\'’]|http|\s{3}', q):
        why.append('znaki OCR w tytule')
    if re.search(rf'\.\s{INI}\s?{SUR}\s*$|\b(?:Tł|Tłum|Rys|Reż|Oprac|Wyd|Red)\b[.,]', w):
        why.append('możliwa osoba w tytule')
    if re.search(rf'\.\s{SUR}\s{INI}|:\s{SUR}\s{INI}|^{SUR}\s{INI}', w):
        why.append('możliwy autor w tytule')


if __name__ == '__main__':
    lx = {norm(x) for x in ['Dz. Bałt,', 'Gl. Wlkp.', 'Ż.W-wy', 'TgKl', 'Osn']}

    def got(t, **k):
        e, why, see = parse(t, lx, **k)
        return [(t[a:b], l) for a, b, l in e], why, see
    e, w, _ = got('Martuszewski E.: Morze w epice. Gl. Wlkp. nr 275 s. 3', full_names=True)
    assert e == [('Martuszewski E.', 'AUTOR'), ('Morze w epice', 'TYTUL'), ('Gl. Wlkp.', 'CZASOPISMO'), ('nr 275 s. 3', 'NUMER_CZASOPISMA')] and not w, (e, w)
    e, w, _ = got('Hamerliński A. TgKl 47:4 [hasło słown.')
    assert e == [('Hamerliński A.', 'AUTOR'), ('TgKl', 'CZASOPISMO'), ('47:4', 'NUMER_CZASOPISMA'), ('[hasło słown.', 'ADNOTACJA')] and not w, (e, w)
    e, w, _ = got('Wywiady. Fogiel L. Ż.W-wy (Dod.) 5:4 [z fot.]')
    assert ('Fogiel L.', 'AUTOR') in e and ('Ż.W-wy (Dod.)', 'CZASOPISMO') in e and ('Wywiady', 'TYTUL') in e and not w, (e, w)
    e, w, _ = got('Romans królewski. Wyd. 3. Wwa, MON, s. 309.')
    assert [l for _, l in e] == ['TYTUL', 'NUMER_WYDANIA', 'MIEJSCE_WYDANIA', 'WYDAWNICTWO', 'OPIS_FIZYCZNY'] and not w, (e, w)
    e, w, _ = got('W Łabie poiliśmy nasze konie. Wwa: MON, 302 s., 12 nlb., tabl., il., portr.')
    assert e == [('W Łabie poiliśmy nasze konie', 'TYTUL'), ('Wwa', 'MIEJSCE_WYDANIA'), ('MON', 'WYDAWNICTWO'), ('302 s., 12 nlb., tabl., il., portr.', 'OPIS_FIZYCZNY')] and not w, (e, w)
    assert ('Frankfurt am Main', 'MIEJSCE_WYDANIA') in got('Der Sieger. [Tł.] E. Werfel. Frankfurt am Main: Suhrkamp Verlag, 307 s.')[0]
    assert ('[32] s.', 'OPIS_FIZYCZNY') in got('Leśny rajd. Il. R. Budecki. Wwa: SiT, [32] s. (Leśny Klub Sportowy).')[0]
    assert [x for x, l in got('Nagość. TgKl 6:45-50, 7/8:40-4')[0] if l[:2] == 'NU'] == ['6:45-50', '7/8:40-4']
    assert got('Zob. 5702 Odnowa Andrzej: Na szlaku', full_names=True)[2] == '5702'
    assert got('Coś tam NIEZNANE 5:4')[1]
    assert ('Jędrzejewicz J.', 'AUTOR') in got('; polem.: Jędrzejewicz J., nr 51')[0]  # „J” nazwiska to nie zniekształcony nawias
    assert ('nr 10 8. 1', 'NUMER_CZASOPISMA') in got('Noc. TgKl nr 10 8. 1')[0]
    t = 'Czas. £4W54 12:57'
    assert ('£4W54', 'CZASOPISMO') in [(t[a:b], l) for a, b, l in parse(t, set(), compact='5[345]')[0]]
    print('ok')
