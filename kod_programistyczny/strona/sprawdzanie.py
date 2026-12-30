"""Dane strony docs/sprawdzanie: próbki do ręcznej weryfikacji z sąsiednimi rekordami jako kontekstem.

python sprawdzanie.py               buduje docs/sprawdzanie/rekordy.json
python sprawdzanie.py wynik PLIK    liczy, co człowiek zmienił w pliku pobranym ze strony
"""
import json
import re
import sys
from collections import Counter, defaultdict
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
CEL = REPO / 'docs/sprawdzanie/rekordy.json'
klucz = lambda t: re.sub(r'[\W_]', '', t).lower()


def tomy(rok):
    p = REPO / 'dane/pelny_zbior/reguly' / f'rekordy_{rok}.json'
    return json.loads((p if p.exists() else REPO / f'dane/trzy_roczniki/rekordy_{rok}.json').read_text(encoding='utf-8'))


def buduj():
    adn = lambda n: json.loads((REPO / 'dane/adnotacje' / f'{n}.json').read_text(encoding='utf-8'))
    meta = {m['text']: m['rocznik'] for m in adn('korpus2000_metadane')}
    zbiory = [('test_200', 'Rekordy testowe', lambda t: meta[t]), ('kontrola_lata80', 'Lata 80.', None), ('kontrola_1959', 'Rocznik 1959', lambda t: '1959')]
    lata80 = sorted(p.stem[8:] for p in (REPO / 'dane/pelny_zbior/reguly').glob('rekordy_198*.json'))
    miejsca = defaultdict(list)
    for rok in ['1948', '1954-55', '1959', '1968', *lata80]:
        R = tomy(rok)
        for i, r in enumerate(R):
            sasiad = lambda j: R[j]['text'].strip()[:400] if 0 <= j < len(R) and R[j]['nr'] == r['nr'] else ''
            miejsca['80' if rok in lata80 else rok, klucz(r['text'])].append((rok, r['nr'], sasiad(i - 1), sasiad(i + 1)))
    out = []
    for zbior, _, rok in zbiory:
        for i, (t, a) in enumerate(adn(zbior)['annotations']):
            m = miejsca.get((rok(t) if rok else '80', klucz(t)), [])
            y, nr, przed, po = m[0] if len(m) == 1 else (rok(t) if rok else '', '', '', '')  # ten sam tekst w kilku miejscach: nie zgadujemy
            out.append({'id': f'{zbior}-{i}', 'zbior': zbior, 'rok': y, 'nr': nr, 'przed': przed, 'po': po, 'text': t, 'encje': a['entities']})
    assert all(r['text'][a:b].strip() for r in out for a, b, _ in r['encje']) and len({r['id'] for r in out}) == len(out)
    CEL.write_text(json.dumps({'zbiory': [z[:2] for z in zbiory], 'rekordy': out}, ensure_ascii=False, separators=(',', ':')), encoding='utf-8')
    print(Counter(r['zbior'] for r in out), 'z kontekstem', sum(bool(r['nr']) for r in out))


def wynik(plik):
    """F1 dotychczasowych oznaczeń względem poprawek człowieka, tylko dla rekordów naprawdę sprawdzonych."""
    stare = {r['id']: r for r in json.loads(CEL.read_text(encoding='utf-8'))['rekordy']}
    s = defaultdict(lambda: [0, 0, 0, 0])
    for r in json.loads(Path(plik).read_text(encoding='utf-8'))['rekordy']:
        if r['stan'] != 'ok':
            continue
        a, b = ({tuple(e) for e in x['encje']} for x in (stare[r['id']], r))
        for k in (r['zbior'], 'razem'):
            q = s[k]
            q[0] += len(a & b)
            q[1] += len(a) + len(b)
            q[2] += 1
            q[3] += a == b
    for k, (tp, n, ile, bez) in s.items():
        print(f'{k}: sprawdzonych {ile}, bez zmian {bez}, F1 dotychczasowych oznaczeń {200 * tp / max(1, n):.1f}')


if __name__ == '__main__':
    wynik(sys.argv[2]) if sys.argv[1:2] == ['wynik'] else buduj()
