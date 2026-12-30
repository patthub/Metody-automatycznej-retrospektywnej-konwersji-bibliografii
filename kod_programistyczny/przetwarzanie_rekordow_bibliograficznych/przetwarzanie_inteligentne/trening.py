# /// script
# requires-python = ">=3.11,<3.13"
# dependencies = ["gliner==0.2.29", "torch==2.8.0", "transformers==5.16.1", "sentencepiece", "protobuf",
#                 "accelerate>=1.1.0", "huggingface_hub", "pandas", "tqdm"]
# ///
"""Trening modeli oznaczających elementy opisu PBL: polska RoBERTa i GLiNER, na tych samych danych i tą samą procedurą.

  python trening.py                      szybki test kodu (bez modeli)
  python trening.py dane                 przygotowuje zbiory w dane/pelny_zbior/trening/
  python trening.py roberta|gliner       trening, ocena, zapis do prywatnego repozytorium na Hugging Face
  python trening.py teksty               porcje tekstów całego zbioru do odczytu
  python trening.py odczyt <model> [część części]   odczyt całego zbioru gotowym modelem (na karcie graficznej)
Na Hugging Face: hf jobs uv run --flavor a10g-small --timeout 1h --secrets HF_TOKEN trening.py roberta
"""
import gzip
import json
import random
import re
import sys
import time
from collections import Counter
from pathlib import Path

ZBIOR = 'patthub/pbl-trening'  # prywatne repozytorium z danymi
OUTPUT_DIR = 'wynik'
BASE_MODEL = {'gliner': 'urchade/gliner_multi-v2.1', 'roberta': 'sdadas/polish-roberta-large-v2'}
MAX_SLOW = 32  # najdłuższy element w GLiNER; domyślne 12 ucina 14% adnotacji i 4% tytułów
MAX_MINUT = 40  # po tym czasie kończymy naukę, żeby zdążyć ocenić i zapisać model

# Ten sam podział na tokeny co WhitespaceTokenSplitter w GLiNER
TOKEN_RE = re.compile(r'\w+(?:[-_]\w+)*|\S')
# Drobniejszy podział dla RoBERTy: oddziela cyfry od liter i podkreślniki, więc gubi mniej oznaczeń w śmieciach OCR
DROBNY_RE = re.compile(r'\d+|[^\W\d_]+|\S')
OKNO = 200  # tyle słów naraz czyta RoBERTa (limit 512 podsłów)


def nl(label):
    """Kod etykiety -> forma naturalna ('MIEJSCE_WYDANIA' -> 'miejsce wydania').
    GLiNER koduje etykiety tym samym enkoderem co tekst, więc słowa działają lepiej niż kody."""
    return label.lower().replace('_', ' ')


def clean_entities(text, entities):
    """Pomija encje nakładające się (jak wersja spaCy) i przycina białe znaki na brzegach."""
    out, used = [], set()
    for start, end, label in entities:
        if used & set(range(start, end)):
            continue
        used |= set(range(start, end))
        span = text[start:end]
        out.append((start + len(span) - len(span.lstrip()), end - len(span) + len(span.rstrip()), label))
    return out


def tokeny(text, wzor):
    return [(m.group(), m.start(), m.end()) for m in wzor.finditer(text)]


def na_tokeny(text, entities, wzor):
    """Adnotacje znakowe -> (tokeny, [(pierwszy, ostatni, etykieta)]). Encja musi pokrywać się z granicami tokenów."""
    tok = tokeny(text, wzor)
    starts = {s: i for i, (_, s, _) in enumerate(tok)}
    ends = {e: i for i, (_, _, e) in enumerate(tok)}
    return tok, [(starts[s], ends[e], l) for s, e, l in clean_entities(text, entities) if s in starts and e in ends]


def to_gliner(text, entities):
    tok, ner = na_tokeny(text, entities, TOKEN_RE)
    return {'tokenized_text': [t for t, _, _ in tok], 'ner': [[a, b, nl(l)] for a, b, l in ner]}


def do_bio(text, entities, klasy):
    tok, ner = na_tokeny(text, entities, DROBNY_RE)
    bio = [0] * len(tok)
    for a, b, l in ner:
        bio[a:b + 1] = [klasy.index('I-' + l)] * (b - a + 1)
        bio[a] = klasy.index('B-' + l)
    return [t for t, _, _ in tok], bio


def z_bio(tok, bio, pewnosc):
    """Znaczniki BIO -> [(start, koniec, etykieta, pewność)]; pewność encji to najsłabsze z jej słów."""
    out = []
    for (_, s, e), k, p in zip(tok, bio, pewnosc):
        if k == 'O':
            out.append(None)
        elif k[0] == 'I' and out and out[-1] and out[-1][2] == k[2:]:
            out[-1] = (out[-1][0], e, k[2:], min(out[-1][3], p))
        else:
            out.append((s, e, k[2:], p))
    return [x for x in out if x]


def evaluate(data, preds, labels):
    """Precyzja, czułość i F1 dla każdej etykiety (dokładne dopasowanie granic), jak w Tab. 10 rozprawy."""
    tp, n_gold, n_pred = Counter(), Counter(), Counter()
    for (text, annot), ents in zip(data, preds, strict=True):
        gold = set(clean_entities(text, annot['entities']))
        pred = {tuple(e[:3]) for e in ents}
        n_gold.update(l for *_, l in gold)
        n_pred.update(l for *_, l in pred)
        tp.update(l for *_, l in gold & pred)

    def prf(t, p, g):
        return {'P': t / p if p else 0.0, 'R': t / g if g else 0.0, 'F1': 2 * t / (p + g) if p + g else 0.0, 'n': g}
    scores = {l: prf(tp[l], n_pred[l], n_gold[l]) for l in labels if n_gold[l]}
    # 'RAZEM' liczy każdy element jednakowo; 'ŚREDNIA' to średnia po etykietach – tak liczono 85,24% w rozprawie
    srednia = sum(s['F1'] for s in scores.values()) / len(scores)
    return {**scores, 'RAZEM': prf(sum(tp.values()), sum(n_pred.values()), sum(n_gold.values())), 'ŚREDNIA': {'F1': srednia}}


def print_scores(scores):
    print(f"{'Etykieta':<32}{'P':>8}{'R':>8}{'F1':>8}{'n':>7}")
    for l, s in scores.items():
        print(f"{l:<32}{s.get('P', 0) * 100:>8.2f}{s.get('R', 0) * 100:>8.2f}{s['F1'] * 100:>8.2f}{s.get('n', ''):>7}")


class Gliner:
    lr, lr_glowicy = 1e-5, 5e-5

    def __init__(self, sciezka, labels):
        from gliner import GLiNER
        self.siec = GLiNER.from_pretrained(sciezka, max_width=MAX_SLOW)
        self.names, self.prog = {nl(l): l for l in labels}, 0.5

    def przygotuj(self, data):
        # ner_labels: model zawsze widzi wszystkie etykiety, tak samo jak później przy odczycie
        out = [{**to_gliner(t, a['entities']), 'ner_labels': list(self.names)} for t, a in data]
        # ponytail: rekordy ponad 150 słów nie mieszczą się w 22 GB pamięci karty, więc wypadają z nauki (nie z oceny)
        krotkie = [x for x in out if len(x['tokenized_text']) <= 150]
        print('pominięte w nauce, za długie:', len(out) - len(krotkie))
        return krotkie

    def strata(self, paczka):
        wej = self.siec._create_data_collator()(paczka)
        wej = {k: v.to(self.siec.device) if hasattr(v, 'to') else v for k, v in wej.items()}
        return self.siec(alpha=0.75, gamma=2, reduction='sum', negatives=1.0, masking='none', **wej).loss

    def czytaj(self, texts, prog=None):
        # ponytail: rekord dłuższy niż 384 słowa jest czytany do 384. słowa (15 na 20 tys. trudnych)
        kol, out = sorted(range(len(texts)), key=lambda i: len(texts[i])), [None] * len(texts)
        for k in range(0, len(kol), 1024):  # podobne długości razem; im dłuższe rekordy, tym mniejsza paczka
            cz = kol[k:k + 1024]
            ile = max(4, min(128, 12000 // max(1, len(texts[cz[-1]]))))
            for i, x in zip(cz, self.siec.inference([texts[i] for i in cz], list(self.names), threshold=prog or self.prog, batch_size=ile)):
                out[i] = [(e['start'], e['end'], self.names[e['label']], e['score']) for e in x]
        return out

    def walidacja(self, data, labels):
        """Najlepszy próg pewności dobieramy na zbiorze walidacyjnym, nie testowym."""
        wszystkie = self.czytaj([t for t, _ in data], 0.3)
        f = {p: evaluate(data, [[e for e in x if e[3] >= p] for x in wszystkie], labels)['RAZEM']['F1'] for p in (.3, .4, .5, .6, .7)}
        self.prog = max(f, key=f.get)
        return f[self.prog]

    def zapisz(self, kat):
        self.siec.save_pretrained(kat)


class Roberta:
    lr, lr_glowicy = 2e-5, 1e-4
    prog = None

    def __init__(self, sciezka, labels):
        from transformers import AutoModelForTokenClassification, AutoTokenizer
        self.klasy = ['O'] + [p + l for l in labels for p in ('B-', 'I-')]
        self.tk = AutoTokenizer.from_pretrained(sciezka)
        self.siec = AutoModelForTokenClassification.from_pretrained(
            sciezka, num_labels=len(self.klasy), id2label=dict(enumerate(self.klasy)), label2id={k: i for i, k in enumerate(self.klasy)})

    def przygotuj(self, data):
        out = []
        for t, a in data:
            slowa, bio = do_bio(t, a['entities'], self.klasy)
            out += [(slowa[i:i + OKNO], bio[i:i + OKNO]) for i in range(0, len(slowa), OKNO)]
        return out

    def _wejscie(self, slowa):
        return self.tk(slowa, is_split_into_words=True, truncation=True, max_length=512, padding=True, return_tensors='pt')

    @staticmethod
    def _pierwsze(wej, i):
        """Pozycja pierwszego podsłowa każdego słowa."""
        out = {}
        for poz, w in enumerate(wej.word_ids(i)):
            if w is not None:
                out.setdefault(w, poz)
        return out

    def strata(self, paczka):
        import torch
        wej = self._wejscie([s for s, _ in paczka])
        cel = torch.full(wej['input_ids'].shape, -100)
        for i, (_, bio) in enumerate(paczka):
            for w, poz in self._pierwsze(wej, i).items():
                cel[i, poz] = bio[w]
        d = self.siec.device
        return self.siec(input_ids=wej['input_ids'].to(d), attention_mask=wej['attention_mask'].to(d), labels=cel.to(d)).loss

    def czytaj(self, texts):
        import torch
        tok = [tokeny(t, DROBNY_RE) for t in texts]
        okna = [(n, i) for n, x in enumerate(tok) for i in range(0, len(x), OKNO)]
        okna.sort(key=lambda o: len(tok[o[0]]) - o[1])  # podobne długości razem, mniej pustego liczenia
        bio, pew = [['O'] * len(x) for x in tok], [[1.0] * len(x) for x in tok]
        d = self.siec.device
        for k in range(0, len(okna), 64):
            cz = okna[k:k + 64]
            wej = self._wejscie([[t for t, _, _ in tok[n][i:i + OKNO]] for n, i in cz])
            with torch.no_grad():
                p = self.siec(input_ids=wej['input_ids'].to(d), attention_mask=wej['attention_mask'].to(d)).logits.float().softmax(-1).max(-1)
            war, kl = p.values.tolist(), p.indices.tolist()
            for j, (n, i) in enumerate(cz):
                for w, poz in self._pierwsze(wej, j).items():
                    bio[n][i + w], pew[n][i + w] = self.klasy[kl[j][poz]], war[j][poz]
        return [z_bio(*x) for x in zip(tok, bio, pew)]

    def walidacja(self, data, labels):
        return evaluate(data, self.czytaj([t for t, _ in data]), labels)['RAZEM']['F1']

    def zapisz(self, kat):
        self.siec.save_pretrained(kat)
        self.tk.save_pretrained(kat)


MODELE = {'gliner': Gliner, 'roberta': Roberta}


def ucz(model, train, walid, labels, epoki=5, paczka=16):
    import torch
    from transformers import get_linear_schedule_with_warmup
    siec, cuda = model.siec, torch.cuda.is_available()
    siec.to('cuda' if cuda else 'cpu')
    dane, start = model.przygotuj(train), time.time()
    enk = [p for n, p in siec.named_parameters() if 'token_rep' in n or 'roberta' in n]
    ids = {id(p) for p in enk}
    reszta = [p for p in siec.parameters() if id(p) not in ids]
    assert enk and reszta, 'nie rozpoznano części modelu'
    opt = torch.optim.AdamW([{'params': enk, 'lr': model.lr}, {'params': reszta, 'lr': model.lr_glowicy}], weight_decay=0.01)
    kroki = epoki * -(-len(dane) // paczka)
    plan = get_linear_schedule_with_warmup(opt, kroki // 10, kroki)
    najlepszy, stan, los = -1, None, random.Random(42)
    for ep in range(epoki):
        siec.train()
        los.shuffle(dane)
        suma = 0
        for i in range(0, len(dane), paczka):
            with torch.autocast('cuda', torch.bfloat16, enabled=cuda):
                strata = model.strata(dane[i:i + paczka])
            strata.backward()
            torch.nn.utils.clip_grad_norm_(siec.parameters(), 1.0)
            opt.step()
            plan.step()
            opt.zero_grad()
            suma += strata.item()
            if i // paczka % 200 == 0:
                print(f'epoka {ep + 1} krok {i // paczka} strata {strata.item():.3f} {time.time() - start:.0f} s', flush=True)
            if time.time() - start > MAX_MINUT * 60:
                break
        siec.eval()
        f1 = model.walidacja(walid, labels)
        print(f'== epoka {ep + 1}: strata {suma * paczka / len(dane):.3f}, F1 na walidacji {f1:.4f}, próg {model.prog}', flush=True)
        if f1 > najlepszy:
            najlepszy, prog = f1, model.prog
            stan = {k: v.detach().cpu().clone() for k, v in siec.state_dict().items()}
        if time.time() - start > MAX_MINUT * 60:
            print('przerwane po limicie czasu')
            break
    siec.load_state_dict(stan)
    model.prog = prog
    return najlepszy


def trenuj(nazwa, zrodlo=None, ile=None, epoki=5):
    """zrodlo: folder z danymi (bez niego pobiera z Hugging Face); ile: próba na garstce rekordów, bez wysyłania."""
    import torch
    from huggingface_hub import HfApi, snapshot_download
    torch.manual_seed(42)
    zrodlo = Path(zrodlo or snapshot_download(ZBIOR, repo_type='dataset'))
    zb = {p.stem: json.loads(p.read_text(encoding='utf-8'))[:ile] for p in zrodlo.glob('*.json')}
    train, walid = zb.pop('trening'), zb.pop('walidacja')
    labels = sorted({e[2] for _, a in train + walid + sum(zb.values(), []) for e in a['entities']})
    print(nazwa, len(train), len(walid), {k: len(v) for k, v in zb.items()}, labels)
    model = MODELE[nazwa](BASE_MODEL[nazwa], labels)
    raport = {'model': BASE_MODEL[nazwa], 'f1_walidacja': ucz(model, train, walid, labels, epoki), 'prog': model.prog}
    Path(OUTPUT_DIR).mkdir(exist_ok=True)
    for k, data in zb.items():
        t0 = time.time()
        preds = model.czytaj([t for t, _ in data])
        raport[k] = evaluate(data, preds, labels)
        print(f'\n### {k} ({len(data) / (time.time() - t0):.0f} rekordów/s)')
        print_scores(raport[k])
        Path(OUTPUT_DIR, f'odczyt_{k}.json').write_text(json.dumps(preds, ensure_ascii=False), encoding='utf-8')
    model.zapisz(OUTPUT_DIR)
    Path(OUTPUT_DIR, 'labels.json').write_text(json.dumps({'labels': labels, 'prog': model.prog}, ensure_ascii=False), encoding='utf-8')
    Path(OUTPUT_DIR, 'raport.json').write_text(json.dumps(raport, ensure_ascii=False, indent=1), encoding='utf-8')
    if not ile:
        api, repo = HfApi(), f'patthub/pbl-{nazwa}'
        api.create_repo(repo, private=True, exist_ok=True)
        api.upload_folder(repo_id=repo, folder_path=OUTPUT_DIR)
        print('zapisano', repo)


def wczytaj(nazwa, sciezka):
    """Gotowy model do odczytu: wczytaj('roberta', folder).czytaj(teksty)."""
    ust = json.loads(Path(sciezka, 'labels.json').read_text(encoding='utf-8'))
    model = MODELE[nazwa](str(sciezka), ust['labels'])
    model.prog = ust['prog']
    model.siec.eval()
    return model


def teksty():
    """Wszystkie różne teksty rekordów całego zbioru w porcjach; porcje mają podobny skład długości."""
    repo = Path(__file__).resolve().parents[3] / 'dane'
    t = set()
    for p in [*repo.glob('pelny_zbior/reguly/rekordy_*.json'), *repo.glob('trzy_roczniki/rekordy_*.json')]:
        t |= {r['text'] for r in json.loads(p.read_text(encoding='utf-8')) if r['text'].strip()}
    t = sorted(t, key=lambda x: (len(x), x))
    out, ile = repo / 'pelny_zbior/teksty', -(-len(t) // 40000)
    out.mkdir(exist_ok=True)
    for k in range(ile):
        with gzip.open(out / f'{k:03}.json.gz', 'wt', encoding='utf-8') as f:
            json.dump(t[k::ile], f, ensure_ascii=False)
    print(len(t), 'różnych tekstów,', ile, 'porcji')


def odczyt(nazwa, czesc=0, czesci=1):
    """Czyta porcje z ZBIOR/teksty i zapisuje je w ZBIOR/odczyt_<model>; gotowe porcje pomija, więc można wznowić."""
    import torch
    from huggingface_hub import HfApi, hf_hub_download, snapshot_download
    api, kat = HfApi(), Path(snapshot_download(f'patthub/pbl-{nazwa}'))
    model = wczytaj(nazwa, kat)
    model.siec.to('cuda')
    raport = json.loads((kat / 'raport.json').read_text(encoding='utf-8'))
    szybko = torch.autocast('cuda', torch.bfloat16)
    pliki = api.list_repo_files(ZBIOR, repo_type='dataset')
    with szybko:  # obliczenia o mniejszej dokładności nie mogą pogorszyć wyniku
        proba = json.loads(Path(hf_hub_download(ZBIOR, 'trudne_1000.json', repo_type='dataset')).read_text(encoding='utf-8'))
        f1 = evaluate(proba, model.czytaj([t for t, _ in proba]), list(raport['trudne_1000']))['RAZEM']['F1']
        print('F1 kontrolne', f1, 'było', raport['trudne_1000']['RAZEM']['F1'], flush=True)
        assert abs(f1 - raport['trudne_1000']['RAZEM']['F1']) < .005
        for p in sorted(p for p in pliki if p.startswith('teksty/'))[czesc::czesci]:
            cel = p.replace('teksty/', f'odczyt_{nazwa}/')
            if cel in pliki:
                continue
            t0 = time.time()
            with gzip.open(hf_hub_download(ZBIOR, p, repo_type='dataset'), 'rt', encoding='utf-8') as f:
                t = json.load(f)
            wynik = [[(a, b, l, round(x, 3)) for a, b, l, x in e] for e in model.czytaj(t)]
            api.upload_file(path_or_fileobj=gzip.compress(json.dumps(wynik, ensure_ascii=False).encode()), path_in_repo=cel,
                            repo_id=ZBIOR, repo_type='dataset')
            print(cel, len(t), f'{len(t) / (time.time() - t0):.0f} rekordów/s', flush=True)


# Zastosowanie modelu na danych tabelarycznych
def apply_ner_to_dataframe(df, model):
    df['Record'] = df['Record'].fillna('').astype(str)
    df['encje'] = [[{'etykieta': l, 'text': t[a:b], 'indeksy': [a, b], 'pewnosc': p} for a, b, l, p in x]
                   for t, x in zip(df['Record'], model.czytaj(list(df['Record'])))]
    return df


def dane():
    """Trening = 1830 adnotacji + trudne rekordy trzech roczników odczytane przez model językowy.
    Wszystko, co jest w zbiorach testowych (także jako fragment sklejonego rekordu), wypada z nauki."""
    repo = Path(__file__).resolve().parents[3]
    adn = lambda p: json.loads((repo / 'dane/adnotacje' / p).read_text(encoding='utf-8'))['annotations']
    klucz = lambda t: re.sub(r'[\W_]', '', t).lower()
    zb = {'test_200': adn('test_200.json'), 'kontrola_300': adn('kontrola_1946_1977.json') + adn('kontrola_1959.json')}
    testowe = {klucz(t) for z in zb.values() for t, _ in z}
    dlugie = [k for k in testowe if len(k) >= 15]
    czysty = lambda t: (k := klucz(t)) and k not in testowe and not any(d in k for d in dlugie)
    widziane, model = set(), []
    for rok in ('1946', '1959', '1977'):
        for r in json.loads((repo / f'dane/trzy_roczniki/rekordy_{rok}.json').read_text(encoding='utf-8')):
            k = klucz(r['text'])
            if r['zrodlo'].startswith('model') and k not in widziane and czysty(r['text']):
                widziane.add(k)
                model.append([r['text'], {'entities': r['encje']}])
    random.Random(42).shuffle(model)
    zb['trudne_1000'], zb['walidacja'] = model[:1000], model[1000:1500]
    odlozone = {klucz(t) for t, _ in model[:1500]}
    zb['trening'] = [x for x in adn('trening_1830.json') if czysty(x[0]) and klucz(x[0]) not in odlozone] + model[1500:]
    out = repo / 'dane/pelny_zbior/trening'
    out.mkdir(parents=True, exist_ok=True)
    for k, v in zb.items():
        (out / f'{k}.json').write_text(json.dumps(v, ensure_ascii=False), encoding='utf-8')
        print(k, len(v))
    assert not {klucz(t) for t, _ in zb['trening']} & (testowe | odlozone)


def test():
    text = 'Ogrodowe zuchy. Warszawa. Nasza Księgarnia, ss. 39, 1 nlb.'
    out = to_gliner(text, [[16, 25, 'MIEJSCE_WYDANIA'], [26, 42, 'WYDAWNICTWO'], [20, 30, 'X'], [44, 58, 'OPIS_FIZYCZNY']])
    toks = out['tokenized_text']
    assert [' '.join(toks[s:e + 1]) for s, e, _ in out['ner']] == ['Warszawa .', 'Nasza Księgarnia', 'ss . 39 , 1 nlb .'], out
    assert [l for *_, l in out['ner']] == ['miejsce wydania', 'wydawnictwo', 'opis fizyczny']
    assert to_gliner('abc def', [[1, 5, 'X']])['ner'] == []  # niewyrównana encja odrzucona
    assert clean_entities(' ab ', [[0, 4, 'X']]) == [(1, 3, 'X')]  # białe znaki przycięte
    # BIO tam i z powrotem, także dwie sąsiednie encje tej samej etykiety i podkreślnik z OCR
    t2, enc = 'Lond J.Kott K. _nr 180', [(0, 7, 'AUTOR'), (7, 14, 'AUTOR'), (16, 22, 'NUMER')]
    klasy = ['O', 'B-AUTOR', 'I-AUTOR', 'B-NUMER', 'I-NUMER']
    slowa, bio = do_bio(t2, enc, klasy)
    assert [x[:3] for x in z_bio(tokeny(t2, DROBNY_RE), [klasy[b] for b in bio], [.9] * len(bio))] == enc
    s = evaluate([[text, {'entities': [[16, 24, 'MIEJSCE_WYDANIA'], [26, 42, 'WYDAWNICTWO']]}]],
                 [[(16, 24, 'MIEJSCE_WYDANIA', .9), (0, 8, 'WYDAWNICTWO', .9)]], ['MIEJSCE_WYDANIA', 'WYDAWNICTWO'])
    assert s['MIEJSCE_WYDANIA']['F1'] == 1.0 and s['WYDAWNICTWO']['F1'] == 0.0 and s['RAZEM']['F1'] == .5, s
    print('ok')


if __name__ == '__main__':
    co = sys.argv[1] if len(sys.argv) > 1 else 'test'
    if co in MODELE:
        trenuj(co, *sys.argv[2:3], *map(int, sys.argv[3:5]))
    elif co == 'odczyt':
        odczyt(sys.argv[2], *map(int, sys.argv[3:5]))
    else:
        {'test': test, 'dane': dane, 'teksty': teksty}[co]()
