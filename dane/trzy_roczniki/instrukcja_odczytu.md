# Odczyt trudnych rekordów PBL

Czytasz rekordy „Polskiej Bibliografii Literackiej” po OCR. Każdy ma dwa wiersze: `id ~ tekst` i wcięta propozycja gramatyki (zwykle częściowo błędna).
**Zapisujesz tylko rekordy, w których propozycja wymaga zmiany.** Rekord pominięty = propozycja zatwierdzona, więc przeczytaj każdy.

Najpierw przeczytaj `dane/adnotacje/WYTYCZNE.md` (etykiety i granice).

Format wiersza (pełny, poprawny zestaw elementów w kolejności występowania, nie sama różnica):

    1946-05710 ~ T=Dzień dobry ¦ C=Iskierki Bydg. ¦ N=1945/46 nr 7 s. [16]

`id ~ -` gdy nic nie oznaczać. Kody: A=AUTOR W=WSPOLAUTOR R=OZNACZENIE_RODZAJU_WSPOLPRACY T=TYTUL C=CZASOPISMO N=NUMER_CZASOPISMA
E=NUMER_WYDANIA M=MIEJSCE_WYDANIA P=WYDAWNICTWO D=DATA_WYDANIA F=OPIS_FIZYCZNY Z=ADNOTACJA Q=RODZAJ_DZIELA_ZALEZNEGO

- Fragment kopiujesz znak w znak, razem z błędami OCR i podwójnymi spacjami. Bez poprawiania.
- Fragment dłuższy niż 60 znaków możesz skrócić do `początek…koniec` (po co najmniej 20 znaków z obu stron); skrypt go rozwinie.
- W propozycji `…` oznacza to samo skrócenie i nie jest błędem.
- W roczniku 1977 OCR zamienia nawiasy: `/`, `£`, `f`, `^` to `[`, a `J`, `7`, `j`, `}` to `]`. „/Kościelak Z.J (kos).” = AUTOR w całości, „£z fot.J” = ADNOTACJA w całości.
- Kilka opisów w jednym rekordzie: oznacz wszystkie po kolei. Kilka utworów wymienionych po „W:” = osobne TYTUL.
- Bez etykiety: `[W:]`, `[P:]`, „Repertuar.”, numery całostek, nagłówki WIELKIMI LITERAMI, serie wydawnicze, zawartość tomu wyliczona po opisie książki, nazwa działu po numerze strony, data i czas emisji („III, 20 XI, 52 min”), „Prem. 1976.”.
- Nie wiesz – nie oznaczaj.

Sprawdzenie własnego pliku:

    python3 kod_programistyczny/pelny_przeplyw/konwersja.py sprawdz dane/trzy_roczniki/odczyty/PLIK.txt
