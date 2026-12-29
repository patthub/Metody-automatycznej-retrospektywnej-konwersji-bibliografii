// Biblioteka PBL: cały katalog w pamięci przeglądarki, adresy w parametrach (?q=…, ?opis=…, ?podmiot=…, ?indeks=…).
// ponytail: wyszukiwanie = przejście po ~72 tys. opisów (kilkadziesiąt ms); indeks odwrócony, gdy dojdą wszystkie roczniki
const K = { rok: 0, nr: 1, rodzaj: 2, tytul: 3, aut: 4, wsp: 5, temat: 6, czas: 7, wyd: 8, msc: 9, numer: 10, rec: 11, uwagi: 12, fiz: 13, data: 14, podpis: 15, odczyt: 16, kol: 17, emisja: 18, mms: 19, gat: 20, druk: 21, utwor: 22, osob: 23, rel: 24 };
const RODZAJ = ["Artykuł, tekst w czasopiśmie", "Wiersz", "Proza", "Książka", "Recenzja, polemika, omówienie", "Spektakl, audycja i inne"];
const RODZAJ1 = ["Artykuł", "Wiersz", "Proza", "Książka", "Recenzja", "Spektakl, audycja lub inne"];
const ODCZYT = ["Reguły (pełne dopasowanie)", "Model językowy, poprawione", "Model językowy, bez zmian", "Niesprawdzone"];
const TYP = ["Osoba", "Instytucja lub wydawca", "Miejsce", "Czasopismo lub źródło", "Hasło rzeczowe"];
const ETYKIETY = { ADNOTACJA: "adnotacja", AUTOR: "autor", CZASOPISMO: "czasopismo", DATA_WYDANIA: "data", MIEJSCE_WYDANIA: "miejsce", NUMER_CZASOPISMA: "numer, strony", NUMER_WYDANIA: "wydanie", OPIS_FIZYCZNY: "objętość", OZNACZENIE_RODZAJU_WSPOLPRACY: "rola", RODZAJ_DZIELA_ZALEZNEGO: "relacja", TYTUL: "tytuł", WSPOLAUTOR: "współtwórca", WYDAWNICTWO: "wydawca" };
const TOM = { 1946: "1946", 1959: "1959", 1977: "1977 (cz. II)" };
const URI = "https://retropbl.ibl.waw.pl/";
const NA_STRONIE = 50;

const $ = id => document.getElementById(id), app = $("app");
const esc = s => String(s ?? "").replace(/[&<>"']/g, c => `&#${c.charCodeAt(0)};`);
const fmt = n => n.toLocaleString("pl");
const PL = new Intl.PluralRules("pl"), forma = (n, one, few, many) => ({ one, few }[PL.select(n)] || many);
const ile = n => `${fmt(n)} ${forma(n, "opis", "opisy", "opisów")}`;
// bez wielkości liter i znaków diakrytycznych; długość zostaje ta sama, więc trafienia można podświetlić w oryginale
const fold = s => s.toLowerCase().replace(/[^\x00-\x7f]/g, c => (c === "ł" ? "l" : c.normalize("NFD")[0]));
const slowa = s => " " + fold(s).replace(/[^\p{L}\p{N}]/gu, " ");
const abc = new Intl.Collator("pl").compare;

let E, O, T = null, L, wg, poKodzie, poAdresie, H;
const nazwa = i => { const e = E[i]; return e[1] === 0 ? e[0].split(", ").reverse().join(" ") : e[0]; };
const adres = r => `${r[K.rok]}-${r[K.nr]}-${r[K.kol]}`;
const lp = i => `<a href="?podmiot=${E[i][9]}">${esc(nazwa(i))}</a>`;
const daty = e => (e[6] || e[7] ? `${e[6] || "?"}–${e[7]}` : "");
// opis bez tytułu dostaje etykietę z kontekstu, oznaczoną kursywą
function tytul(r) {
  if (r[K.tytul]) return [r[K.tytul], false];
  if (r[K.druk]) return [`[Inny druk: ${O[r[K.druk] - 1][K.tytul]}]`, true];
  if (r[K.utwor]) return [`[Recenzja: ${r[K.utwor]}]`, true];
  const x = r[K.rec] ? O[r[K.rec] - 1] : null;
  if (x && x !== r && x[K.tytul]) return [`[${r[K.rel] || "Recenzja"}: ${x[K.tytul]}]`, true];
  if (r[K.rel] && r[K.temat] >= 0) return [`[${r[K.rel]}, pod hasłem: ${nazwa(r[K.temat])}]`, true];
  return [r[K.temat] >= 0 ? `[Pod hasłem: ${nazwa(r[K.temat])}]` : "[Bez tytułu]", true];
}
const tematy = r => [...new Set([...(r[K.temat] >= 0 ? [r[K.temat]] : []), ...r[K.osob]])]; // hasło i osoby, których dotyczy opis
const zrodlo = r => [r[K.czas] >= 0 ? nazwa(r[K.czas]) : "", r[K.msc].map(nazwa).join(", "), r[K.wyd] >= 0 ? nazwa(r[K.wyd]) : "", r[K.data], r[K.fiz], r[K.numer], r[K.emisja]].filter(Boolean).join(", ");
const tworcy = r => [...r[K.aut].map(nazwa), r[K.podpis]].filter(Boolean).join(", ");

// --- wyszukiwanie ---
const POLA = { "": "Wszędzie", tytul: "Tytuł", autor: "Autor, współtwórca", temat: "Temat", zrodlo: "Czasopismo, wydawca" };
function indeksuj() {
  const n = E.map(e => slowa(`${e[0]} ${e[2].join(" ")}`));
  H = { tytul: [], autor: [], temat: [], zrodlo: [], "": [] };
  O.forEach((r, k) => {
    const z = a => a.map(i => n[i]).join("");
    H.tytul[k] = slowa(r[K.tytul]);
    H.autor[k] = z([...r[K.aut], ...r[K.wsp]]) + slowa(r[K.podpis]);
    H.temat[k] = z(tematy(r)) + slowa(r[K.utwor]);
    H.zrodlo[k] = z([r[K.czas], r[K.wyd], ...r[K.msc]].filter(i => i >= 0));
    H[""][k] = H.tytul[k] + H.autor[k] + H.temat[k] + H.zrodlo[k] + slowa(`${r[K.uwagi]} ${r[K.gat]} ${r[K.nr]}`) + (T ? slowa(T[k][0]) : "");
  });
}
// „słowo” = początek wyrazu, "w cudzysłowie" = fraza, -słowo = bez niego
function terminy(q) {
  return [...q.matchAll(/(^|\s)(-?)(?:["„”]([^"„”]+)["„”]?|([^\s"„”]+))/g)].map(m => ({ nie: !!m[2], t: slowa(m[3] ?? m[4]).replace(/ +/g, " ").trimEnd(), fraza: m[3] != null })).filter(x => x.t.trim())
    .flatMap(x => (x.fraza ? [x] : x.t.trim().split(" ").map(w => ({ ...x, t: " " + w }))));
}
const FASETY = {
  rodzaj: { t: "Rodzaj", w: r => [r[K.rodzaj]], n: v => RODZAJ[v], kod: v => v },
  rok: { t: "Rocznik PBL", w: r => [r[K.rok]], n: v => TOM[v], kod: v => v },
  autor: { t: "Autor", w: r => r[K.aut] }, temat: { t: "Temat", w: tematy },
  czasopismo: { t: "Czasopismo", w: r => (r[K.czas] >= 0 ? [r[K.czas]] : []) }, wspol: { t: "Tłumacz, redaktor, ilustrator…", w: r => r[K.wsp] },
  wydawca: { t: "Wydawca", w: r => (r[K.wyd] >= 0 ? [r[K.wyd]] : []) }, miejsce: { t: "Miejsce wydania", w: r => r[K.msc] },
  odczyt: { t: "Sposób odczytu", w: r => [r[K.odczyt]], n: v => ODCZYT[v], kod: v => v },
};
for (const f of Object.values(FASETY)) { f.n ??= nazwa; f.kod ??= v => E[v][9]; }
const wartosc = (k, s) => (["rodzaj", "rok", "odczyt"].includes(k) ? (/^\d+$/.test(s) && FASETY[k].n(+s) ? +s : null) : poKodzie.get(s) ?? null);

function szukaj(P) {
  const q = terminy(P.get("q") || ""), pole = P.get("pole") in POLA && P.get("pole") ? P.get("pole") : "", h = H[pole];
  const wyb = Object.fromEntries(Object.keys(FASETY).map(k => [k, new Set(P.getAll(k).map(s => wartosc(k, s)).filter(v => v !== null))]));
  const akt = Object.keys(FASETY).filter(k => wyb[k].size), licz = Object.fromEntries(Object.keys(FASETY).map(k => [k, new Map()])), wyn = [];
  for (let i = 0; i < O.length; i++) {
    if (q.some(x => h[i].includes(x.t) === x.nie)) continue;
    const r = O[i], nie = akt.filter(k => !FASETY[k].w(r).some(v => wyb[k].has(v)));
    if (!nie.length) wyn.push(i);
    if (nie.length > 1) continue;
    // licznik fasety: przy wszystkich pozostałych filtrach, ale bez niej samej
    for (const k of nie.length ? nie : Object.keys(FASETY)) for (const v of new Set(FASETY[k].w(r))) licz[k].set(v, (licz[k].get(v) || 0) + 1);
  }
  const sort = P.get("sort") || (q.length ? "trafnosc" : "pbl");
  const klucz = { tytul: r => r[K.tytul].replace(/^[^\p{L}\p{N}]+/u, ""), autor: r => (r[K.aut].length ? E[r[K.aut][0]][0] : "") }[sort];
  if (klucz) { const m = new Map(wyn.map(i => [i, klucz(O[i])])); wyn.sort((a, b) => !m.get(a) - !m.get(b) || abc(m.get(a), m.get(b)) || a - b); }
  if (sort === "trafnosc") {
    const w = new Map(wyn.map(i => [i, q.reduce((s, x) => s + (x.nie ? 0 : 4 * H.tytul[i].includes(x.t) + 3 * H.autor[i].includes(x.t) + 2 * H.temat[i].includes(x.t) + H.zrodlo[i].includes(x.t)), 0) - Math.min(H.tytul[i].length, 200) / 400]));
    wyn.sort((a, b) => w.get(b) - w.get(a) || a - b);
  }
  return { q, wyb, licz, wyn, sort, pole };
}
function podswietl(s, q) {
  const f = slowa(s).slice(1), zn = [];
  for (const { t, nie } of q) if (!nie) for (let p = (" " + f).indexOf(t); p >= 0; p = (" " + f).indexOf(t, p + 1)) zn.push([p, p + t.length - 1]);
  zn.sort((a, b) => a[0] - b[0]);
  let out = "", pos = 0;
  for (const [a, b] of zn) if (a >= pos) { out += esc(s.slice(pos, a)) + `<mark>${esc(s.slice(a, b))}</mark>`; pos = b; }
  return out + esc(s.slice(pos));
}
function pozycja(i, q = []) {
  const r = O[i], [t, bez] = tytul(r), kto = tworcy(r), z = zrodlo(r);
  return `<li><div><h3${bez ? ' class="bez"' : ""}><a href="?opis=${adres(r)}">${podswietl(t, q)}</a></h3>
    ${kto ? `<p>${podswietl(kto, q)}</p>` : ""}${z ? `<p class="muted">${podswietl(z, q)}</p>` : ""}
    ${tematy(r).length && !bez ? `<p class="muted">Temat: ${tematy(r).map(lp).join(", ")}</p>` : ""}</div>
    <div class="bok"><span class="label">${RODZAJ1[r[K.rodzaj]]}</span><span class="sig">PBL ${r[K.rok]}, poz. ${esc(r[K.nr])}</span></div></li>`;
}

const parametry = (P, zmien) => { const p = new URLSearchParams(P); p.delete("s"); zmien(p); return "?" + p; };
const przelacz = (P, k, kod) => parametry(P, p => { const v = p.getAll(k), s = String(kod); p.delete(k); (v.includes(s) ? v.filter(x => x !== s) : [...v, s]).forEach(x => p.append(k, x)); });
const formularz = (P, maly) => `<form role="search" class="search${maly ? " small" : ""}">
  ${maly ? "" : `<select name="pole" aria-label="Zakres wyszukiwania">${Object.entries(POLA).map(([k, v]) => `<option value="${k}"${(P.get("pole") || "") === k ? " selected" : ""}>${v}</option>`).join("")}</select>`}
  <input type="search" name="q" value="${maly ? "" : esc(P.get("q") || "")}" placeholder="${maly ? "Szukaj w katalogu" : "Szukaj: tytuł, autor, temat, czasopismo"}" aria-label="Szukaj w katalogu"><button class="btn">Szukaj</button></form>`;

let rozwiniete = new Set(), biezace = [];
function widokSzukaj(P) {
  const w = szukaj(P), { q, wyb, licz, wyn } = w, str = Math.max(1, Math.min(parseInt(P.get("s")) || 1, Math.ceil(wyn.length / NA_STRONIE) || 1)), szeroko = innerWidth > 900;
  biezace = wyn;
  const fasety = Object.entries(FASETY).map(([k, f], nrF) => {
    let v = [...licz[k]].sort((a, b) => b[1] - a[1]); if (k === "rok") v.sort((a, b) => a[0] - b[0]);
    v = [...v.filter(([x]) => wyb[k].has(x)), ...[...wyb[k]].filter(x => !licz[k].has(x)).map(x => [x, 0]), ...v.filter(([x]) => !wyb[k].has(x))];
    if (!v.length) return "";
    const max = rozwiniete.has(k) ? 60 : 8;
    return `<details class="facet"${nrF < 5 || wyb[k].size ? " open" : ""}><summary>${f.t}</summary><ul>${v.slice(0, max).map(([x, n]) => `<li><a href="${esc(przelacz(P, k, f.kod(x)))}" rel="nofollow"${wyb[k].has(x) ? ' aria-current="true"' : ""}><span>${esc(f.n(x))}</span><span class="n">${fmt(n)}</span></a></li>`).join("")}</ul>
      ${v.length > 8 ? `<button type="button" data-wiecej="${k}">${rozwiniete.has(k) ? "Pokaż mniej" : `Pokaż więcej (${fmt(v.length - 8)})`}</button>` : ""}</details>`;
  }).join("");
  const chips = [P.get("q")?.trim() && `<a href="${esc(parametry(P, p => { p.delete("q"); p.delete("pole"); }))}">${w.pole ? POLA[w.pole] + ": " : ""}„${esc(P.get("q"))}”</a>`,
    ...Object.keys(FASETY).flatMap(k => [...wyb[k]].map(v => `<a href="${esc(przelacz(P, k, FASETY[k].kod(v)))}">${FASETY[k].t}: ${esc(FASETY[k].n(v))}</a>`))].filter(Boolean);
  const strony = Math.ceil(wyn.length / NA_STRONIE), doStr = n => esc(parametry(P, p => p.set("s", n)));
  document.title = (P.get("q") ? `${P.get("q")} – ` : "") + "Polska Bibliografia Literacka – biblioteka cyfrowa";
  app.innerHTML = `<section class="hero"><div class="wrap"><p class="label">Biblioteka cyfrowa</p>
    <p class="display" style="margin:10px 0 0;font-size:clamp(2rem,4vw,3.8rem);line-height:1.05">Polska Bibliografia Literacka<span style="color:var(--accent)">.</span></p>
    <div class="hero-meta"><p>Artykuły, wiersze, książki, recenzje i spektakle opisane w rocznikach 1946, 1959 i 1977 (cz. II), połączone z osobami i czasopismami.</p>
    <p class="label">${ile(O.length)} · ${fmt(wg.osoby)} osób</p></div>${formularz(P)}
    <p class="hint">Wystarczy początek wyrazu, polskie znaki nie są konieczne. Fraza: "pan tadeusz". Wykluczenie: -recenzja.${T ? "" : " Trwa wczytywanie pełnych tekstów rekordów…"}</p></div></section>
  <main class="wrap results-layout"><aside class="facets" aria-label="Filtry"><h2 class="label">Zawęź wyniki</h2><details class="wszystkie"${szeroko ? " open" : ""}><summary${szeroko ? " hidden" : ""}>Zawęź wyniki</summary>${fasety}</details></aside>
  <section class="results" aria-labelledby="count"><div class="results-head"><h1 id="count" tabindex="-1">${ile(wyn.length)}</h1><div class="tools">
    <button class="btn-line" type="button" data-csv${wyn.length ? "" : " disabled"}>Pobierz CSV</button>
    <label class="label">Sortuj <select id="sort">${[...(q.length ? [["trafnosc", "Trafność"]] : []), ["pbl", "Kolejność w PBL"], ["tytul", "Tytuł A–Z"], ["autor", "Autor A–Z"]].map(([v, n]) => `<option value="${v}"${v === w.sort ? " selected" : ""}>${n}</option>`).join("")}</select></label></div></div>
    ${chips.length ? `<div class="active">${chips.join("")}${chips.length > 1 ? '<a class="reset" href="./">Wyczyść wszystko</a>' : ""}</div>` : ""}
    <ul class="opisy">${wyn.slice((str - 1) * NA_STRONIE, str * NA_STRONIE).map(i => pozycja(i, q)).join("") || '<li><p>Brak wyników. Skróć wyraz, zmień zakres wyszukiwania albo <a href="./">wyczyść filtry</a>. Nazwy bywają zniekształcone przez OCR.</p></li>'}</ul>
    ${strony > 1 ? `<nav class="pager" aria-label="Strony wyników">${str > 1 ? `<a class="btn-line" href="${doStr(str - 1)}">← Poprzednia</a>` : "<span></span>"}<span>Strona ${fmt(str)} z ${fmt(strony)}</span>${str < strony ? `<a class="btn-line" href="${doStr(str + 1)}">Następna →</a>` : "<span></span>"}</nav>` : '<div style="height:48px"></div>'}
  </section></main>`;
  $("sort").onchange = e => idz(parametry(P, p => p.set("sort", e.target.value)));
}

// --- strona opisu ---
const gora = okruch => `<div class="record-top"><div class="wrap"><nav class="crumbs" aria-label="Ścieżka"><a href="./">Katalog</a> / ${okruch}</nav>${formularz(new URLSearchParams(), true)}</div></div>`;
const sekcja = (t, n, link, lista) => (n ? `<section class="section"><div class="section-head"><h2 class="display">${t}</h2>${n > lista.length ? `<a class="label" href="${link}">Wszystkie (${fmt(n)}) →</a>` : `<span class="label">${ile(n)}</span>`}</div><ul class="opisy">${lista.map(i => pozycja(i)).join("")}</ul></section>` : "");
const bn = mms => `https://katalogi.bn.org.pl/permalink/48OMNIS_NLOP/2nrd9p/${mms.startsWith("alma") ? mms : "alma" + mms}`;
const zew = (u, t) => `<a href="${esc(u)}" target="_blank" rel="noopener">${t} ↗</a>`;

function widokOpis(k) {
  const r = O[k], [t, bez] = tytul(r), auto = r[K.aut].map(lp).concat(r[K.podpis] ? [esc(r[K.podpis])] : []);
  const uri = `${URI}bibliographic/b${r[K.rok]}0000${String(parseInt(r[K.nr])).padStart(5, "0")}${r[K.nr].replace(/^\d+/, "") || ""}${String(r[K.kol]).padStart(4, "0")}`;
  const adr = location.origin + location.pathname + "?opis=" + adres(r), kto = tworcy(r);
  const cyt = `${kto ? kto + ", " : ""}${t}${zrodlo(r) ? ", " + zrodlo(r) : ""}. W: Polska Bibliografia Literacka za rok ${TOM[r[K.rok]]}, poz. ${r[K.nr]}. ${adr}`;
  const rec = r[K.rec] ? r[K.rec] - 1 : -1, recenzje = O.reduce((a, x, i) => (x[K.rec] === k + 1 && i !== k ? [...a, i] : a), []);
  const obok = wg.calostka.get(`${r[K.rok]}-${r[K.nr]}`).filter(i => i !== k && !recenzje.includes(i));
  const pola = [["Autor", auto.join(", ")], ["Współtwórcy", r[K.wsp].map(lp).join(", ")], ["Źródło", r[K.czas] >= 0 ? lp(r[K.czas]) : ""], ["Numer, strony", esc(r[K.numer])], ["Miejsce wydania", r[K.msc].map(lp).join(", ")],
    ["Wydawca", r[K.wyd] >= 0 ? lp(r[K.wyd]) : ""], ["Data w opisie", esc(r[K.data])], ["Wydanie, objętość", esc(r[K.fiz])], ["Emisja", esc(r[K.emisja])], ["Temat", tematy(r).map(lp).join(", ")],
    ["Inny druk utworu", r[K.druk] ? `<a href="?opis=${adres(O[r[K.druk] - 1])}">${esc(O[r[K.druk] - 1][K.tytul])}</a>` : ""], ["Omawiany utwór", esc(r[K.utwor])], [r[K.rel] ? `Dotyczy (${r[K.rel].toLowerCase()})` : "Dotyczy", rec >= 0 && rec !== k ? `<a href="?opis=${adres(O[rec])}">${esc(tytul(O[rec])[0])}</a>` : ""], ["Adnotacja", esc(r[K.uwagi])], ["Gatunek (BN)", esc(r[K.gat])], ["Rocznik PBL", `<a href="?rok=${r[K.rok]}">${TOM[r[K.rok]]}</a>, poz. ${esc(r[K.nr])}`], ["Sposób odczytu", ODCZYT[r[K.odczyt]]]].filter(x => x[1]);
  document.title = `${t} – PBL`;
  app.innerHTML = `${gora(`<a href="?rodzaj=${r[K.rodzaj]}">${RODZAJ1[r[K.rodzaj]]}</a>`)}<main class="wrap"><div class="record-head"><p class="label">${r[K.rel] || RODZAJ1[r[K.rodzaj]]}</p><h1 tabindex="-1"${bez ? ' class="bez"' : ""}>${esc(t)}</h1>
    <p class="byline">${auto.join(", ")}</p><div class="meta-row label"><span>PBL ${TOM[r[K.rok]]}</span><span>poz. ${esc(r[K.nr])}</span>${r[K.czas] >= 0 ? `<span>${esc(nazwa(r[K.czas]))}</span>` : ""}</div></div>
    <div class="record-body" style="border-top:1px solid var(--line)"><div class="record-main">
      <section class="block"><h2 class="label">Opis i jego elementy</h2><p class="zapis" id="zapis">${T ? zapis(k) : "Wczytywanie…"}</p><p class="note">Fragment całostki, z którego powstał ten opis. Podkreślono rozpoznane elementy.</p></section>
      <section class="block"><h2 class="label">Całostka w tomie: poz. ${esc(r[K.nr])}</h2><div class="calostka" id="calostka" tabindex="0" role="region" aria-label="Tekst całostki">Wczytywanie…</div><p class="note">Dosłowny tekst całej pozycji po OCR, z błędami druku i skanowania. Zaznaczono miejsce tego opisu, a pozostałe fragmenty prowadzą do swoich opisów.</p></section>
      <section class="block"><h2 class="label">Szczegóły</h2><dl class="details">${pola.map(([a, b]) => `<div><dt>${a}</dt><dd>${b}</dd></div>`).join("")}</dl></section></div>
    <aside class="record-side"><section class="block"><h2 class="label">Jak cytować</h2><p class="cite" id="cyt">${esc(cyt)}</p><button class="btn-line" type="button" data-kopiuj>Kopiuj cytowanie</button> <button class="btn-line" type="button" data-bib="${k}">BibTeX</button> <button class="btn-line" type="button" data-ris="${k}">RIS</button></section>
      <section class="block"><h2 class="label">Identyfikatory</h2><ul class="links"><li><span>Pozycja</span><span class="sig">PBL ${r[K.rok]}/${esc(r[K.nr])}</span></li><li><span>URI w grafie</span><span class="sig">${esc(uri)}</span></li></ul></section>
      ${r[K.mms] ? `<section class="block"><h2 class="label">Zobacz też</h2><ul class="links"><li><span>Książka w katalogu</span>${zew(bn(r[K.mms]), "Biblioteka Narodowa")}</li></ul></section>` : ""}</aside></div>
    ${sekcja("Recenzje, polemiki i omówienia", recenzje.length, "", recenzje)}
    ${sekcja("W tej samej pozycji bibliografii", obok.length, `?q=${encodeURIComponent(r[K.nr])}`, obok)}
    ${r[K.aut].slice(0, 2).map(a => { const x = wg.aut.get(a).filter(i => i !== k); return sekcja(`Tego samego autora: ${esc(nazwa(a))}`, x.length, `?autor=${E[a][9]}`, x.slice(0, 5)); }).join("")}<div style="height:48px"></div></main>`;
  pokazCalostke(r);
}
const tomy = {}; // teksty całostek pobierane rocznikami, dopiero przy pierwszym otwartym opisie
async function pokazCalostke(r) {
  const el = $("calostka");
  try {
    const d = await (tomy[r[K.rok]] ??= json(`calostki-${r[K.rok]}`));
    if (!el.isConnected) return;
    const [haslo, zPoz, t, miejsca] = d[r[K.nr]], moje = miejsca[r[K.kol]];
    let out = "", pos = 0;
    for (const [kol, [a, b]] of Object.entries(miejsca).sort((x, y) => x[1][0] - y[1][0] || y[1][1] - x[1][1])) {
      const ten = +kol === r[K.kol];
      if (a < pos || (!ten && moje && a < moje[1] && b > moje[0])) continue; // zachodzące na siebie: pierwszeństwo ma otwarty opis
      out += esc(t.slice(pos, a)) + (ten ? `<mark>${esc(t.slice(a, b))}</mark>` : `<a href="?opis=${r[K.rok]}-${r[K.nr]}-${kol}">${esc(t.slice(a, b))}</a>`); pos = b;
    }
    el.innerHTML = `${haslo ? `<p class="haslo">${esc(haslo)}${zPoz !== r[K.nr] ? ` <small>hasło drukowane przy poz. ${esc(zPoz)}</small>` : ""}</p>` : ""}<p>${out + esc(t.slice(pos))}</p>`;
    const m = el.querySelector("mark");
    if (m) el.scrollTop = m.offsetTop - el.clientHeight / 3;
  } catch (e) { delete tomy[r[K.rok]]; if (el.isConnected) el.textContent = "Nie udało się wczytać tekstu całostki."; }
}
function zapis(k) {
  const [t, enc] = T[k]; let out = "", pos = 0;
  for (const [a, b, l] of enc) if (a >= pos) { out += esc(t.slice(pos, a)) + `<span title="${ETYKIETY[L[l]]}">${esc(t.slice(a, b))}</span><small>${ETYKIETY[L[l]]}</small>`; pos = b; }
  return out + esc(t.slice(pos));
}

// --- strona osoby, czasopisma, hasła ---
function widokPodmiot(i) {
  const e = E[i], rs = wg.podmiot.get(i) || [], g = m => m.get(i) || [];
  const a = g(wg.aut), w = g(wg.wsp), t = g(wg.temat).filter(k => !O[k][K.aut].includes(i)), c = g(wg.czas), p = g(wg.wyd), m = g(wg.msc);
  const lata = Object.keys(TOM).map(y => [y, rs.filter(k => O[k][K.rok] === +y).length]).filter(x => x[1]);
  const typBN = e[3] && (e[1] === 0 ? `https://dbn.bn.org.pl/descriptor-details/${e[3]}` : e[1] === 3 ? bn(e[3]) : "");
  const linki = [typBN && ["Biblioteka Narodowa", typBN], e[4] && ["VIAF", `https://viaf.org/viaf/${e[4]}`], e[5] && ["Wikidata", `https://www.wikidata.org/wiki/${e[5]}`]].filter(Boolean);
  const top = (get, typ) => { const n = new Map(); for (const k of rs) for (const x of new Set(get(O[k]))) if (x >= 0 && x !== i && (typ == null || E[x][1] === typ)) n.set(x, (n.get(x) || 0) + 1); return [...n].sort((x, y) => y[1] - x[1]).slice(0, 10); };
  const lista = x => x.map(([j, n]) => `<li>${lp(j)}<span class="sig">${fmt(n)}</span></li>`).join("");
  const boki = [["Czasopisma", top(r => [r[K.czas]])], [e[1] === 0 ? "Pisali pod tym hasłem" : "Autorzy", top(r => (e[1] !== 0 || tematy(r).includes(i) ? r[K.aut] : []))], ["Tematy", e[1] === 0 ? top(r => (r[K.aut].includes(i) ? [r[K.temat]] : [])) : top(r => [r[K.temat]])]].filter(x => x[1].length);
  document.title = `${nazwa(i)} – PBL`;
  const szukaj = (k, l) => `?${k}=${e[9]}${l || ""}`;
  app.innerHTML = `${gora(`<a href="?indeks=${INDEKSY[e[1]][0]}">${INDEKSY[e[1]][1]}</a>`)}<main class="wrap"><div class="record-head"><p class="label">${TYP[e[1]]}</p><h1 tabindex="-1">${esc(nazwa(i))}</h1>
    <p class="byline">${esc([daty(e), e[8].replace(/\s*\(\d{4}[^)]*\)\s*$/, "")].filter(Boolean).join(", "))}</p><div class="meta-row label"><span>${ile(rs.length)}</span>${lata.map(([y, n]) => `<span>${TOM[y]}: ${fmt(n)}</span>`).join("")}</div></div>
    <div class="record-body" style="border-top:1px solid var(--line)"><div class="record-main siec"><section class="block"><h2 class="label">Najbliższe powiązania</h2>${siec(i, rs)}</section>
      <div class="listy">${boki.map(([n, x]) => `<section><h2 class="label">${n}</h2><ul class="links">${lista(x.slice(0, 6))}</ul></section>`).join("")}</div></div>
    <aside class="record-side">${linki.length ? `<section class="block"><h2 class="label">W innych bazach</h2><ul class="links">${linki.map(([n, u]) => `<li><span>${n}</span>${zew(u, "Otwórz")}</li>`).join("")}</ul></section>` : `<section class="block"><h2 class="label">W innych bazach</h2><p class="note">Nie połączono z kartoteką zewnętrzną.</p></section>`}
      ${e[2].length ? `<section class="block"><h2 class="label">Zapisy w bibliografii</h2><p class="muted">${esc(e[2].join("; "))}</p></section>` : ""}</aside></div>
    ${sekcja("Autor", a.length, szukaj("autor"), a.slice(0, 10))}${sekcja(e[1] === 0 ? "O tej osobie" : "Pod tym hasłem", t.length, szukaj("temat"), t.slice(0, 10))}${sekcja("Tłumacz, redaktor, ilustrator, reżyser", w.length, szukaj("wspol"), w.slice(0, 10))}
    ${sekcja("Opisy z tego źródła", c.length, szukaj("czasopismo"), c.slice(0, 10))}${sekcja("Wydane książki", p.length, szukaj("wydawca"), p.slice(0, 10))}${sekcja("Książki wydane w tym miejscu", m.length, szukaj("miejsce"), m.slice(0, 10))}<div style="height:48px"></div></main>`;
}
function siec(i, rs) {
  const n = new Map(); for (const k of rs) { const r = O[k]; for (const x of new Set([...r[K.aut], ...r[K.wsp], ...tematy(r), r[K.czas], r[K.wyd]])) if (x >= 0 && x !== i) n.set(x, (n.get(x) || 0) + 1); }
  const s = [...n].sort((a, b) => b[1] - a[1]), os = s.filter(([x]) => E[x][1] === 0).slice(0, 9), in_ = s.filter(([x]) => E[x][1] !== 0).slice(0, 9);
  if (!s.length) return '<p class="note">Brak powiązań.</p>';
  const W = 700, H1 = Math.max(os.length, in_.length, 3) * 36 + 16, cx = 350, cy = H1 / 2, max = s[0][1], kol = x => (E[x][1] === 0 ? "var(--ink)" : E[x][1] === 3 ? "var(--accent)" : "#8a8a86");
  const bok = (l, x, d) => l.map(([j, v], k) => { const y = cy + (k - (l.length - 1) / 2) * 36, t = nazwa(j), kr = t.length > 26 ? t.slice(0, 25) + "…" : t;
    return `<a class="node" href="?podmiot=${E[j][9]}" aria-label="${esc(t)}, wspólnych opisów: ${v}"><title>${esc(t)}: ${ile(v)}</title><path d="M${cx},${cy} C${(cx + x) / 2},${cy} ${(cx + x) / 2},${y} ${x},${y}" fill="none" stroke="#c9c9c5" stroke-width="${1 + 5 * v / max}"/><circle cx="${x}" cy="${y}" r="6" fill="${kol(j)}" stroke="#fff" stroke-width="2"/><rect x="${d < 0 ? 0 : x}" y="${y - 15}" width="${d < 0 ? x : W - x}" height="30" fill="transparent"/><text x="${x + d * 12}" y="${y + 4}" text-anchor="${d < 0 ? "end" : "start"}">${esc(kr)}</text></a>`; }).join("");
  return `<svg viewBox="0 0 ${W} ${H1}">${bok(os, 235, -1)}${bok(in_, 465, 1)}<circle cx="${cx}" cy="${cy}" r="11" fill="var(--accent)" stroke="#fff" stroke-width="3"/></svg>
    <div class="legend"><span><i style="background:var(--ink)"></i>osoby</span><span><i style="background:var(--accent)"></i>czasopisma</span><span><i style="background:#8a8a86"></i>hasła, wydawcy, instytucje</span><span>Grubość linii: liczba wspólnych opisów</span></div>`;
}

// --- indeksy A–Z ---
const INDEKSY = [["osoby", "Osoby"], ["instytucje", "Instytucje i wydawcy"], ["miejsca", "Miejsca wydania"], ["czasopisma", "Czasopisma i źródła"], ["hasla", "Hasła rzeczowe"]];
function widokIndeks(P) {
  const typ = Math.max(0, INDEKSY.findIndex(x => x[0] === P.get("indeks"))), f = slowa(P.get("f") || "").trimEnd();
  const lit = e => { const c = (e[0].match(/\p{L}/u) || ["#"])[0].toUpperCase().replace(/[ÀÁÂÄÅ]/, "A").replace(/[ÈÉÊË]/, "E").replace(/[ÖÔÕØ]/, "O").replace(/Ü/, "U").replace(/[ČÇ]/, "C").replace(/[ŠŞ]/, "S").replace(/Ž/, "Z"); return /[A-ZĄĆĘŁŃÓŚŹŻ]/.test(c) ? c : "#"; };
  const nrz = typ === 3 && P.has("nierozpoznane"), ukryte = typ === 3 ? E.filter(e => e[10]).length : 0;
  const wsz = E.map((e, i) => i).filter(i => E[i][1] === typ && (typ !== 3 || !!E[i][10] === nrz)), litery = [...new Set(wsz.map(i => lit(E[i])))].sort((a, b) => (a === "#") - (b === "#") || abc(a, b));
  const l = litery.includes(P.get("l")) ? P.get("l") : typ === 0 || typ === 3 ? litery[0] : "";
  const w = wsz.filter(i => (f.trim() ? slowa(E[i][0] + " " + E[i][2].join(" ")).includes(f) : !l || lit(E[i]) === l)).sort((a, b) => abc(E[a][0], E[b][0]));
  document.title = `Indeks: ${INDEKSY[typ][1]} – PBL`;
  app.innerHTML = `<main class="wrap"><div class="page-head"><p class="label">Indeksy</p><h1 tabindex="-1">${INDEKSY[typ][1]}</h1><p>${fmt(wsz.length)} ${forma(wsz.length, "nazwa", "nazwy", "nazw")}. Liczba przy nazwie to liczba powiązanych opisów.${typ !== 3 ? "" : nrz ? ' To skróty i pojedyncze zapisy, których nie udało się połączyć z tytułem czasopisma, zwykle zniekształcone przez OCR. <a href="?indeks=czasopisma">Pokaż rozpoznane</a>' : ` <a href="?indeks=czasopisma&nierozpoznane=1">Pokaż ${fmt(ukryte)} nierozpoznanych zapisów</a>`}</p></div>
    <nav class="tabs" aria-label="Rodzaj indeksu">${INDEKSY.map(([k, n], j) => `<a href="?indeks=${k}"${j === typ ? ' aria-current="page"' : ""}>${n}</a>`).join("")}</nav>
    <nav class="litery" aria-label="Litera">${litery.map(x => `<a href="?indeks=${INDEKSY[typ][0]}${nrz ? "&nierozpoznane=1" : ""}&l=${encodeURIComponent(x)}"${x === l && !f.trim() ? ' aria-current="true"' : ""}>${x}</a>`).join("")}</nav>
    <form class="search small" style="max-width:460px"><input type="hidden" name="indeks" value="${INDEKSY[typ][0]}">${nrz ? '<input type="hidden" name="nierozpoznane" value="1">' : ""}<input type="search" name="f" value="${esc(P.get("f") || "")}" placeholder="Znajdź w indeksie" aria-label="Znajdź w indeksie"><button class="btn">Znajdź</button></form>
    <ul class="indeks">${w.slice(0, 1500).map(i => `<li><a href="?podmiot=${E[i][9]}">${esc(E[i][0])}${daty(E[i]) ? ` <span class="muted">(${daty(E[i])})</span>` : ""}</a><span class="n">${fmt((wg.podmiot.get(i) || []).length)}</span></li>`).join("") || "<li>Nic nie znaleziono.</li>"}</ul>${w.length > 1500 ? `<p class="note">Pokazano pierwsze 1500 z ${fmt(w.length)}.</p>` : ""}</main>`;
}

function widokDane() {
  document.title = "Dane i metoda – PBL";
  const o = [0, 1, 2, 3].map(k => O.filter(r => r[K.odczyt] === k).length);
  app.innerHTML = `<main class="wrap"><div class="page-head"><p class="label">Dane otwarte</p><h1 tabindex="-1">Dane i metoda</h1><p>Katalog powstał z drukowanych roczników „Polskiej Bibliografii Literackiej”. Każdy opis jest też węzłem w grafie wiedzy (RDF, Schema.org i SKOS).</p></div><div class="tekst">
    <h2>Zapytania</h2><p>Graf można odpytywać w przeglądarce na stronie <a href="sparql.html">SPARQL</a>. Trudne opisy, które przeczytał model językowy, i przybliżone połączenia z Biblioteką Narodową są w nim oznaczone.</p>
    <h2>Pobieranie</h2><ul><li><a href="dane/graf.ttl.gz" download>Graf bibliografii</a> (Turtle, spakowany)</li><li><a href="dane/wzbogacenia.ttl.gz" download>Połączenia z Biblioteką Narodową, VIAF, Wikidatą i Geonames</a> (Turtle, spakowany)</li><li>Wyniki dowolnego wyszukiwania: przycisk „Pobierz CSV” w katalogu</li></ul>
    <h2>Jak powstały opisy</h2><p>Tekst po OCR podzielono na rekordy, a w nich oznaczono elementy opisu. ${fmt(o[0])} opisów rozpoznały ścisłe reguły, a ${fmt(o[1] + o[2])} trudniejszych przeczytał model językowy (w ${fmt(o[1])} poprawił propozycję reguł). Sposób odczytu widać przy każdym opisie i można po nim filtrować.</p>
    <h2>Czego się spodziewać</h2><ul><li>Opisów nie zweryfikowano ręcznie. W losowej próbce 102 opisów, przejrzanej po korektach, wyraźny błąd miało 10 (zwykle źle ucięty tytuł, błędny autor lub brak czasopisma).</li>
    <li>Utwory wydrukowane pod hasłem pisarza nie mają w tomie podanego autora. Autorstwo przypisano im na podstawie układu działu, więc pojedyncze teksty o pisarzu mogą figurować jako jego własne.</li><li>W recenzjach teatralnych autor sztuki jest tematem opisu, a autorem jest recenzent. Rozdzielono je tam, gdzie pozwalał na to zapis.</li><li>Część skrótów czasopism pozostała nierozpoznana. Są w <a href="?indeks=czasopisma&nierozpoznane=1">osobnym wykazie</a>.</li><li>Osoby połączono przez indeksy na końcu tomów. Imiennicy mogą być pomyleni, a warianty pisowni rozdzielone.</li><li>Adresy <code>${URI}…</code> to identyfikatory w grafie; jeszcze nie otwierają się w przeglądarce.</li><li>Rocznik 1977 obejmuje tylko część II. Skanów stron tu nie ma.</li></ul></div></main>`;
}

// --- eksport ---
function pobierz(nazwaPliku, tresc, typ) { const a = document.createElement("a"); a.href = URL.createObjectURL(new Blob([tresc], { type: typ })); a.download = nazwaPliku; a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 5000); }
function csv() {
  const pole = s => `"${String(s).replace(/^([=+\-@\t])/, "'$1").replaceAll('"', '""')}"`; // apostrof: arkusz nie potraktuje szumu OCR jako formuły
  const w = biezace.map(k => { const r = O[k]; return [`${r[K.rok]}`, r[K.nr], RODZAJ1[r[K.rodzaj]], r[K.tytul], [...r[K.aut].map(i => E[i][0]), r[K.podpis]].filter(Boolean).join("; "), r[K.wsp].map(i => E[i][0]).join("; "), tematy(r).map(i => E[i][0]).join("; "), r[K.czas] >= 0 ? E[r[K.czas]][0] : "", r[K.numer], r[K.msc].map(nazwa).join("; "), r[K.wyd] >= 0 ? nazwa(r[K.wyd]) : "", r[K.data], r[K.fiz], r[K.uwagi], ODCZYT[r[K.odczyt]], location.origin + location.pathname + "?opis=" + adres(r)].map(pole).join(","); });
  pobierz("pbl-wyniki.csv", "\ufeff" + ["rocznik,pozycja,rodzaj,tytuł,autor,współtwórcy,temat,czasopismo,numer,miejsce,wydawca,data,objętość,adnotacja,odczyt,adres", ...w].join("\r\n"), "text/csv");
}
const opisDo = r => ({ t: tytul(r)[0], a: r[K.aut].map(i => E[i][0]), c: r[K.czas] >= 0 ? nazwa(r[K.czas]) : "", w: r[K.wyd] >= 0 ? nazwa(r[K.wyd]) : "", m: r[K.msc].map(nazwa).join(", "), n: `Polska Bibliografia Literacka ${TOM[r[K.rok]]}, poz. ${r[K.nr]}`, u: location.origin + location.pathname + "?opis=" + adres(r) });
function bib(r) {
  const x = opisDo(r), c = s => s.replace(/[{}\\]/g, ""), f = [["title", x.t], ["author", x.a.join(" and ")], ["journal", x.c], ["number", r[K.numer]], ["publisher", x.w], ["address", x.m], ["year", String(r[K.rok])], ["note", x.n], ["url", x.u]].filter(y => y[1]);
  pobierz(`pbl-${adres(r)}.bib`, `@${r[K.rodzaj] === 3 ? "book" : x.c ? "article" : "misc"}{pbl-${adres(r)},\n${f.map(([k, v]) => `  ${k} = {${c(v)}}`).join(",\n")}\n}\n`, "application/x-bibtex");
}
function ris(r) {
  const x = opisDo(r), f = [["TY", r[K.rodzaj] === 3 ? "BOOK" : x.c ? "JOUR" : "GEN"], ["TI", x.t], ...x.a.map(a => ["AU", a]), ["JO", x.c], ["IS", r[K.numer]], ["PB", x.w], ["CY", x.m], ["PY", r[K.rok]], ["N1", x.n], ["UR", x.u]].filter(y => y[1]);
  pobierz(`pbl-${adres(r)}.ris`, f.map(([k, v]) => `${k}  - ${v}`).join("\r\n") + "\r\nER  - \r\n", "application/x-research-info-systems");
}

// --- nawigacja ---
function pokaz() {
  const P = new URLSearchParams(location.search), brak = t => { document.title = "Nie znaleziono – PBL"; app.innerHTML = `${gora("Nie znaleziono")}<main class="wrap"><div class="page-head"><h1 tabindex="-1">Nie znaleziono</h1><p>${t} <a href="./">Wróć do katalogu.</a></p></div></main>`; };
  let nav = "szukaj";
  if (P.has("opis")) { const k = poAdresie.get(P.get("opis")); k == null ? brak("Nie ma takiego opisu.") : widokOpis(k); }
  else if (P.has("podmiot")) { const i = poKodzie.get(P.get("podmiot")); nav = "indeks"; i == null ? brak("Nie ma takiej osoby, czasopisma ani hasła.") : widokPodmiot(i); }
  else if (P.has("indeks")) { nav = "indeks"; widokIndeks(P); }
  else if (P.get("strona") === "dane") { nav = "dane"; widokDane(); }
  else widokSzukaj(P);
  document.querySelectorAll("[data-nav]").forEach(a => (a.dataset.nav === nav ? a.setAttribute("aria-current", "page") : a.removeAttribute("aria-current")));
}
function idz(url, fokus = true) { history.pushState(null, "", url); pokaz(); scrollTo(0, 0); if (fokus) app.querySelector("h1")?.focus({ preventScroll: true }); }
document.addEventListener("click", e => {
  const b = e.target.closest("[data-wiecej],[data-csv],[data-kopiuj],[data-bib],[data-ris]");
  if (b) {
    if (b.dataset.wiecej) { const k = b.dataset.wiecej, y = scrollY; rozwiniete.has(k) ? rozwiniete.delete(k) : rozwiniete.add(k); pokaz(); scrollTo(0, y); app.querySelector(`[data-wiecej="${k}"]`)?.focus({ preventScroll: true }); }
    else if ("csv" in b.dataset) csv(); else if (b.dataset.bib) bib(O[b.dataset.bib]); else if (b.dataset.ris) ris(O[b.dataset.ris]);
    else navigator.clipboard.writeText($("cyt").textContent).then(() => (b.textContent = "Skopiowano"), () => getSelection().selectAllChildren($("cyt")));
    return;
  }
  const a = e.target.closest("a"), h = a?.getAttribute("href");
  if (!h || e.ctrlKey || e.metaKey || e.shiftKey || e.button || a.target || !(h === "./" || h[0] === "?")) return;
  e.preventDefault(); idz(h === "./" ? location.pathname : h);
});
document.addEventListener("submit", e => {
  e.preventDefault();
  const f = new FormData(e.target), P = new URLSearchParams(location.search), p = new URLSearchParams();
  // z katalogu nowe zapytanie zachowuje wybrane filtry
  if (!f.has("indeks") && !["opis", "podmiot", "indeks", "strona"].some(k => P.has(k))) for (const [k, v] of P) if (k in FASETY) p.append(k, v);
  for (const [k, v] of f) if (v.trim()) p.append(k, v.trim());
  idz(p.size ? "?" + p : location.pathname);
});
addEventListener("popstate", pokaz);

const json = f => fetch(`dane/${f}.json?v=5`).then(r => { if (!r.ok) throw Error(`${f}: ${r.status}`); return r.json(); });
json("katalog").then(d => {
  E = d.podmioty; O = d.opisy;
  poKodzie = new Map(E.map((e, i) => [e[9], i])); poAdresie = new Map(O.map((r, k) => [adres(r), k]));
  wg = { osoby: E.filter(e => e[1] === 0).length }; for (const k of ["aut", "wsp", "temat", "czas", "wyd", "msc", "podmiot", "calostka"]) wg[k] = new Map();
  const dodaj = (m, i, k) => { const x = m.get(i); x ? x.push(k) : m.set(i, [k]); };
  O.forEach((r, k) => {
    for (const p of ["aut", "wsp", "msc"]) for (const i of new Set(r[K[p]])) dodaj(wg[p], i, k);
    for (const i of tematy(r)) dodaj(wg.temat, i, k);
    for (const p of ["czas", "wyd"]) if (r[K[p]] >= 0) dodaj(wg[p], r[K[p]], k);
    for (const i of new Set([...r[K.aut], ...r[K.wsp], ...r[K.msc], ...tematy(r), r[K.czas], r[K.wyd]])) if (i >= 0) dodaj(wg.podmiot, i, k);
    dodaj(wg.calostka, `${r[K.rok]}-${r[K.nr]}`, k);
  });
  indeksuj(); pokaz();
  return json("teksty").then(d => { T = d.teksty; L = d.etykiety; indeksuj();
    const P = new URLSearchParams(location.search), k = poAdresie.get(P.get("opis"));
    if (k != null) $("zapis").innerHTML = zapis(k);
    // nie przerywaj pisania: odśwież tylko, gdy pole wyszukiwania jest nieaktywne
    else if (![...P.keys()].some(x => ["podmiot", "indeks", "strona"].includes(x)) && document.activeElement?.tagName !== "INPUT") { const y = scrollY; pokaz(); scrollTo(0, y); } });
}).catch(e => { if (!O) app.innerHTML = `<main class="wrap"><div class="page-head"><h1>Nie udało się wczytać katalogu</h1><p>${esc(e.message)}. Stronę trzeba otworzyć przez serwer, np. <code>python3 -m http.server -d docs</code>.</p></div></main>`; else console.error(e); });
