// Strona zapytań: edytor, przykłady, tabela wyników. Sama baza jest w sparql-baza.js.
const $ = id => document.getElementById(id), esc = s => String(s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]);
const fmt = n => n.toLocaleString("pl-PL"), PX = "PREFIX schema: <http://schema.org/>\nPREFIX skos: <http://www.w3.org/2004/02/skos/core#>\n\n", MAKS = 500;
const PRZYKLADY = [
  ["O kim pisano najczęściej", `SELECT ?osoba ?nazwisko (COUNT(?opis) AS ?opisy) WHERE {
  ?opis schema:about ?osoba .
  ?osoba a schema:Person ; schema:name ?nazwisko .
}
GROUP BY ?osoba ?nazwisko
ORDER BY DESC(?opisy)
LIMIT 25`],
  ["Teksty o Mickiewiczu z 1959 roku", `SELECT ?opis ?tytul ?autor ?czasopismo ?numer WHERE {
  ?opis schema:about ?kto ; schema:datePublished "1959" ; schema:name ?tytul ; schema:isPartOf ?c .
  ?kto schema:name "Mickiewicz, Adam"@pl .
  ?c a schema:Periodical ; schema:name ?czasopismo .
  OPTIONAL { ?opis schema:pagination ?numer }
  OPTIONAL { ?opis schema:author/schema:name ?autor }
}
LIMIT 100`],
  ["Kto pisał w „Twórczości”", `SELECT ?autor ?nazwisko (COUNT(?opis) AS ?teksty) WHERE {
  ?czasopismo a schema:Periodical ; schema:name "Twórczość"@pl .
  ?opis schema:isPartOf ?czasopismo ; schema:author ?autor .
  ?autor schema:name ?nazwisko .
}
GROUP BY ?autor ?nazwisko
ORDER BY DESC(?teksty)
LIMIT 25`],
  ["Polemiki: kto z kim", `SELECT ?polemika ?polemista ?tekst ?autor WHERE {
  ?polemika schema:citation ?tekst ; schema:text ?zapis ; schema:author/schema:name ?polemista .
  ?tekst schema:author/schema:name ?autor .
  FILTER(CONTAINS(LCASE(?zapis), "polem"))
}
LIMIT 100`],
  ["Osoby z Wikidatą, urodzone w 1924", `SELECT ?osoba ?nazwisko ?wikidata (COUNT(?opis) AS ?opisy) WHERE {
  ?osoba schema:birthDate "1924" ; schema:name ?nazwisko ; schema:sameAs ?wikidata .
  FILTER(STRSTARTS(STR(?wikidata), "http://www.wikidata.org/"))
  ?opis schema:author|schema:about ?osoba .
}
GROUP BY ?osoba ?nazwisko ?wikidata
ORDER BY DESC(?opisy)
LIMIT 25`],
  ["Trudne opisy i powody trudności", `SELECT ?powod (COUNT(?opis) AS ?opisy) WHERE {
  ?opis schema:creativeWorkStatus ?status ; skos:editorialNote ?powod .
}
GROUP BY ?powod
ORDER BY DESC(?opisy)`],
  ["Niepewne połączenia z BN", `SELECT ?osoba ?w_bibliografii ?w_BN WHERE {
  ?osoba a schema:Person ; skos:editorialNote ?uwaga ; schema:name ?w_bibliografii ; schema:sameAs ?w_BN .
  FILTER(CONTAINS(STR(?w_BN), "bn.org.pl"))
}
ORDER BY ?w_bibliografii`],
];
let baza, wynik;

function adres(u) { // adresy z grafu nie otwierają się jeszcze w sieci: prowadzimy do kart w katalogu
  let m = u.match(/^https:\/\/retropbl\.ibl\.waw\.pl\/bibliographic\/b(\d{4})0000(\d{5})([a-z]?)(\d{4})$/);
  if (m && +m[2]) return +m[4] ? `./?opis=${m[1]}-${+m[2]}${m[3]}-${+m[4]}` : `./?rok=${m[1]}&q=${+m[2]}${m[3]}`;
  m = u.match(/^https:\/\/retropbl\.ibl\.waw\.pl\/authorities\/\w+\/a0000(\d{4})(\d{8})$/);
  return m ? `./?podmiot=${+m[1]}-${+m[2]}` : /^https?:/.test(u) && !u.startsWith("https://retropbl.") ? u : null;
}
const komorka = t => { if (!t) return ""; const a = t.u && adres(t.v), n = esc(t.v.replace("https://retropbl.ibl.waw.pl/", "").replace("http://schema.org/", "schema:")); return a ? `<a href="${esc(a)}">${n}</a>` : n; };
function koniec(tekst, blad) { $("uruchom").disabled = false; $("przerwij").hidden = true; $("stan").textContent = tekst; $("stan").className = blad ? "blad" : "muted"; }

function odbierz({ data: d }) {
  if (d.stan) { $("stan").textContent = d.stan === "wczytuje" ? "Pobieram i wczytuję bazę…" : "Liczę…"; return; }
  if (d.blad) return koniec(d.blad, true);
  wynik = d;
  koniec(`${d.wiersze.length ? `Wierszy: ${fmt(d.wiersze.length)}` : "Brak wyników"} · ${(d.ms / 1000).toLocaleString("pl-PL", { maximumFractionDigits: 2 })} s${d.wiersze.length > MAKS ? ` · pokazano pierwsze ${MAKS}, całość w CSV` : ""}`);
  $("csv").hidden = !d.wiersze.length;
  $("wynik").innerHTML = d.wiersze.length ? `<table><thead><tr>${d.kolumny.map(k => `<th scope="col">${esc(k)}</th>`).join("")}</tr></thead><tbody>${d.wiersze.slice(0, MAKS).map(w => `<tr>${w.map(t => `<td>${komorka(t)}</td>`).join("")}</tr>`).join("")}</tbody></table>` : "";
}
function start() {
  baza = new Worker("sparql-baza.js", { type: "module" });
  baza.onmessage = odbierz;
  baza.onerror = () => { baza.terminate(); baza = null; koniec("Baza przestała działać. Możliwe, że zabrakło pamięci albo przeglądarka jest zbyt stara.", true); };
}
function uruchom() {
  if ($("uruchom").disabled || !$("zapytanie").value.trim()) return;
  if (!baza) start();
  $("uruchom").disabled = true; $("przerwij").hidden = false; $("csv").hidden = true; $("wynik").innerHTML = ""; $("stan").className = "muted"; $("stan").textContent = "Liczę…";
  history.replaceState(null, "", "?" + new URLSearchParams({ zapytanie: $("zapytanie").value }));
  baza.postMessage($("zapytanie").value);
}
$("uruchom").onclick = uruchom;
$("przerwij").onclick = () => { baza.terminate(); baza = null; koniec("Przerwano. Następne zapytanie wczyta bazę od nowa."); };
$("zapytanie").onkeydown = e => { if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) { e.preventDefault(); uruchom(); } };
$("csv").onclick = () => {
  const pole = s => `"${String(s).replace(/^([=+\-@\t])/, "'$1").replaceAll('"', '""')}"`; // apostrof: arkusz nie potraktuje szumu OCR jako formuły
  const a = document.createElement("a");
  a.href = URL.createObjectURL(new Blob(["\ufeff" + [wynik.kolumny, ...wynik.wiersze.map(w => w.map(t => t ? t.v : ""))].map(w => w.map(pole).join(",")).join("\r\n")], { type: "text/csv" }));
  a.download = "pbl-sparql.csv"; a.click(); setTimeout(() => URL.revokeObjectURL(a.href), 5000);
};
const wybierz = i => { $("zapytanie").value = PX + PRZYKLADY[i][1]; [...$("przyklady").children].forEach((b, j) => b.setAttribute("aria-pressed", i === j)); };
$("przyklady").innerHTML = PRZYKLADY.map(([n]) => `<button type="button" aria-pressed="false">${n}</button>`).join("");
[...$("przyklady").children].forEach((b, i) => { b.onclick = () => { wybierz(i); uruchom(); }; });
const zAdresu = new URLSearchParams(location.search).get("zapytanie");
if (zAdresu) $("zapytanie").value = zAdresu; else wybierz(0);
