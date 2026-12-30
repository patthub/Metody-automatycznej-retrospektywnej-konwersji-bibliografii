// Baza RDF w przeglądarce: Oxigraph 0.5.14 (npm „oxigraph”, licencja MIT lub Apache-2.0) w osobnym wątku, żeby strona nie zamierała.
import init, { Store } from "./oxigraph/web.js";
let baza;
const wczytaj = async () => {
  await init({ module_or_path: new URL("./oxigraph/web_bg.wasm", import.meta.url) });
  const s = new Store();
  const pliki = ["graf", "wzbogacenia"].map(async f => {
    const r = await fetch(`dane/${f}.ttl.gz?v=9`);
    if (!r.ok) throw new Error(`Nie udało się pobrać danych (${r.status}).`);
    return new Uint8Array(await new Response(r.body.pipeThrough(new DecompressionStream("gzip"))).arrayBuffer());
  });
  for (const p of pliki) s.load(await p, { format: "text/turtle", lenient: true, no_transaction: true });
  return s;
};
const wezel = t => t && { v: t.value, u: t.termType === "NamedNode" };
onmessage = async ({ data }) => {
  try {
    postMessage({ stan: baza ? "liczy" : "wczytuje" });
    const s = await (baza ??= wczytaj());
    postMessage({ stan: "liczy" });
    const t = performance.now(), w = s.query(data);
    const ms = performance.now() - t;
    if (typeof w === "boolean") return postMessage({ kolumny: ["wynik"], wiersze: [[{ v: w ? "tak" : "nie" }]], ms });
    if (w[0]?.subject) return postMessage({ kolumny: ["podmiot", "właściwość", "wartość"], wiersze: w.map(q => [q.subject, q.predicate, q.object].map(wezel)), ms });
    const kolumny = [...new Set(w.flatMap(m => [...m.keys()]))];
    postMessage({ kolumny, wiersze: w.map(m => kolumny.map(k => wezel(m.get(k)))), ms });
  } catch (e) {
    if (baza) await baza.catch(() => { baza = null; }); // nieudane pobranie: następne zapytanie spróbuje od nowa
    postMessage({ blad: String(e.message || e) });
  }
};
