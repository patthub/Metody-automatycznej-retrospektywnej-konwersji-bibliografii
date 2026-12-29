#!/bin/sh
# Baza RDF całego zbioru (Oxigraph): lokalnie, SPARQL i okno zapytań pod http://127.0.0.1:7878
# sh baza.sh wczytaj   – buduje bazę od nowa z dane/pelny_zbior/*.ttl(.gz)
# sh baza.sh           – uruchamia serwer (tylko do odczytu)
set -e
cd "$(dirname "$0")/../../dane/pelny_zbior"
ox="uvx oxigraph@0.5.14"
if [ "$1" = wczytaj ]; then
    rm -rf baza_nowa
    $ox load --location baza_nowa --file graf_*.ttl.gz $(ls wzbogacenia.ttl 2>/dev/null)
    $ox optimize --location baza_nowa
    rm -rf baza && mv baza_nowa baza
else
    exec $ox serve-read-only --location baza --bind 127.0.0.1:7878
fi
