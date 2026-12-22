#!/bin/sh
# run_experiments.sh - Proje belgesindeki beş deneyi ve ek karşılaştırma
# deneylerini sırayla çalıştırır.
#
# Kullanım (proje kök dizininde):  sh scripts/run_experiments.sh [ek]
#   Parametresiz : yalnızca beş zorunlu deney (~5 dakika)
#   ek           : ayrıca 3b (kurtarmasız), 3c (ordered), 3d (hızlı dedektör)
#                  ve 2-logsuz deneyleri
#
# Her deney için üretilen dosyalar:
#   results/<ad>_terminal.txt : terminal çıktısı (-q: özet, uyarı, kilitlenme)
#   results/<ad>_olaylar.txt  : logun ilk 400 satırı (üretim, tüketim, kilit olayları)
#   results/<ad>_metrics.txt  : ölçüm raporu
#   results/<ad>_threads.csv  : iş parçacığı bazlı ölçümler
#   results/summary.csv       : tüm deneylerin tek satırlık özetleri
#   logs/<ad>.log.gz          : tüm olayları (kilit/semafor dahil) içeren log
set -u
BIN=./producer_consumer
[ -x "$BIN" ] || make || exit 1
mkdir -p results logs
rm -f results/summary.csv

run() {
    name=$1
    shift
    echo "===== $name başlıyor ($(date +%H:%M:%S)) ====="
    "$BIN" "$@" -q -n "$name" -l "logs/$name.log" > "results/${name}_terminal.txt" 2>&1
    echo "çıkış kodu: $?"
    grep -E "Ölçülen süre|Tüketilen öğe|Tespit edilen kilitlenme|^BAŞARILI|^BAŞARISIZ" "results/${name}_terminal.txt" | cut -c1-110
    [ -s "logs/$name.log" ] && head -n 400 "logs/$name.log" > "results/${name}_olaylar.txt"
    gzip -f "logs/$name.log"
}

run experiment1 config/experiment1.conf
run experiment2 config/experiment2.conf
run experiment3 config/experiment3.conf
run experiment4 config/experiment4.conf
run experiment5 config/experiment5.conf

if [ "${1:-}" = "ek" ]; then
    run experiment3_norecovery config/experiment3_norecovery.conf
    run experiment3_ordered config/experiment3_ordered.conf
    run experiment3_fastdetect config/experiment3_fastdetect.conf
    # Loglama maliyetini görmek için Deney 2, dosya logu kapalı
    run experiment2_nolog config/experiment2.conf -L off
fi
echo "Tüm deneyler bitti. Özet: results/summary.csv"
