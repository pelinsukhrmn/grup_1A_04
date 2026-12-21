#!/bin/sh
# run_parser_tests.sh - Yapılandırma ayrıştırıcısı ve dedektör için otomatik testler
#   Kullanım: sh tests/run_parser_tests.sh ./producer_consumer
#   bad_*.conf  : ayrıştırıcı REDDETMELİ (çıkış kodu 1)
#   ok_*.conf   : ayrıştırıcı KABUL ETMELİ (çıkış kodu 0)
#   Ayrıca: döngüsüz kalıcı bloke senaryosunda dedektörün yanlış
#   "kilitlenme" alarmı vermediği, ayrı bir uyarı verdiği denetlenir.
BIN=${1:-./producer_consumer}
DIR=$(dirname "$0")/configs
pass=0; fail=0

for f in "$DIR"/bad_*.conf; do
    msg=$("$BIN" "$f" --check 2>&1 >/dev/null | grep "HATA")
    if "$BIN" "$f" --check >/dev/null 2>&1; then
        echo "BAŞARISIZ: $(basename "$f") kabul edildi (reddedilmeliydi)"; fail=$((fail+1))
    else
        echo "geçti    : $(basename "$f") reddedildi -> ${msg#HATA: yapılandırma geçersiz }"; pass=$((pass+1))
    fi
done
for f in "$DIR"/ok_*.conf config/*.conf; do
    if "$BIN" "$f" --check >/dev/null 2>&1; then
        echo "geçti    : $(basename "$f") kabul edildi"; pass=$((pass+1))
    else
        echo "BAŞARISIZ: $(basename "$f") reddedildi"; fail=$((fail+1)); "$BIN" "$f" --check 2>&1 | tail -1
    fi
done

# Çalışma zamanı testi: döngüsüz kalıcı bloke kilitlenme sayılmamalı
out=$("$BIN" "$DIR/ok_stuck_no_cycle.conf" -q -o /tmp/pc_test_results -l /tmp/pc_test.log 2>&1)
if echo "$out" | grep -q "Kalıcı bloke" && echo "$out" | grep -q "Tespit edilen kilitlenme : 0"; then
    echo "geçti    : döngüsüz kalıcı bloke doğru sınıflandırıldı (kilitlenme sayılmadı)"; pass=$((pass+1))
else
    echo "BAŞARISIZ: döngüsüz kalıcı bloke testi"; fail=$((fail+1))
fi

echo "-----------------------------------------"
echo "Toplam: $pass geçti, $fail başarısız"
[ "$fail" -eq 0 ]
