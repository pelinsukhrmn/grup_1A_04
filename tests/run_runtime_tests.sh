#!/bin/sh
# run_runtime_tests.sh - programı kısa süreli çalıştırıp davranışını denetler
#   Kullanım: sh tests/run_runtime_tests.sh ./producer_consumer
# Her koşu 2-3 s sürer. Çıktılar geçici bir dizine yazılır, results/ ve
# summary.csv'ye dokunulmaz. Kilitlenme testleri zamanlamaya değil, config'teki
# 200 ms'lik "kilidi tutarak uyuma" düzenine dayanır; bu yüzden her koşuda oluşur.
BIN=${1:-./producer_consumer}
DIR=$(dirname "$0")/configs
TMP=$(mktemp -d 2>/dev/null || echo "/tmp/pc_rt_$$")
mkdir -p "$TMP"
pass=0; fail=0

ok()  { echo "geçti    : $1"; pass=$((pass+1)); }
bad() { echo "BAŞARISIZ: $1"; fail=$((fail+1)); }

# run AD CONFIG : çıktı $TMP/AD.out, çıkış kodu $rc
run() {
    "$BIN" "$2" -q -o "$TMP/res" -n "$1" -l "$TMP/$1.log" > "$TMP/$1.out" 2>&1
    rc=$?
}
# Raporun "Anahtar : sayı" satırından ilk sayıyı alır (yoksa -1)
num() {
    v=$(grep "$2" "$TMP/$1.out" | head -1 | sed 's/^[^:]*:[^0-9]*\([0-9][0-9]*\).*/\1/')
    echo "${v:--1}"
}
consistent() { [ "$rc" -eq 0 ] && grep -q "^BAŞARILI" "$TMP/$1.out"; }
all_joined() { grep "join edildi" "$TMP/$1.out" | grep -Eq "\(([0-9]+)/\1 join edildi\)"; }
# Ölçülen süre, yapılandırılan süreyi en fazla $2 saniye aşmalı
ended_in_time() {
    awk -v lim="$2" '/Ölçülen süre/ { m = $4; t = $7 + 0 } END { exit !(m != "" && m <= t + lim) }' "$TMP/$1.out"
}

# 1-3) Kurtarma kapalı kilitlenme
run norec "$DIR/rt_nested_norecovery.conf"
if [ "$(num norec 'Tespit edilen kilitlenme')" -ge 1 ] &&
   grep "Döngüsel bekleme (kilit döngüsü)" "$TMP/norec.out" | grep -q "C1" &&
   grep "Döngüsel bekleme (kilit döngüsü)" "$TMP/norec.out" | grep -q "C2"; then
    ok "nested modda C1-C2 kilit döngüsü tespit edildi"
else
    bad "nested modda kilitlenme tespit edilmedi"
fi
if all_joined norec && ended_in_time norec 1.5; then
    ok "kurtarma kapalıyken bloke thread'ler süre sonunda sonlandı"
else
    bad "kurtarma kapalıyken program zamanında ya da temiz sonlanmadı"
fi
if consistent norec; then
    ok "kurtarmasız kilitlenmeden sonra tampon ve semafor sayaçları tutarlı"
else
    bad "kurtarmasız kilitlenmeden sonra tutarlılık kontrolü başarısız (çıkış $rc)"
fi

# 4) Kurtarma açık: geri alma yapılmalı, iade edilen öğe/yer sayaçları bozmamalı
run rec "$DIR/rt_nested_recovery.conf"
undone=$(grep "geri alınan işlem" "$TMP/rec.out" | head -1 | sed 's/.*geri alınan işlem: *\([0-9][0-9]*\).*/\1/')
if [ "$(num rec 'Tespit edilen kilitlenme')" -ge 1 ] && [ "${undone:-0}" -ge 1 ] && consistent rec &&
   all_joined rec; then
    ok "kurtarmada kurban geri alındı ($undone kez), kaynaklar doğru iade edildi"
else
    bad "kurtarma testi (geri alınan: ${undone:-?}, çıkış $rc)"
fi

# 5) Ordered: döngüsel bekleme oluşmamalı, aktarım ilerlemeli
run ord "$DIR/rt_ordered.conf"
if [ "$(num ord 'Tespit edilen kilitlenme')" -eq 0 ] && [ "$(num ord '  - aktarım')" -ge 1 ] &&
   consistent ord; then
    ok "ordered modda kilitlenme yok, aktarım sürdü"
else
    bad "ordered modda kilitlenme oluştu ya da aktarım durdu"
fi

# 6-7) Yoğun yük: kapasite aşılmamalı, sayaçlar tutarlı olmalı
run load "$DIR/rt_high_load.conf"
if consistent load &&
   sed -n '/--- 6)/,/^(DOLUBEK/p' "$TMP/load.out" | awk '$1 == "A" { found = 1; if ($6 > $2) over = 1 }
                                                     END { exit !(found && !over) }'; then
    ok "yoğun yükte tampon kapasitesi aşılmadı, sayaçlar tutarlı"
else
    bad "yoğun yük testi (çıkış $rc)"
fi

# 8) Ayrıştırıcı satır uzunluğu sınırı (512 baytlık okuma tamponu)
base="A[5]
t:1
P1>A
A>C1
A>C2
P1:5
C1:5
C2:5"
line511=$(awk 'BEGIN { printf "//"; for (i = 0; i < 509; i++) printf "x" }')
line600=$(awk 'BEGIN { printf "//"; for (i = 0; i < 598; i++) printf "x" }')
printf '%s\n%s' "$base" "$line511" > "$TMP/eof511.conf"
printf '%s\n%s\n' "$base" "$line600" > "$TMP/long600.conf"
if "$BIN" "$TMP/eof511.conf" --check >/dev/null 2>&1 &&
   ! "$BIN" "$TMP/long600.conf" --check >/dev/null 2>&1; then
    ok "dosya sonundaki 511 karakterlik satır kabul, 600 karakterlik satır ret"
else
    bad "satır uzunluğu sınırı"
fi

rm -rf "$TMP"
echo "-----------------------------------------"
echo "Çalışma zamanı testleri: $pass geçti, $fail başarısız"
[ "$fail" -eq 0 ]
