#!/bin/sh
# run_runtime_tests.sh - programı kısa süreli çalıştırıp davranışını denetler
#   Kullanım: sh tests/run_runtime_tests.sh ./producer_consumer
# Her koşu 2-4 s sürer. Çıktılar geçici bir dizine yazılır, results/ ve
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

# Kilitli geçen süre (ondalıklı saniye) ve ölçülen süre
dl_secs()   { awk -F': *' '/^Kilitli geçen süre/ { split($2, a, " "); print a[1]; exit }' "$TMP/$1.out"; }
wall_secs() { awk -F': *' '/^Ölçülen süre/ { split($2, a, " "); print a[1]; exit }' "$TMP/$1.out"; }
cycle_seen() { grep "Döngüsel bekleme" "$TMP/$1.out" | grep -Eq "$2"; }

# İki bağımsız döngü, kurtarma kapalı: ikisi de ayrı kilitlenme olarak
# raporlanmalı, kilitli süre iki kez sayılmamalı (ölçülen süreyi aşmamalı)
run two "$DIR/rt_two_cycles.conf"
if [ "$(num two 'Tespit edilen kilitlenme')" -eq 2 ] &&
   cycle_seen two "C1 -> C2|C2 -> C1" && cycle_seen two "C3 -> C4|C4 -> C3" &&
   awk -v d="$(dl_secs two)" -v w="$(wall_secs two)" 'BEGIN { exit !(d > 0 && d <= w) }' &&
   consistent two && all_joined two; then
    ok "iki eşzamanlı döngü ayrı ayrı tespit edildi, kilitli süre tek sayıldı"
else
    bad "iki eşzamanlı döngü testi (kilitlenme: $(num two 'Tespit edilen kilitlenme'), çıkış $rc)"
fi

# İki bağımsız döngü, kurtarma açık: her döngüde ayrı kurban seçilmeli; seçilen
# her kurban geri almalı (süre bitmeden hemen önce seçilen en fazla bir kurban
# geri almak yerine durma sinyali alabilir) ve sayaçlar tutmalı
run tworec "$DIR/rt_two_cycles_recovery.conf"
picked=$(num tworec 'Kurtarma (kurban seçimi)')
undone=$(grep "geri alınan işlem" "$TMP/tworec.out" | head -1 | sed 's/.*geri alınan işlem: *\([0-9][0-9]*\).*/\1/')
if grep -Eq "Kurtarma: (C1|C2) kurban" "$TMP/tworec.log" && grep -Eq "Kurtarma: (C3|C4) kurban" "$TMP/tworec.log" &&
   [ "${undone:-0}" -ge 2 ] && [ "$undone" -le "$picked" ] && [ $((picked - undone)) -le 1 ] &&
   consistent tworec && all_joined tworec; then
    ok "iki döngünün her birinde kurban geri alındı ($undone/$picked), kaynak kaybı yok"
else
    bad "iki döngülü kurtarma testi (seçilen ${picked:-?}, geri alınan ${undone:-?}, çıkış $rc)"
fi

# Döngü çözülüp yeniden oluşmalı: kurtarmadan sonra "sona erdi" kaydı ve ardından
# yeni bir tespit gelmeli
if grep -E "TESPİT EDİLDİ #|sona erdi \(döngü çözüldü\)" "$TMP/rec.log" |
   awk '/sona erdi/ { ended = 1 } /TESPİT EDİLDİ #/ && ended { again = 1 } END { exit !again }'; then
    ok "çözülen döngü yeniden oluştuğunda tekrar tespit edildi"
else
    bad "döngünün çözülüp yeniden oluşması gözlenmedi"
fi

# Dedektör kapanışı: süre bitince süren kilitlenmeyi kapatıp durmalı ve bunu
# worker thread'ler join edilmeden önce yapmalı
if grep -q "sona erdi (program sonlandı)" "$TMP/norec.log" &&
   awk '/Kilitlenme dedektörü durdu/ { d = NR } /Tüm iş parçacıkları sonlandı/ { j = NR }
        END { exit !(d && j && d < j) }' "$TMP/norec.log"; then
    ok "dedektör program sonunda kilitlenmeyi kapatıp düzgün durdu"
else
    bad "dedektör kapanış sırası"
fi

# Birden çok tampon aynı anda: üç tamponlu hatta her tampona ekleme yapılmalı,
# öğeler hattın sonundan çıkmalı, sayaçlar tutmalı
run multi "$DIR/rt_multi_buffer.conf"
if consistent multi && [ "$(num multi '  - son tüketim')" -ge 1 ] &&
   sed -n '/--- 6)/,/^(DOLUBEK/p' "$TMP/multi.out" |
   awk '$1 ~ /^[ABC]$/ { n++; if ($3 < 1) zero = 1 } END { exit !(n == 3 && !zero) }'; then
    ok "üç tampon birlikte kullanıldı, öğeler hattın sonuna ulaştı, sayaçlar tutarlı"
else
    bad "çok tamponlu hat testi (çıkış $rc)"
fi

# Tampon kaynaklı kilitlenme: dört aktarıcı karşılıklı olarak birbirini bekliyor.
# İçinde iki ayrı döngü olsa da bu tek bir kilitlenmedir; dördü de raporda olmalı
run comp "$DIR/rt_buffer_component.conf"
members=$(sed -n '/TESPİT EDİLDİ #1/,/Bekleme grafiği/p' "$TMP/comp.out" | grep -cE "  C[1-4]: kilit tutmuyor")
if [ "$(num comp 'Tespit edilen kilitlenme')" -eq 1 ] && [ "$members" -eq 4 ] &&
   grep -q "tampon bağımlılık döngüsü" "$TMP/comp.out" && consistent comp && all_joined comp; then
    ok "karşılıklı bekleyen dört aktarıcı tek tampon kilitlenmesi olarak sayıldı"
else
    bad "tampon kilitlenmesi grubu (kilitlenme: $(num comp 'Tespit edilen kilitlenme'), üye: $members)"
fi

# Tampon kilitlenmesinde kurtarma: kilit tutan olmadığı için geri alma yer açmaz,
# kurban seçilen aktarıcı bir öğe atar. Her kurtarmada bir öğe atılmalı (süre biterken
# seçilen en fazla bir kurban atmak yerine durabilir), kilitlenme çözülmeli, geri alma
# olmamalı ve sayaçlar (atılan öğe çıkarma olarak) tutmalı
drop_ok() {
    picked=$(num "$1" 'Kurtarma (kurban seçimi)')
    dropped=$(num "$1" 'Atılan öğe (kurtarma)')
    undone=$(grep "geri alınan işlem" "$TMP/$1.out" | head -1 | sed 's/.*geri alınan işlem: *\([0-9][0-9]*\).*/\1/')
    [ "$dropped" -ge 1 ] && [ "$dropped" -le "$picked" ] && [ $((picked - dropped)) -le 1 ] &&
    [ "${undone:-1}" -eq 0 ] && grep -q "sona erdi (döngü çözüldü)" "$TMP/$1.log" &&
    consistent "$1" && all_joined "$1"
}
run brec "$DIR/rt_buffer_recovery.conf"
if drop_ok brec; then
    ok "ordered modda tampon kilitlenmesi ayrılan öğe atılarak çözüldü ($dropped öğe)"
else
    bad "tampon kilitlenmesi kurtarması, ordered (seçilen ${picked:-?}, atılan ${dropped:-?}, çıkış $rc)"
fi
run brecs "$DIR/rt_buffer_recovery_safe.conf"
if drop_ok brecs; then
    ok "safe modda tampon kilitlenmesi eldeki öğe atılarak çözüldü ($dropped öğe)"
else
    bad "tampon kilitlenmesi kurtarması, safe (seçilen ${picked:-?}, atılan ${dropped:-?}, çıkış $rc)"
fi

# Yanlış alarm olmamalı: kilitlenmenin imkânsız olduğu, semaforların sürekli
# bekleyip uyandığı yoğun bir koşuda dedektör 10 ms'de bir taradığı halde
# kilitlenme ya da kalıcı bloke raporlamamalı
run nofa "$DIR/rt_no_false_alarm.conf"
if [ "$(num nofa 'Tespit edilen kilitlenme')" -eq 0 ] && [ "$(num nofa 'Döngüsüz kalıcı bloke')" -eq 0 ] &&
   [ "$(num nofa 'Dedektör taraması')" -ge 100 ] && consistent nofa; then
    ok "yoğun semafor trafiğinde yanlış kilitlenme alarmı yok"
else
    bad "yanlış alarm testi (kilitlenme: $(num nofa 'Tespit edilen kilitlenme'), kalıcı bloke: $(num nofa 'Döngüsüz kalıcı bloke'))"
fi

# Kapasite bütün koşularda korunmalı: hiçbir tamponun en yüksek doluluğu
# kapasitesini aşmamalı (kilitlenme ve kurtarma koşuları dahil)
over=""
for r in norec rec ord load two tworec multi comp brec brecs nofa; do
    sed -n '/--- 6)/,/^(DOLUBEK/p' "$TMP/$r.out" |
        awk 'NR > 2 && NF >= 6 && $2 ~ /^[0-9]+$/ { n++; if ($6 > $2) o = 1 } END { exit !(n && !o) }' ||
        over="$over $r"
done
if [ -z "$over" ]; then
    ok "on bir koşunun hiçbirinde tampon kapasitesi aşılmadı"
else
    bad "kapasite aşıldı ya da tablo okunamadı:$over"
fi

# Ayrıştırıcı satır uzunluğu sınırı (512 baytlık okuma tamponu)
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
