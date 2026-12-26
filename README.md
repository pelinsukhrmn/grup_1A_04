# Üretici–Tüketici Sistemi ve Kilitlenme Analizörü

Sakarya Üniversitesi Bilgisayar Mühendisliği, 2026–2027 Güz İşletim Sistemleri dönem projesi.

## Grup: grup_1A_04

| Ad Soyad | Öğrenci Numarası |
|---|---|
| Pelinsu Kahraman | B241210104 |
| Ahmet Faruk İkiz | B241210040 |
| Nursima Öner | B241210052 |

Program, config dosyasında tanımlanan üretici (P) ve tüketici (C) iş parçacıklarını POSIX
Threads ile çalıştırıyor. Thread'ler sınırlı tamponlar (A, B, ...) üzerinden veri alıp
veriyor, tamponlar mutex ve sayan semaforlarla korunuyor. Çalışma boyunca ayrı bir thread
kilitlenme (deadlock) arıyor, süre bitince de performans metrikleri yazdırılıyor.

## Gereksinimler

Linux üzerinde `gcc` (C11), `make` ve POSIX Threads yeterli. Deneyleri Windows'ta Docker
içinde, Debian tabanlı `gcc:14` konteynerinde çalıştırdık (gcc 14.4.0, WSL2'nin Linux 6.6
çekirdeği; ayrıntılar `results/environment.txt`'te). macOS `sem_init`'i desteklemediği
için orada çalışmıyor. Windows'ta MinGW ile derleniyor ama zamanlayıcı yüzünden 10 ms'lik
aralıklar tutmuyor.

## Derleme ve çalıştırma

```sh
make                                      # ./producer_consumer oluşturur
./producer_consumer config/default.conf   # ödevdeki örnek config (20 s)
make clean
```

`make run CONFIG=config/experiment1.conf` istenen config ile çalıştırır. `make experiments`
beş deneyi sırayla çalıştırıp sonuçları `results/` altına yazar (yaklaşık 5 dk sürüyor),
`make extra` bunlara ek karşılaştırmaları da ekler. `make test` ayrıştırıcı testlerini ve
kısa çalışma zamanı testlerini çalıştırır (toplam yaklaşık 50 s).

```
./producer_consumer <yapilandirma.conf> [-q|-v] [-l log] [-L seviye] [-o dizin] [-n ad] [--check]
  -q          terminale yalnızca özet, uyarı ve kilitlenme olaylarını bas
  -v          semafor ayrıntıları dahil her şeyi terminale bas
  -l DOSYA    ayrıntılı log dosyası (varsayılan: logs/<ad>.log)
  -L SEVİYE   dosyaya yazılacak en düşük seviye: sync (varsayılan), info, note, off
  -o DİZİN    sonuç dizini (varsayılan: results)
  -n AD       sonuç dosyalarının adı (varsayılan: config dosyasının adı)
  --check     yalnızca config'i doğrula ve çık
```

Terminale varsayılan olarak üretim, tüketim, tampon dolu/boş ve `P1, A kilidini aldı` / `bıraktı`
gibi kilit olayları basılıyor. Semaforların `sem_wait` / `sem_post` ayrıntıları ise her zaman log
dosyasına gidiyor, terminalde de görmek için `-v` gerekiyor. Uzun deney koşularında terminalin
akışını hafif tutmak için deney betiği `-q` seçeneğiyle çalışıyor.

## Config dosyası

Ödevdeki biçim aynen destekleniyor (`config/default.conf` ödevdeki örnekle aynı):

```
A[22]        // A tamponunun kapasitesi
B[12]        // B tamponunun kapasitesi
t:20         // çalışma süresi (saniye)
P1>A         // üretici P1, A'ya üretir
A>C1         // tüketici C1, A'dan tüketir
B>C3>A       // tüketici C3, B'den tüketir, işleyip A'ya üretir
P1:2         // P1 her 2 ms'de bir üretir
C1:2         // C1 her tüketimden sonra 2 ms işlem süresi harcar
```

`//` ve `#` sonrası yorum sayılıyor, satırların sırası ve boşluklar önemli değil. Tanımsız
tampon, eksik `t`, 3'ten az thread, süresi ya da bağlantısı eksik thread, yinelenen tanım,
sayı olmayan değer gibi hatalarda program satır numarasıyla birlikte hata veriyor.

Ödevde olmayan üç isteğe bağlı anahtar ekledik. `mode:` aktarıcı tüketicilerin kilit
stratejisini seçiyor (`safe` varsayılan, `ordered`, `nested`). `recovery:on` kilitlenme
olunca bir kurban seçip işlemini geri aldırıyor (tampon kilitlenmesinde kurbana bir öğe
attırıyor), varsayılanı `off`. `detect:` dedektörün
tarama periyodu, 10–10000 ms arası, varsayılanı 100.

## Mimari

```
src/
├── main.c                 akış, thread'leri başlatma/join, tutarlılık kontrolü
├── config_parser.[ch]     config okuma ve doğrulama
├── buffer.[ch]            dairesel dizi + mutex + 2 sayan semafor
├── sync.[ch]              mutex/semafor sarmalayıcıları (log + ölçüm + dedektör kaydı)
├── producer.[ch]          üretici
├── consumer.[ch]          tüketici / aktarıcı (safe / ordered / nested)
├── wait_graph.[ch]        bekleme grafiği indirgeme, DFS ve Tarjan SCC
├── deadlock_detector.[ch] thread kayıt defteri, tarama, raporlama ve kurtarma
├── logger.[ch]            zaman damgalı, thread-safe loglama
├── metrics.[ch]           verim, bekleme, bloke, CPU, kilitlenme metrikleri
└── common/
    ├── context.h          worker_t, app_t
    └── utils.[ch]         zaman, uyku, rastgele sayı, string yardımcıları
```

Her P/C için bir thread, bunlara ek olarak bir dedektör thread'i ve ana thread var. Süre
dolunca ana thread atomik `stop` bayrağını set ediyor, önce dedektörü durduruyor, sonra
bütün thread'leri `pthread_join` ile bekliyor.

Kodu okumaya `main.c` ile başlamak en kolayı: `main()` altı numaralı adımdan oluşuyor.
Sonra `producer.c`, `consumer.c`, `buffer.c` ve `sync.c` ile bir öğenin izlediği yol, en son
`wait_graph.c` ve `deadlock_detector.c` ile kilitlenme tespiti okunabilir.

### Senkronizasyon

Her tamponda klasik üçlü var. `empty_slots` semaforu kapasiteyle başlıyor ve tampon doluyken
üreticiyi bekletiyor. `full_slots` 0'dan başlıyor ve tampon boşken tüketiciyi bekletiyor.
`mutex` ise dairesel diziye (head, tail, count) aynı anda tek thread'in dokunmasını sağlıyor.
Sıra hep **semafor bekle → mutex al → kritik bölge → mutex bırak → semafor sinyal**. Mutex
tutulurken semafor beklenirse, kilidi tutup boş yer bekleyen üretici yüzünden tüketiciler
kilide giremez ve sistem kilitlenir.

Aktarıcı tüketicinin (`B>C3>A`) nasıl kilit alacağı `mode:` ile seçiliyor. `safe` modda
önce girişten alıp kilidi bırakıyor, işliyor, sonra çıkışa ekliyor; aynı anda tek kilit
tutulduğu için "tut ve bekle" oluşmuyor. `ordered` modda iki kilit birlikte tutuluyor ama
hep tampon tanım sırasıyla alındığından döngüsel bekleme olmuyor. `nested` modda önce giriş,
sonra çıkış kilidi alınıyor; `A>C1>B` ile `B>C2>A` birlikte varsa kilitler zıt sırada
alınıyor ve kilitlenme oluşuyor (Deney 3).

Beklemeler `pthread_mutex_timedlock` / `sem_timedwait` ile kısa aralıklarla tekrarlanıyor.
Bunun tespitle ilgisi yok; bloke kalmış bir thread'in süre bitince ya da kurban seçilince
çıkabilmesi için gerekiyor.

### Kilitlenme tespiti

Her thread durumunu (çalışıyor, uyuyor, X kilidini bekliyor, X'te öğe ya da boş yer
bekliyor) ve tuttuğu kilitleri tek bir mutex'le korunan bir kayıt defterine yazıyor.
Dedektör her `detect` ms'de bu defterin kopyasını alıyor. Tampon kilitlerinin hiçbirini
almadığı için kendisi bir kilitlenmenin parçası olamıyor.

Kopya üzerinde bir bekleme grafiği kuruluyor. Kilit bekleyen thread kilidin sahibine,
öğe bekleyen thread tamponu besleyen herkese, boş yer bekleyen thread de tampondan
tüketen herkese bağlanıyor; son ikisinde karşı taraftan birinin ilerlemesi yetiyor.
İlerleyebilen thread'ler değişiklik kalmayana kadar işaretleniyor, geriye kalanlar "takılı"
sayılıyor. Takılı thread'ler arasında birbirini karşılıklı bekleyen her grup (grafiğin
güçlü bağlı bileşeni) bir kilitlenme. Kilit kenarlarında her thread tek kilit beklediği
için böyle bir grup tek bir döngü oluyor. Tampon kenarlarında ise aynı grupta birden çok
döngü olabiliyor, bunlar aynı kilitlenme sayılıyor. Birbirinden bağımsız gruplar
(ör. C1↔C2 ve C3↔C4) ayrı kilitlenme olarak raporlanıyor ve kurtarma açıksa her birinde ayrı
kurban seçiliyor. Kilitli geçen süre hesaplanırken çakışan kilitlenmelerin süresi iki kez
sayılmıyor. Takılı thread var ama böyle bir grup yoksa (mesela tamponu besleyen kimse
kalmamışsa) durum "döngüsüz kalıcı bloke" diye ayrıca uyarılıyor.

Semafor değerleri defterin kopyasından hemen sonra okunuyor ve bir thread semaforu geçtikten
kısa süre sonra deftere yazıyor. Bu arada o thread kopyada hâlâ bekliyor görünür. Bunu
yakalamak için her semaforun kaç kez post edildiği ve kaç kez alındığı sayılıyor; bekleyerek
alınan jeton defterle aynı kilit altında yazılıyor. Sayaçlar semafor değeriyle tutmuyorsa
"jetonu almış ama henüz yazmamış" biri var demektir ve o tampondaki bekleyenler ilerleyebilir
sayılıyor. Kilitlerde böyle bir sorun yok, çünkü kilit bırakılmadan önce defterden siliniyor.
Ayrıca aynı grubun, üyelerin epoch sayaçları değişmeden iki ardışık taramada görülmesi
bekleniyor. Doğrulanan kilitlenmede döngü (`C1 -> C2 -> C1`), her üyenin tuttuğu ve
beklediği kaynak, o kilitlenme yüzünden dolaylı olarak bloke olanlar ve grafiğin kenarları
loglanıyor.

`recovery:on` ise grupta kilit tutup kilit bekleyenlerden en son beklemeye başlayan kurban
seçiliyor. Kurban kilidi bırakıyor, ayırdığı öğe ve yeri iade ediyor, rastgele bir süre
bekleyip tekrar deniyor. Bütün üyeleri tamponda yer ya da öğe bekleyen bir kilitlenmede
(ör. `tests/configs/rt_buffer_component.conf`) kimse kilit tutmuyor ve öğelerin hepsi
tamponlarda, yani geri alma yer açmıyor. Bu durumda boş yer bekleyen aktarıcılardan en son
beklemeye başlayan kurban seçiliyor ve elindeki öğeyi atıyor: nested/ordered modda ayırdığı
öğeyi giriş tamponundan çıkarıp atıyor, safe modda elinde tuttuğu öğeyi bırakıyor. Böylece
bir yer açılıyor. Atılan öğeler "Atılan öğe (kurtarma)" satırında ayrıca sayılıyor ve
tutarlılık kontrolünde çıkarma olarak hesaba katılıyor. Deney config'lerinde son tüketiciler
olduğu için bu tür kilitlenme oluşmuyor.
Bunlardan ayrı olarak her taramada aynı kaynağı bekleyen 2+ thread ve 1 s'den uzun bloke
kalanlar da raporlanıyor.

## Deneyler

| Dosya | Deney |
|---|---|
| `config/experiment1.conf` | Deney 1, düşük yük: 2P/2C, 10 ms, A[6] |
| `config/experiment2.conf` | Deney 2, yüksek yük: 10P/10C, 10 ms, A[20] |
| `config/experiment3.conf` | Deney 3, kilitlenme: 4P/5C, 10 ms, A[5] B[5], `mode:nested`, `recovery:on` |
| `config/experiment4.conf` | Deney 4, darboğaz: 4P (50 ms) / 10C (10 ms), A[5] |
| `config/experiment5.conf` | Deney 5, döngüsel bağımlılık: 2P (100 ms) / 10C (10 ms), A[5] B[5] |

Bunlara ek olarak Deney 3'ü kurtarma kapalıyken (`experiment3_norecovery.conf`), kilitler
sıralıyken (`experiment3_ordered.conf`) ve dedektör periyodu 20 ms iken
(`experiment3_fastdetect.conf`) tekrar çalıştırdık. Deney 2'yi de loglamanın maliyetini
görmek için `-L off` ile, dosya logu kapalı olarak çalıştırdık. Deney 3'te C1 (`A>C1>B`)
ve C2 (`B>C2>A`) ödevdeki öneriye uygun olarak A ve B kilitlerini zıt sırada alıyor.

Her deneyin terminal çıktısı `results/<ad>_terminal.txt`, üretim, tüketim ve kilit olaylarını
gösteren log başlangıcı (ilk 400 satır) `<ad>_olaylar.txt`, ölçüm raporu `<ad>_metrics.txt`,
thread bazlı verileri `<ad>_threads.csv` dosyasında. Tüm deneylerin özeti `summary.csv`'de.
Ayrıntılı loglar `logs/<ad>.log.gz` içinde (`zcat logs/experiment3.log.gz | less`).
`results/` altında ayrıca örnek config'in terminal çıktısı (`default_terminal.txt`),
ayrıştırıcı ve çalışma zamanı test çıktıları (`parser_tests.txt`, `runtime_tests.txt`),
sanitizer çıktıları (`tsan_check.txt`, `asan_ubsan_check.txt`) ve ölçüm ortamı
(`environment.txt`) var.

Ölçtüğümüz metrikler: verim (öğe/s), ortalama bekleme süreleri (boş yer, öğe, mutex ve
öğenin tamponda kalma süresi), CPU kullanımı (`CLOCK_PROCESS_CPUTIME_ID`), thread'lerin
bloke kalma süreleri, kilitlenme sayısı, sıklığı ve tespit gecikmesi.

## Doğrulama

`make test` iki betik çalıştırıyor. `tests/run_parser_tests.sh` 13 hatalı config'in
reddedildiğini, geçerlilerin kabul edildiğini ve döngüsüz kalıcı blokenin kilitlenme
sayılmadığını kontrol ediyor (25 test). `tests/run_runtime_tests.sh` ise `tests/configs/rt_*.conf`
dosyalarıyla programı 2-4 saniyelik koşularda çalıştırıyor (17 test). Kilitlenme tarafında
nested modda C1-C2 döngüsünün bulunmasına, kurtarma kapalıyken bloke thread'lerin süre sonunda
join edilmesine ve dedektörün süren kilitlenmeyi kapatıp thread'lerden önce durmasına bakılıyor.
Kurtarma açıkken geri alınan işlemlerden sonra sayaçların tutması, çözülen döngünün yeniden
oluşunca tekrar bulunması ve aynı anda oluşan iki bağımsız döngünün ayrı ayrı sayılıp her
birinde kurban seçilmesi de deneniyor. Karşılıklı bekleyen dört aktarıcının tek bir tampon
kilitlenmesi sayılması, bu kilitlenmenin kurtarma açıkken ordered ve safe modda öğe atılarak
çözülmesi ve kilitlenmenin imkânsız olduğu yoğun bir koşuda dedektör 10 ms'de bir
taradığı halde yanlış alarm çıkmaması da test ediliyor. Diğer testler ordered modda kilitlenme
olmamasını, yoğun yükte ve üç tamponlu bir işlem hattında kapasitenin hiçbir koşuda
aşılmamasını ve ayrıştırıcının satır uzunluğu sınırını kontrol ediyor. Kilitlenme config'lerinde aktarıcılar
ilk kilidi 200 ms tutarak uyuduğu için döngü zamanlamaya bağlı olmadan her koşuda oluşuyor. Testlerin çıktıları geçici bir dizine
yazılıyor, `results/` değişmiyor.

Her çalışmanın sonunda da bir
tutarlılık kontrolü yapılıyor: thread'lerin saydığı ekleme/çıkarma sayıları, tamponun kendi
sayaçları ve semafor değerleri birbirini tutmalı. Race condition olsaydı bu eşitlikler bozulurdu.

Programı ThreadSanitizer ile derleyip beş deneyi, Deney 3b ve 3c'yi ve örnek config'i 5'er
saniye, on bir `rt_*.conf` test config'ini de kendi süreleriyle çalıştırdık. 19 koşunun hiçbirinde
veri yarışı uyarısı çıkmadı (`results/tsan_check.txt`). Aynı 19 koşuyu AddressSanitizer,
LeakSanitizer ve UndefinedBehaviorSanitizer ile derlenmiş sürümle de tekrarladık; bu ikiliyle
ayrıştırıcı testlerini de çalıştırdık, böylece hatalı config'lerin hata yolları da denendi.
Bellek hatası, sızıntı ya da tanımsız davranış bildirilmedi (`results/asan_ubsan_check.txt`):

```sh
make clean && make CFLAGS="-O1 -g -fsanitize=thread" LDFLAGS="-fsanitize=thread"
setarch $(uname -m) -R ./producer_consumer config/experiment2.conf -q

make clean && make CFLAGS="-O1 -g -fsanitize=address,undefined -fno-omit-frame-pointer" \
                   LDFLAGS="-fsanitize=address,undefined"
sh tests/run_parser_tests.sh ./producer_consumer
```

`setarch -R` olmadan yeni çekirdeklerde TSan ASLR yüzünden açılmıyor ("unexpected memory
mapping"). Docker içinde `setarch` için konteyneri `--security-opt seccomp=unconfined` ile
başlatmak gerekiyor.

## Varsayımlar

Tüketici öğeyi aldıktan sonra verilen süre kadar uyuyor (hesaplamayı simüle etmek için),
tampon boşsa bekleme bu süreye ekleniyor. Üretici de her eklemeden sonra aralık kadar
uyuyor; tampon doluyken geçen süre buna ekleniyor, yani aralık sabit bir periyot değil, iki
üretim arasındaki en kısa süre. Ödevde `sleep()` geçiyor ama saniye çözünürlüklü olduğu
için `nanosleep()` kullandık.

Deney 3'teki "kilitler zıt sırada alınmalı" şartını `mode:nested` ve ters yönlü iki
aktarıcıyla (C1: A→B, C2: B→A) sağladık, diğer 3 tüketici sadece tüketiyor. Aktarıcılar
işlem süresini ilk kilidi tutarken harcıyor; bunu kilitlenme penceresini büyütmek için
bilerek yaptık. Kurtarmayı açık bıraktık ki 60 s boyunca kilitlenme sıklığını ölçebilelim,
kurtarmasız sürüm de ayrıca var. Deney 5'te kilit modu belirtilmediği için `safe` kullandık.
Kilitlenme sıklığı, birbirinden farklı (üyeleri ya da epoch'ları farklı) doğrulanmış
kilitlenmelerin dakikaya oranı.

## Dizin yapısı

```
grup_1A_04/
├── Makefile
├── README.md
├── config/          config dosyaları
├── src/             kaynak kod ve src/common/
├── scripts/         deney betiği
├── tests/           ayrıştırıcı ve çalışma zamanı testleri
├── results/         deney çıktıları
├── logs/            ayrıntılı loglar (gzip)
└── docs/REPORT.pdf  teknik rapor
```
