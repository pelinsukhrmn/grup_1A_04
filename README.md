# Üretici–Tüketici Sistemi ve Kilitlenme Analizörü

Sakarya Üniversitesi Bilgisayar Mühendisliği, 2026–2027 Güz İşletim Sistemleri dönem projesi.

## Grup: grup_1A_04

| Ad Soyad | Öğrenci Numarası |
|---|---|
| Pelinsu Kahraman | B241210104 |
| Ahmet Faruk İkiz | B241210040 |
| Nursima Oner | B241210052 |

Program, yapılandırma dosyasında tanımlanan üretici (P) ve tüketici (C) iş parçacıklarını
POSIX Threads ile çalıştırır. İş parçacıkları sınırlı tamponlar (A, B, ...) üzerinden veri
alışverişi yapar. Mutex ve sayan semaforlarla senkronize edilen sistem, çalışırken bir
kilitlenme (deadlock) dedektörü tarafından izlenir. Süre dolunca performans metrikleri raporlanır.

## Gereksinimler

- Linux (geliştirme ve deneyler: Debian tabanlı `gcc:14` konteyneri, glibc, çekirdek 6.6)
- `gcc` (C11) ve `make`
- POSIX Threads (`-pthread`), POSIX semaforları (`semaphore.h`)

> **Platform notu:** macOS isimsiz POSIX semaforlarını (`sem_init`) ve `sem_timedwait`
> fonksiyonunu desteklemediği için program macOS'ta çalışmaz. Windows'ta MinGW-w64
> (winpthreads) ile derlenir ve çalışır, ancak Windows'un varsayılan zamanlayıcı
> çözünürlüğü (~15,6 ms) 10 ms'lik deney aralıklarını bozar. Deney sonuçları Linux'ta alınmıştır.

## Derleme ve çalıştırma

```sh
make                                      # ./producer_consumer oluşturur
./producer_consumer config/default.conf   # belgedeki örnek yapılandırma (20 s)
make clean                                # derleme çıktılarını siler
```

Diğer hedefler:

| Komut | Açıklama |
|---|---|
| `make run CONFIG=config/experiment1.conf` | Verilen yapılandırmayla çalıştırır |
| `make experiments` | Beş deneyi sırayla çalıştırır (~5 dk), sonuçlar `results/` altında |
| `make extra` | Beş deney + ek karşılaştırmalar (kurtarmasız, ordered, hızlı dedektör, logsuz) |
| `make test` | Yapılandırma ayrıştırıcısı ve dedektör testleri |

### Komut satırı seçenekleri

```
./producer_consumer <yapilandirma.conf> [-q|-v] [-l log] [-L seviye] [-o dizin] [-n ad] [--check]
  -q          terminale yalnızca özet, uyarı ve kilitlenme olaylarını bas
  -v          kilit/semafor olayları dahil her şeyi terminale bas
  -l DOSYA    ayrıntılı log dosyası (varsayılan: logs/<ad>.log)
  -L SEVİYE   dosyaya yazılacak en düşük seviye: sync (varsayılan), info, note, off
  -o DİZİN    sonuç dizini (varsayılan: results)
  -n AD       sonuç dosyalarının adı (varsayılan: yapılandırma dosyasının adı)
  --check     yalnızca yapılandırmayı doğrula ve çık
```

Varsayılan durumda terminale üretim, tüketim ve tampon dolu/boş olayları basılır. Kilit ve
semafor olayları (ör. `P1, A kilidini aldı` / `P1, A kilidini bıraktı`) her zaman log
dosyasına yazılır; `-v` ile terminalde de görünür. Yüksek yükte saniyede on binlerce
kilit olayı oluştuğundan bu ayrım terminal çıktısının okunabilir kalması için yapılmıştır.

## Yapılandırma dosyası

Proje belgesindeki biçim birebir desteklenir (`config/default.conf` belgedeki örneğin aynısıdır):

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

`//` ve `#` sonrası yorumdur. Satırlar herhangi bir sırada olabilir, boşluklar yok sayılır.
Ayrıştırıcı şu hataları satır numarasıyla raporlar: tanımsız tampon, pozitif olmayan
boyut, eksik `t`, 3'ten az iş parçacığı, bağlantısı ya da zamanlaması eksik iş parçacığı,
yinelenen tanım, üreticinin tüketici konumunda kullanılması, aynı tampondan okuyup aynı
tampona yazan tüketici, sayısal olmayan değerler, tanınmayan satırlar.

**İsteğe bağlı ek anahtarlar** (belgede yoktur, yazılmazsa varsayılanlar geçerlidir):

| Anahtar | Değerler | Anlamı |
|---|---|---|
| `mode:` | `safe` (varsayılan), `ordered`, `nested` | Aktarıcı tüketicilerin kilit stratejisi (aşağıda) |
| `recovery:` | `off` (varsayılan), `on` | Kilitlenmede kurban seçip işlemi geri al |
| `detect:` | 10–10000 (varsayılan 100) | Dedektör tarama periyodu (ms) |

## Mimari

```
src/
├── main.c                 Program akışı, iş parçacığı yaşam döngüsü, tutarlılık kontrolü
├── config_parser.[ch]     Yapılandırma ayrıştırıcısı ve doğrulayıcı
├── buffer.[ch]            Sınırlı tampon: dairesel dizi + mutex + 2 sayan semafor
├── sync.[ch]              İzlenen mutex/semafor işlemleri (log + ölçüm + dedektör kaydı)
├── producer.[ch]          Üretici iş parçacığı
├── consumer.[ch]          Tüketici / aktarıcı tüketici iş parçacığı (safe / ordered / nested)
├── deadlock_detector.[ch] İş parçacığı kayıt defteri + bekleme grafiği analizi yapan dedektör
├── logger.[ch]            Zaman damgalı, iş parçacığı güvenli loglama
├── metrics.[ch]           Verim, bekleme, bloke, CPU ve kilitlenme metrikleri
└── common/
    ├── context.h          Ortak yapılar (worker_t, app_t)
    └── utils.[ch]         Zaman, uyku, rastgele sayı, metin yardımcıları
```

Çalışan iş parçacıkları: her P/C için bir iş parçacığı, bir dedektör iş parçacığı ve ana
iş parçacığı. Ana iş parçacığı süre dolunca atomik `stop` bayrağını kaldırır, önce dedektörü,
sonra tüm iş parçacıklarını `pthread_join` ile bekler.

### Senkronizasyon

Her tampon klasik üç nesneli çözümle korunur:

- `empty_slots` sayan semaforu (başlangıç = kapasite): üretici eklemeden önce bekler.
  Tampon doluysa (değer 0) üretici burada bloke olur.
- `full_slots` sayan semaforu (başlangıç = 0): tüketici almadan önce bekler. Tampon
  boşsa tüketici burada bloke olur.
- `mutex`: dairesel diziye (head, tail, count) erişimi karşılıklı dışlamayla korur.

Sıra her zaman **semafor bekle → mutex al → kritik bölge → mutex bırak → semafor sinyal**
şeklindedir. Mutex tutulurken semafor beklenmez. Tersi yapılsaydı, kilidi tutup boş yer
bekleyen bir üretici yüzünden tüketiciler kilidi alamaz ve sistem kilitlenirdi.

Aktarıcı tüketicinin (`B>C3>A`) kilit stratejisi `mode:` ile seçilir:

- **safe**: Önce girişten al (kilit al/bırak), sonra işle, sonra çıkışa ekle (kilit al/bırak).
  Aynı anda en fazla bir kilit tutulduğu için "tut ve bekle" koşulu oluşmaz, kilitlenme olmaz.
- **ordered**: İki kilit birlikte tutulur ama her zaman global sırayla (tampon tanım sırası).
  Döngüsel bekleme koşulu ortadan kalkar.
- **nested**: Önce giriş, sonra çıkış kilidi alınır. `A>C1>B` ile `B>C2>A` birlikte varsa
  kilitler zıt sırada alınır ve kilitlenme oluşur (Deney 3).

Bekleme işlemleri `pthread_mutex_timedlock` / `sem_timedwait` ile kısa aralıklarla
yinelenir. Bunun amacı kilitlenme tespiti değildir, yalnızca bloke kalmış bir iş
parçacığının süre bitiminde ya da kurtarma isteğinde temiz biçimde çıkabilmesidir.

### Kilitlenme tespiti

1. **Kayıt defteri:** Her iş parçacığı durumunu (çalışıyor, uyuyor, X kilidini bekliyor,
   X'te öğe/boş yer bekliyor) ve tuttuğu kilitleri tek bir mutex ile korunan deftere yazar.
2. **Anlık görüntü:** Dedektör her `detect` ms'de defteri kopyalar. Tampon kilitlerini almaz,
   bu yüzden kendisi bir kilitlenmeye katılamaz.
3. **Bekleme grafiği ve graf indirgeme:** Kilit bekleyen T → kilidin sahibi (tek örnekli kaynak).
   Öğe bekleyen T → tamponu besleyen herkes, boş yer bekleyen T → tampondan tüketen herkes
   (herhangi biri ilerlerse T kurtulur). İlerleyebilen iş parçacıkları sabit noktaya kadar
   işaretlenir, geriye kalan küme "takılı" kabul edilir.
4. **Döngü arama:** Takılı kümede DFS ile döngü aranır. Döngü varsa kilitlenme vardır.
   Döngü yoksa durum "döngüsüz kalıcı bloke" olarak ayrıca uyarılır (ör. tamponu besleyen kimse yok).
5. **Doğrulama:** Döngü üyeleri ve epoch sayaçları ardışık iki taramada aynı kalmalıdır.
   Bu, tutarsız bir anlık görüntüden doğabilecek yanlış alarmı önler.
6. **Rapor:** Döngü (`C1 -> C2 -> C1`), her üyenin tuttuğu ve beklediği kilit, dolaylı bloke
   olan iş parçacıkları, bekleme grafiği kenarları ve kaynak çekişmesi yazdırılır.
7. **Kurtarma (`recovery:on`):** Döngüden, kilit tutup kilit bekleyen ve en son beklemeye
   başlayan iş parçacığı kurban seçilir. Kurban tuttuğu kilidi bırakır, ayırdığı öğe ve
   yeri semaforlara iade eder, rastgele bir süre geri çekilip yeniden dener.

Ayrıca her taramada kaynak çekişmesi (aynı kaynağı bekleyen ≥2 iş parçacığı) ve 1 s'den
uzun bloke kalan iş parçacıkları raporlanır.

## Deneyler

| Dosya | Deney |
|---|---|
| `config/experiment1.conf` | Deney 1, düşük yük: 2P/2C, 10 ms, A[6] |
| `config/experiment2.conf` | Deney 2, yüksek yük: 10P/10C, 10 ms, A[20] |
| `config/experiment3.conf` | Deney 3, kilitlenme: 4P/5C, 10 ms, A[5] B[5], `mode:nested`, `recovery:on` |
| `config/experiment4.conf` | Deney 4, darboğaz: 4P (50 ms) / 10C (10 ms), A[5] |
| `config/experiment5.conf` | Deney 5, döngüsel bağımlılık: 2P (100 ms) / 10C (10 ms), A[5] B[5] |
| `config/experiment3_norecovery.conf` | Ek: Deney 3, kurtarma kapalı |
| `config/experiment3_ordered.conf` | Ek: Deney 3, kilitler global sırayla (önleme) |
| `config/experiment3_fastdetect.conf` | Ek: Deney 3, dedektör periyodu 20 ms (sıklığın dedektöre bağlılığı) |
| `config/experiment2.conf -L off` | Ek: Deney 2, dosya logu kapalı (loglama maliyeti) |

Deney 3'te C1 (`A>C1>B`) ve C2 (`B>C2>A`) aktarıcıları, belgedeki öneriye uygun olarak
A ve B kilitlerini zıt sırada alır.

Her deneyin çıktıları `results/` altındadır: `<ad>_terminal.txt` (terminal çıktısı),
`<ad>_metrics.txt` (ölçüm raporu), `<ad>_threads.csv` (iş parçacığı bazlı veriler),
`summary.csv` (tüm deneylerin özeti). Ayrıntılı loglar `logs/<ad>.log.gz` dosyalarındadır
(`zcat logs/experiment3.log.gz | less`). Belgedeki örnek yapılandırmanın tam terminal çıktısı
`results/default_terminal.txt`, ayrıştırıcı testlerinin çıktısı `results/parser_tests.txt`,
ThreadSanitizer kontrolünün çıktısı `results/tsan_check.txt`, ölçüm ortamı
`results/environment.txt` dosyasındadır.

Ölçülen metrikler: verim (öğe/s), ortalama bekleme süreleri (boş yer, öğe, mutex, öğenin
tamponda kalma süresi), CPU kullanımı (`CLOCK_PROCESS_CPUTIME_ID`), iş parçacığı bloke
süreleri (toplam ve çalışma süresine oranı), kilitlenme sayısı ve sıklığı, tespit gecikmesi.

## Doğrulama

- `make test`: 13 hatalı yapılandırma reddedilir, geçerli yapılandırmalar kabul edilir,
  döngüsüz kalıcı bloke senaryosu kilitlenme olarak sayılmaz.
- Her çalışmanın sonunda **tutarlılık kontrolü** yapılır: iş parçacıklarının saydığı
  ekleme/çıkarma sayıları, tamponun kilit altında tuttuğu sayaçlar ve semafor değerleri
  birebir eşleşmelidir. Bir yarış durumu bu eşitlikleri bozardı.
- Program ThreadSanitizer (`-fsanitize=thread`) ile derlenip beş deney, Deney 3c ve örnek
  yapılandırma 5'er saniye çalıştırılmış, hiçbir veri yarışı uyarısı alınmamıştır
  (`results/tsan_check.txt`):
  ```sh
  make clean && make CFLAGS="-O1 -g -fsanitize=thread" LDFLAGS="-fsanitize=thread"
  setarch $(uname -m) -R ./producer_consumer config/experiment2.conf -q
  ```
  (`setarch -R`, yeni çekirdeklerde TSan'in ASLR ile uyumsuzluğunu giderir.)

## Varsayımlar ve yorumlar

- **Örnek yapılandırmada C3'ün süresi:** Belgedeki örnekte `B>C3>A` bağlantısı tanımlı
  olduğu hâlde `C3:...` süre satırı yoktur. Ayrıştırıcı her iş parçacığı için süre
  istediğinden (eksik süre sessizce varsayılan bir değerle doldurulmaz, hata verilir)
  `config/default.conf` dosyasına `C3:2` eklenmiştir. 2 ms, belgedeki diğer iş
  parçacıklarının 2–3 ms aralıklarına göre seçilmiş bir varsayımdır.
- **Tüketici süresi:** Belgede `C1:2` için "her 2 ms'de bir tüketir" denmektedir. Tüketici,
  öğeyi aldıktan sonra bu süre kadar uyur (hesaplamanın simülasyonu). Tampon boşsa bekleme
  bu süreye eklenir.
- **Üretici aralığı:** Üretici her öğeyi ekledikten sonra aralık kadar uyur. Tampon doluyken
  geçen bekleme aralığa eklenir; yani aralık mutlak bir periyot değil, iki üretim arasındaki
  en kısa süredir.
- **Zamanlama:** Belgede `sleep()` geçmektedir. `sleep()` saniye çözünürlüklü olduğu için
  milisaniyelik aralıklarda aynı ailenin `nanosleep()` fonksiyonu kullanılmıştır.
- **Deney 3:** Belgede "kilitler zıt sırada alınmalı" denmektedir. Bu, `mode:nested` ve iki
  ters yönlü aktarıcıyla (C1: A→B, C2: B→A) sağlanmıştır. Diğer 3 tüketici son tüketicidir.
  Aktarıcılar işlem süresini birinci kilidi tutarken harcar; bu, kilitlenme penceresini
  genişleten bilinçli bir tasarım tercihidir. Kurtarma açık tutulmuştur, böylece 60 s
  boyunca kilitlenme sıklığı ölçülebilir. Kurtarmasız sürüm ayrıca verilmiştir.
- **Deney 5:** Belgede kilit modu belirtilmediğinden varsayılan `safe` mod kullanılmıştır.
- **Kilitlenme sıklığı:** Doğrulanmış ve birbirinden farklı (döngü üyeleri ya da epoch
  değerleri farklı) kilitlenme sayısının dakikaya oranıdır.

## Dizin yapısı

```
grup_1A_04/
├── Makefile
├── README.md
├── config/          yapılandırma dosyaları
├── src/             kaynak kod (.c, .h) ve src/common/
├── scripts/         deney betiği
├── tests/           ayrıştırıcı testleri
├── results/         deney çıktıları ve ölçümler
├── logs/            ayrıntılı loglar (gzip)
└── docs/REPORT.pdf  teknik rapor
```
